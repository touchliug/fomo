package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"io/fs"
	"log"
	"mime"
	"net"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"fomo/internal/config"
	"fomo/internal/execution"
	"fomo/internal/market"
	"fomo/internal/notify"
	"fomo/internal/store"
	"fomo/web"
)

// Server exposes lightweight REST endpoints for dashboards, scripts, and future Web/App clients.
type Server struct {
	addr         string
	cfgMgr       *config.Manager
	hub          *market.Hub
	paper        *execution.PaperExecutor
	execProvider func() execution.Executor
	store        *store.Store
	router        *notify.CommandRouter
	sessions      *sessionManager
	wsHub         *WSHub
	intelProvider func() map[string]any
}

func NewServer(addr string, cfgMgr *config.Manager, hub *market.Hub, paper *execution.PaperExecutor, st *store.Store, router *notify.CommandRouter) *Server {
	return &Server{
		addr:     addr,
		cfgMgr:   cfgMgr,
		hub:      hub,
		paper:    paper,
		store:    st,
		router:   router,
		sessions: newSessionManager(),
		wsHub:    NewWSHub(),
	}
}

func (s *Server) SetExecutorProvider(fn func() execution.Executor) {
	s.execProvider = fn
}

func (s *Server) SetIntelProvider(fn func() map[string]any) {
	s.intelProvider = fn
}

// BroadcastEvent pushes a real-time event to all connected /api/ws clients.
func (s *Server) BroadcastEvent(eventType string, payload any) {
	if s.wsHub != nil {
		s.wsHub.BroadcastEvent(eventType, payload)
	}
}

func (s *Server) activeExec() execution.Executor {
	if s.execProvider != nil {
		if e := s.execProvider(); e != nil {
			return e
		}
	}
	return s.paper
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/auth/me", s.handleAuthMe)
	mux.HandleFunc("POST /api/auth/login", s.handleAuthLogin)
	mux.HandleFunc("POST /api/auth/logout", s.handleAuthLogout)

	mux.HandleFunc("GET /api/status", s.requireAuth(s.handleStatus))
	mux.HandleFunc("GET /api/positions", s.requireAuth(s.handlePositions))
	mux.HandleFunc("GET /api/limits", s.requireAuth(s.handleLimits))
	mux.HandleFunc("GET /api/signals", s.requireAuth(s.handleSignals))
	mux.HandleFunc("GET /api/orders", s.requireAuth(s.handleOrders))
	mux.HandleFunc("GET /api/analytics", s.requireAuth(s.handleAnalytics))
	mux.HandleFunc("GET /api/intel", s.requireAuth(s.handleIntel))
	mux.HandleFunc("GET /api/ws", s.requireAuth(s.handleWS))
	mux.HandleFunc("POST /api/command", s.requireAuth(s.handleCommand))

	if distFS, err := web.DistFS(); err == nil {
		fileSrv := http.FileServer(http.FS(distFS))
		mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/api/") {
				http.NotFound(w, r)
				return
			}
			cleanPath := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
			if cleanPath == "" || cleanPath == "." {
				cleanPath = "index.html"
			}
			if _, err := fs.Stat(distFS, cleanPath); err != nil {
				// SPA fallback for client-side routes
				r.URL.Path = "/"
			}
			fileSrv.ServeHTTP(w, r)
		})
	} else {
		log.Printf("[API] warning: embedded frontend unavailable: %v", err)
	}
	return mux
}

func (s *Server) Run(ctx context.Context) error {
	srv := &http.Server{
		Addr:              s.addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shCtx)
	}()

	log.Printf("[API] listening on http://%s", s.addr)
	err := srv.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	cfg := s.cfgMgr.Get()
	startOfDay := time.Now().UTC().Truncate(24 * time.Hour)
	pnl, wins, closedCount, _ := s.store.DailyRealizedPnL(startOfDay, string(cfg.RunMode))
	exec := s.activeExec()

	writeJSON(w, http.StatusOK, map[string]any{
		"summary":         cfg.SummaryLine(),
		"config":          cfg,
		"tracked_count":   s.hub.TrackedCount(),
		"ready_20d":       s.hub.Ready20dCount(),
		"last_ws_update":  s.hub.LastWSUpdate(),
		"open_positions":  exec.OpenCount(),
		"open_limits":     len(exec.OpenLimitOrders()),
		"live_configured": cfg.Exchange.APIKey != "" && cfg.Exchange.APISecret != "",
		"daily_pnl":       pnl,
		"daily_wins":      wins,
		"daily_closed":    closedCount,
	})
}

func (s *Server) handlePositions(w http.ResponseWriter, _ *http.Request) {
	positions := s.activeExec().Positions()
	type posView struct {
		execution.Position
		MarkPrice     float64 `json:"mark_price"`
		UnrealizedPnL float64 `json:"unrealized_pnl"`
		UnrealizedPct float64 `json:"unrealized_pct"`
	}
	out := make([]posView, 0, len(positions))
	for _, p := range positions {
		mark, _ := s.hub.LastPrice(p.Symbol)
		upnl, pct := execution.UnrealizedPnL(p, mark)
		out = append(out, posView{
			Position:      p,
			MarkPrice:     mark,
			UnrealizedPnL: upnl,
			UnrealizedPct: pct,
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleLimits(w http.ResponseWriter, _ *http.Request) {
	limits := s.activeExec().OpenLimitOrders()
	type limitView struct {
		execution.LimitOrder
		MarkPrice   float64 `json:"mark_price"`
		DistancePct float64 `json:"distance_pct"`
	}
	out := make([]limitView, 0, len(limits))
	for _, lo := range limits {
		mark, _ := s.hub.LastPrice(lo.Symbol)
		dist := 0.0
		if mark > 0 {
			dist = (lo.Price - mark) / mark * 100.0
		}
		out = append(out, limitView{
			LimitOrder:  lo,
			MarkPrice:   mark,
			DistancePct: dist,
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleSignals(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	recs, err := s.store.RecentSignals(limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, recs)
}

func (s *Server) handleOrders(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	recs, err := s.store.RecentOrders(limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, recs)
}

func (s *Server) handleAnalytics(w http.ResponseWriter, r *http.Request) {
	rng := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("range")))
	mode := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("mode")))
	if mode == "" {
		mode = string(s.cfgMgr.Get().RunMode)
	}
	if mode == "all" {
		mode = ""
	}
	now := time.Now().UTC()
	var since time.Time
	switch rng {
	case "day", "today", "1d":
		since = now.Truncate(24 * time.Hour)
	case "week", "7d":
		since = now.Add(-7 * 24 * time.Hour)
	case "month", "30d":
		since = now.Add(-30 * 24 * time.Hour)
	case "all", "":
		since = time.Unix(0, 0).UTC()
	default:
		since = now.Add(-7 * 24 * time.Hour)
	}
	rep, err := s.store.BuildAnalytics(since, mode)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleIntel(w http.ResponseWriter, _ *http.Request) {
	if s.intelProvider == nil {
		writeJSON(w, http.StatusOK, map[string]any{"calendar": nil, "bsc": nil})
		return
	}
	writeJSON(w, http.StatusOK, s.intelProvider())
}

func (s *Server) handleCommand(w http.ResponseWriter, r *http.Request) {
	// CSRF protection: require application/json so browser simple cross-site requests cannot invoke commands.
	ct := r.Header.Get("Content-Type")
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil || mediaType != "application/json" {
		writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "Content-Type must be application/json"})
		return
	}

	// Reject cross-origin browser requests.
	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" && !isSameOrigin(origin, r.Host) {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden origin"})
		return
	}

	// Optional bearer/header token check when auth_enabled=false but api.auth_token is configured.
	if cfg := s.cfgMgr.Get().API; !cfg.AuthEnabled {
		if token := strings.TrimSpace(cfg.AuthToken); token != "" && !matchAuthToken(r, token) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
	}

	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	var body struct {
		Command string `json:"command"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	reply := s.router.Handle(r.Context(), body.Command)
	writeJSON(w, http.StatusOK, map[string]string{"reply": reply})
}

func isSameOrigin(origin, reqHost string) bool {
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	if strings.EqualFold(u.Host, reqHost) {
		return true
	}
	oh, op, err1 := net.SplitHostPort(u.Host)
	rh, rp, err2 := net.SplitHostPort(reqHost)
	if err1 != nil {
		oh, op = u.Host, ""
	}
	if err2 != nil {
		rh, rp = reqHost, ""
	}
	isLoopback := func(h string) bool {
		return strings.EqualFold(h, "localhost") || h == "127.0.0.1" || h == "::1"
	}
	return op == rp && isLoopback(oh) && isLoopback(rh)
}

func matchAuthToken(r *http.Request, expected string) bool {
	got := strings.TrimSpace(r.Header.Get("X-API-Token"))
	if got == "" {
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
			got = strings.TrimSpace(auth[7:])
		}
	}
	return len(got) == len(expected) && subtle.ConstantTimeCompare([]byte(got), []byte(expected)) == 1
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
