package api

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"time"

	"fomo/internal/config"
	"fomo/internal/execution"
	"fomo/internal/market"
	"fomo/internal/notify"
	"fomo/internal/store"
)

// Server exposes lightweight REST endpoints for dashboards, scripts, and future Web/App clients.
type Server struct {
	addr   string
	cfgMgr *config.Manager
	hub    *market.Hub
	paper  *execution.PaperExecutor
	store  *store.Store
	router *notify.CommandRouter
}

func NewServer(addr string, cfgMgr *config.Manager, hub *market.Hub, paper *execution.PaperExecutor, st *store.Store, router *notify.CommandRouter) *Server {
	return &Server{
		addr:   addr,
		cfgMgr: cfgMgr,
		hub:    hub,
		paper:  paper,
		store:  st,
		router: router,
	}
}

func (s *Server) Run(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/status", s.handleStatus)
	mux.HandleFunc("GET /api/positions", s.handlePositions)
	mux.HandleFunc("GET /api/signals", s.handleSignals)
	mux.HandleFunc("GET /api/orders", s.handleOrders)
	mux.HandleFunc("POST /api/command", s.handleCommand)

	srv := &http.Server{
		Addr:              s.addr,
		Handler:           mux,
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

	writeJSON(w, http.StatusOK, map[string]any{
		"summary":        cfg.SummaryLine(),
		"config":         cfg,
		"tracked_count":  s.hub.TrackedCount(),
		"ready_20d":      s.hub.Ready20dCount(),
		"last_ws_update": s.hub.LastWSUpdate(),
		"open_positions": s.paper.OpenCount(),
		"daily_pnl":      pnl,
		"daily_wins":     wins,
		"daily_closed":   closedCount,
	})
}

func (s *Server) handlePositions(w http.ResponseWriter, _ *http.Request) {
	positions := s.paper.Positions()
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

func (s *Server) handleCommand(w http.ResponseWriter, r *http.Request) {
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

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
