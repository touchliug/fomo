package api

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"mime"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	sessionCookieName = "fomo_session"
	sessionTTL        = 24 * time.Hour
	maxLoginFailures  = 10
	lockoutDuration   = time.Minute
)

type sessionEntry struct {
	username  string
	expiresAt time.Time
}

type failEntry struct {
	count       int
	windowStart time.Time
	lockedUntil time.Time
}

type sessionManager struct {
	mu       sync.Mutex
	sessions map[string]sessionEntry
	failures map[string]*failEntry
}

func newSessionManager() *sessionManager {
	return &sessionManager{
		sessions: make(map[string]sessionEntry),
		failures: make(map[string]*failEntry),
	}
}

func (m *sessionManager) create(username string) (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	token := hex.EncodeToString(raw[:])
	now := time.Now()

	m.mu.Lock()
	defer m.mu.Unlock()
	// Prune expired sessions opportunistically
	for k, v := range m.sessions {
		if now.After(v.expiresAt) {
			delete(m.sessions, k)
		}
	}
	m.sessions[token] = sessionEntry{
		username:  username,
		expiresAt: now.Add(sessionTTL),
	}
	return token, nil
}

func (m *sessionManager) verify(token string) (string, bool) {
	if token == "" {
		return "", false
	}
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	ent, ok := m.sessions[token]
	if !ok {
		return "", false
	}
	if now.After(ent.expiresAt) {
		delete(m.sessions, token)
		return "", false
	}
	// Sliding expiration
	ent.expiresAt = now.Add(sessionTTL)
	m.sessions[token] = ent
	return ent.username, true
}

func (m *sessionManager) delete(token string) {
	if token == "" {
		return
	}
	m.mu.Lock()
	delete(m.sessions, token)
	m.mu.Unlock()
}

func (m *sessionManager) isLocked(ip string) (time.Duration, bool) {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	fe, ok := m.failures[ip]
	if !ok {
		return 0, false
	}
	if now.Before(fe.lockedUntil) {
		return fe.lockedUntil.Sub(now), true
	}
	return 0, false
}

func (m *sessionManager) recordFailure(ip string) {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	// Opportunistically prune expired failure entries to prevent unbounded memory growth.
	if len(m.failures) > 256 {
		for k, v := range m.failures {
			if now.After(v.lockedUntil) && now.Sub(v.windowStart) > lockoutDuration*2 {
				delete(m.failures, k)
			}
		}
	}
	fe, ok := m.failures[ip]
	if !ok || now.Sub(fe.windowStart) > lockoutDuration {
		fe = &failEntry{windowStart: now}
		m.failures[ip] = fe
	}
	fe.count++
	if fe.count >= maxLoginFailures {
		fe.lockedUntil = now.Add(lockoutDuration)
		fe.count = 0
	}
}

func (m *sessionManager) clearFailures(ip string) {
	m.mu.Lock()
	delete(m.failures, ip)
	m.mu.Unlock()
}

func constantTimeEqual(a, b string) bool {
	ha := sha256.Sum256([]byte(a))
	hb := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	// Trust X-Forwarded-For only when behind a local reverse proxy on loopback.
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			if first, _, ok := strings.Cut(xff, ","); ok {
				return strings.TrimSpace(first)
			}
			return xff
		}
	}
	return host
}

func isHTTPSRequest(r *http.Request) bool {
	return r.TLS != nil || strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https")
}

func (s *Server) authenticateRequest(r *http.Request) (string, bool) {
	cfg := s.cfgMgr.Get().API
	if !cfg.AuthEnabled {
		return cfg.Username, true
	}
	// Allow script/API clients with configured AuthToken
	if token := strings.TrimSpace(cfg.AuthToken); token != "" && matchAuthToken(r, token) {
		return "api-token", true
	}
	if ck, err := r.Cookie(sessionCookieName); err == nil {
		if user, ok := s.sessions.verify(ck.Value); ok {
			return user, true
		}
	}
	return "", false
}

func (s *Server) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, ok := s.authenticateRequest(r); !ok {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next(w, r)
	}
}

func (s *Server) handleAuthMe(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfgMgr.Get().API
	user, ok := s.authenticateRequest(r)
	writeJSON(w, http.StatusOK, map[string]any{
		"auth_enabled":  cfg.AuthEnabled,
		"authenticated": ok,
		"username":      user,
	})
}

func (s *Server) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	ct := r.Header.Get("Content-Type")
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil || mediaType != "application/json" {
		writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "Content-Type must be application/json"})
		return
	}
	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" && !isSameOrigin(origin, r.Host) {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden origin"})
		return
	}

	ip := clientIP(r)
	if remain, locked := s.sessions.isLocked(ip); locked {
		writeJSON(w, http.StatusTooManyRequests, map[string]string{
			"error": "尝试次数过多，请 " + remain.Truncate(time.Second).String() + " 后再试",
		})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	var body struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请求格式错误"})
		return
	}

	cfg := s.cfgMgr.Get().API
	userOK := constantTimeEqual(strings.TrimSpace(body.Username), cfg.Username)
	passOK := constantTimeEqual(body.Password, cfg.Password)
	if !userOK || !passOK {
		s.sessions.recordFailure(ip)
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "用户名或密码错误"})
		return
	}

	s.sessions.clearFailures(ip)
	tok, err := s.sessions.create(cfg.Username)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "创建会话失败"})
		return
	}

	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    tok,
		Path:     "/",
		HttpOnly: true,
		Secure:   isHTTPSRequest(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   int(sessionTTL.Seconds()),
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"username": cfg.Username,
	})
}

func (s *Server) handleAuthLogout(w http.ResponseWriter, r *http.Request) {
	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" && !isSameOrigin(origin, r.Host) {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden origin"})
		return
	}
	if ck, err := r.Cookie(sessionCookieName); err == nil {
		s.sessions.delete(ck.Value)
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   isHTTPSRequest(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   -1,
	})
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}
