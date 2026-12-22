package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"fomo/internal/config"
	"fomo/internal/execution"
	"fomo/internal/market"
	"fomo/internal/notify"
	"fomo/internal/store"
)

func newTestServer(t *testing.T, authEnabled bool, authToken string) *Server {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cfg := config.DefaultConfig()
	cfg.API.AuthEnabled = authEnabled
	cfg.API.Username = "admin"
	cfg.API.Password = "secret123"
	cfg.API.AuthToken = authToken
	cfgMgr := config.NewManager(cfg, nil)
	hub := market.NewHub()
	paper, err := execution.NewPaperExecutor(st, nil)
	if err != nil {
		t.Fatalf("paper exec: %v", err)
	}
	router := notify.NewCommandRouter(cfgMgr, hub, paper, st)
	return NewServer("127.0.0.1:0", cfgMgr, hub, paper, st, router)
}

func TestAPILoginSessionAndLogoutFlow(t *testing.T) {
	srv := newTestServer(t, true, "")
	h := srv.Handler()

	// 1. Unauthenticated /api/status returns 401
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/status", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated, got %d", rec.Code)
	}

	// 2. /api/auth/me reports auth_enabled=true, authenticated=false
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/auth/me", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /api/auth/me, got %d", rec.Code)
	}
	var me map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &me)
	if me["auth_enabled"] != true || me["authenticated"] != false {
		t.Fatalf("unexpected /api/auth/me: %+v", me)
	}

	// 3. Wrong password returns 401
	badReq := httptest.NewRequest(http.MethodPost, "/api/auth/login", bytes.NewBufferString(`{"username":"admin","password":"wrong"}`))
	badReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, badReq)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on wrong password, got %d", rec.Code)
	}

	// 4. Correct credentials issue HttpOnly fomo_session cookie
	okReq := httptest.NewRequest(http.MethodPost, "/api/auth/login", bytes.NewBufferString(`{"username":"admin","password":"secret123"}`))
	okReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, okReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on login, got %d: %s", rec.Code, rec.Body.String())
	}
	cookies := rec.Result().Cookies()
	var sessCookie *http.Cookie
	for _, c := range cookies {
		if c.Name == sessionCookieName {
			sessCookie = c
		}
	}
	if sessCookie == nil || !sessCookie.HttpOnly || sessCookie.Value == "" {
		t.Fatalf("expected HttpOnly session cookie, got %+v", cookies)
	}

	// 5. Authenticated session accesses /api/status and /api/command
	stReq := httptest.NewRequest(http.MethodGet, "/api/status", nil)
	stReq.AddCookie(sessCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, stReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with session cookie, got %d", rec.Code)
	}

	cmdReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/api/command", bytes.NewBufferString(`{"command":"/status"}`))
	cmdReq.Header.Set("Content-Type", "application/json")
	cmdReq.Header.Set("Origin", "http://localhost:8080")
	cmdReq.AddCookie(sessCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, cmdReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on command with cookie, got %d", rec.Code)
	}

	// 6. Logout invalidates session
	loReq := httptest.NewRequest(http.MethodPost, "/api/auth/logout", nil)
	loReq.AddCookie(sessCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, loReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on logout, got %d", rec.Code)
	}

	stReq2 := httptest.NewRequest(http.MethodGet, "/api/status", nil)
	stReq2.AddCookie(sessCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, stReq2)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 after logout, got %d", rec.Code)
	}
}

func TestAPICSRFAndTokenAuth(t *testing.T) {
	srv := newTestServer(t, true, "script-token")
	h := srv.Handler()

	// Script with Bearer token bypasses login cookie
	req := httptest.NewRequest(http.MethodPost, "/api/command", bytes.NewBufferString(`{"command":"/status"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer script-token")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with bearer token, got %d", rec.Code)
	}

	// Reject non-JSON Content-Type (CSRF guard)
	req = httptest.NewRequest(http.MethodPost, "/api/command", bytes.NewBufferString(`{"command":"/closeall"}`))
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("Authorization", "Bearer script-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for text/plain, got %d", rec.Code)
	}

	// Reject cross-origin browser requests
	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/api/command", bytes.NewBufferString(`{"command":"/status"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "https://evil.example.com")
	req.Header.Set("Authorization", "Bearer script-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-origin, got %d", rec.Code)
	}

	// Phase 3 authenticated analytics & intel endpoints
	for _, ep := range []string{"/api/analytics?range=week", "/api/intel"} {
		r := httptest.NewRequest(http.MethodGet, ep, nil)
		r.Header.Set("Authorization", "Bearer script-token")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("expected 200 on %s, got %d: %s", ep, w.Code, w.Body.String())
		}
	}
}
