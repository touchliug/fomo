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

func newTestServer(t *testing.T, authToken string) *Server {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cfg := config.DefaultConfig()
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

func TestAPIStatusAndCommandSecurity(t *testing.T) {
	srv := newTestServer(t, "")
	h := srv.Handler()

	// 1. GET /api/status succeeds
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/status", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	// 2. POST /api/command rejects non-JSON Content-Type (blocks simple-request CSRF)
	req := httptest.NewRequest(http.MethodPost, "/api/command", bytes.NewBufferString(`{"command":"/closeall"}`))
	req.Header.Set("Content-Type", "text/plain")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for text/plain, got %d", rec.Code)
	}

	// 3. POST /api/command rejects cross-origin browser requests
	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/api/command", bytes.NewBufferString(`{"command":"/status"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "https://evil.example.com")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-origin, got %d", rec.Code)
	}

	// 4. Valid same-origin JSON command succeeds
	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/api/command", bytes.NewBufferString(`{"command":"/status"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "http://localhost:8080")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["reply"] == "" {
		t.Fatalf("unexpected reply body: %s", rec.Body.String())
	}
}

func TestAPIAuthToken(t *testing.T) {
	srv := newTestServer(t, "secret-token")
	h := srv.Handler()

	req := httptest.NewRequest(http.MethodPost, "/api/command", bytes.NewBufferString(`{"command":"/status"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/command", bytes.NewBufferString(`{"command":"/status"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with bearer token, got %d", rec.Code)
	}
}
