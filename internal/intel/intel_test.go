package intel

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fomo/internal/config"
)

func TestCalendarWatcherFilterAndPauseWindow(t *testing.T) {
	now := time.Date(2026, 12, 22, 13, 25, 0, 0, time.UTC)
	cpiTime := now.Add(5 * time.Minute) // 13:30 UTC

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[
			{"title":"Core CPI m/m","country":"USD","date":"` + cpiTime.Format(time.RFC3339) + `","impact":"High","forecast":"0.3%","previous":"0.2%"},
			{"title":"Low Impact Speech","country":"USD","date":"` + cpiTime.Format(time.RFC3339) + `","impact":"Low"},
			{"title":"EUR CPI y/y","country":"EUR","date":"` + cpiTime.Format(time.RFC3339) + `","impact":"High"}
		]`))
	}))
	defer srv.Close()

	cfg := config.DefaultConfig().Intel.Calendar
	cfg.Enabled = true
	cfg.FeedURL = srv.URL
	cfg.PauseBeforeMinutes = 10
	cfg.PauseAfterMinutes = 10
	cfg.RemindMinutesBefore = 30

	var alerts []string
	var paused []MacroEvent
	w := NewCalendarWatcher(
		func() config.CalendarConfig { return cfg },
		func(msg string) { alerts = append(alerts, msg) },
		func(ev MacroEvent) { paused = append(paused, ev) },
	)

	if err := w.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	upcoming := w.UpcomingEvents(now, 10)
	if len(upcoming) != 1 || upcoming[0].Title != "Core CPI m/m" {
		t.Fatalf("expected only USD High CPI event, got %+v", upcoming)
	}

	ps := w.PauseWindow(now)
	if !ps.Paused || ps.Event == nil || ps.Event.Title != "Core CPI m/m" {
		t.Fatalf("expected pause window active 5m before CPI, got %+v", ps)
	}
	if ps2 := w.PauseWindow(now.Add(30 * time.Minute)); ps2.Paused {
		t.Fatalf("expected pause window inactive 25m after CPI, got %+v", ps2)
	}

	w.EvaluateAlerts(now)
	if len(paused) != 1 || len(alerts) < 1 {
		t.Fatalf("expected reminder + pause alerts, alerts=%d paused=%d", len(alerts), len(paused))
	}
}

func TestBSCWatcherDetectsLargeCEXDeposit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body strings.Builder
		buf := make([]byte, 2048)
		n, _ := r.Body.Read(buf)
		body.Write(buf[:n])
		if strings.Contains(body.String(), "eth_blockNumber") {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x100"}`))
			return
		}
		// Transfer 2,000,000 tokens (18 decimals = 0x1a784379d99db42000000) to Binance Hot Wallet 6
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":[{
			"address":"0x1111111111111111111111111111111111111111",
			"topics":[
				"0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
				"0x000000000000000000000000aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				"0x0000000000000000000000008894e0a0c962cb723c1976a4421c95949be2d4e3"
			],
			"data":"0x00000000000000000000000000000000000000000001a784379d99db42000000",
			"transactionHash":"0xabcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
			"blockNumber":"0xff",
			"logIndex":"0x0"
		}]}`))
	}))
	defer srv.Close()

	cfg := config.BSCConfig{
		Enabled:             true,
		RPCURL:              srv.URL,
		PollIntervalSeconds: 20,
		MinTransferUSD:      1_000_000,
		Tokens: []config.BSCTokenConfig{
			{Symbol: "AGT", Address: "0x1111111111111111111111111111111111111111", Decimals: 18},
		},
	}

	var alerts []string
	w := NewBSCWatcher(
		func() config.BSCConfig { return cfg },
		func(sym string) (float64, bool) { return 1.0, true }, // $1 per token -> $2M deposit
		func(msg string) { alerts = append(alerts, msg) },
	)

	if err := w.PollOnce(context.Background()); err != nil {
		t.Fatalf("poll once: %v", err)
	}
	if len(alerts) != 1 || !strings.Contains(alerts[0], "Binance Hot Wallet 6") {
		t.Fatalf("expected 1 CEX deposit alert, got %+v", alerts)
	}
	// Duplicate poll should not re-alert the same tx/log
	if err := w.PollOnce(context.Background()); err != nil {
		t.Fatalf("poll twice: %v", err)
	}
	if len(alerts) != 1 {
		t.Fatalf("expected no duplicate alert, got %d", len(alerts))
	}
}
