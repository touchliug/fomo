package execution

import (
	"path/filepath"
	"testing"

	"fomo/internal/config"
	"fomo/internal/store"
	"fomo/internal/strategy"
)

func TestPaperExecutorOpenAndStopLoss(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	var closedRec *CloseReceipt
	exec, err := NewPaperExecutor(st, func(rec CloseReceipt) {
		r := rec
		closedRec = &r
	})
	if err != nil {
		t.Fatalf("new paper executor: %v", err)
	}

	cfg := config.DefaultConfig()
	cfg.Risk.PaperSlippageBps = 0 // exact math check
	cfg.Risk.PaperFeeBps = 4
	cfg.Trading.StopLossPct = 2.5

	sig := strategy.Signal{
		Symbol: "AGTUSDT",
		Type:   strategy.SignalPin1KUp,
		Side:   "SELL",
		Price:  1.00,
	}

	pos, err := exec.OpenMarket(sig, 200.0, cfg)
	if err != nil {
		t.Fatalf("open market: %v", err)
	}
	if pos.StopLoss != 1.025 {
		t.Fatalf("short stop loss got %.4f, want 1.0250", pos.StopLoss)
	}
	if exec.OpenCount() != 1 {
		t.Fatalf("expected 1 open position")
	}

	// Price moves favorably -> should stay open
	exec.OnPriceTick("AGTUSDT", 0.98, cfg)
	if closedRec != nil {
		t.Fatalf("position should not close on favorable price")
	}

	// Price hits 2.5% stop loss -> should close immediately
	exec.OnPriceTick("AGTUSDT", 1.026, cfg)
	if closedRec == nil {
		t.Fatalf("expected stop loss close receipt")
	}
	if exec.OpenCount() != 0 {
		t.Fatalf("expected 0 open positions after SL")
	}
	if closedRec.RealizedPnL >= 0 {
		t.Fatalf("expected negative PnL on stop loss, got %.4f", closedRec.RealizedPnL)
	}
}
