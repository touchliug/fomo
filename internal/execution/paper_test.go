package execution

import (
	"context"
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
	cfg.Risk.PaperSlippageBps = 0
	cfg.Risk.PaperFeeBps = 4
	cfg.Trading.StopLossPct = 2.5

	sig := strategy.Signal{
		Symbol: "AGTUSDT",
		Type:   strategy.SignalPin1KUp,
		Side:   "SELL",
		Price:  1.00,
	}

	pos, err := exec.OpenMarket(context.Background(), sig, 200.0, cfg)
	if err != nil {
		t.Fatalf("open market: %v", err)
	}
	if pos.StopLoss != 1.025 || pos.PositionSide != "SHORT" {
		t.Fatalf("short stop loss got %.4f ps=%s, want 1.0250 SHORT", pos.StopLoss, pos.PositionSide)
	}
	if exec.OpenCount() != 1 {
		t.Fatalf("expected 1 open position")
	}

	exec.OnPriceTick("AGTUSDT", 0.98, cfg)
	if closedRec != nil {
		t.Fatalf("position should not close on favorable price")
	}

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

func TestPaperExecutorRestartPreservesTrailingAndRollbackOnDBError(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "restart.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	exec1, err := NewPaperExecutor(st, nil)
	if err != nil {
		t.Fatalf("exec1: %v", err)
	}

	cfg := config.DefaultConfig()
	cfg.Risk.PaperSlippageBps = 0
	cfg.Trading.StopLossPct = 3.0
	cfg.Trading.TrailingStopPct = 1.0

	_, err = exec1.OpenMarket(context.Background(), strategy.Signal{
		Symbol: "TAKEUSDT",
		Type:   strategy.SignalPin1KUp,
		Side:   "SELL",
		Price:  100.0,
	}, 200, cfg)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	exec1.OnPriceTick("TAKEUSDT", 95.0, cfg)

	var closedRec *CloseReceipt
	exec2, err := NewPaperExecutor(st, func(rec CloseReceipt) {
		r := rec
		closedRec = &r
	})
	if err != nil {
		t.Fatalf("exec2: %v", err)
	}
	positions := exec2.Positions()
	if len(positions) != 1 || positions[0].TrailingPct != 1.0 || positions[0].BestPrice != 95.0 || positions[0].StopLossPct != 3.0 {
		t.Fatalf("expected restored trailing/best/slPct, got %+v", positions)
	}

	exec2.OnPriceTick("TAKEUSDT", 96.0, cfg)
	if closedRec == nil {
		t.Fatalf("expected restored trailing stop to trigger")
	}

	_ = st.Close()
	if _, err := exec2.OpenMarket(context.Background(), strategy.Signal{
		Symbol: "FAILUSDT",
		Type:   strategy.SignalPin1KUp,
		Side:   "SELL",
		Price:  10.0,
	}, 200, cfg); err == nil {
		t.Fatalf("expected error when sqlite is closed")
	}
	if exec2.HasOpen("FAILUSDT") {
		t.Fatalf("expected in-memory position rolled back on DB insert error")
	}
}

func TestPaperExecutorMovingLimitAndManualClose(t *testing.T) {
	exec, err := NewPaperExecutor(nil, nil)
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	var filled *Position
	exec.SetOnLimitFilled(func(pos Position) {
		cp := pos
		filled = &cp
	})

	cfg := config.DefaultConfig()
	cfg.Trading.TakeProfitPct = 1.0 // should be ignored when ManualClose=true
	cfg.Trading.StopLossPct = 2.5

	lo, err := exec.UpsertLimitOrder(context.Background(), LimitOrder{
		Symbol:       "ETHUSDT",
		Strategy:     "ETH_MANUAL_LIMIT",
		Side:         "SELL",
		PositionSide: "SHORT",
		Price:        2025.0,
		Quantity:     2.0,
		NotionalUSDT: 4050.0,
		ManualClose:  true,
	}, cfg)
	if err != nil || lo.Price != 2025.0 {
		t.Fatalf("upsert limit failed: %+v err=%v", lo, err)
	}

	// Intrabar high hits 2026 -> fills resting limit at 2025
	exec.OnPriceRange("ETHUSDT", 2010.0, 2026.0, 2000.0, cfg)
	if filled == nil || !filled.ManualClose || filled.EntryPrice != 2025.0 {
		t.Fatalf("expected manual-close limit fill at 2025, got %+v", filled)
	}
	if len(exec.OpenLimitOrders()) != 0 || exec.OpenCount() != 1 {
		t.Fatalf("expected 0 resting limits and 1 open position")
	}

	// Price drops 5% -> ManualClose must NOT trigger TakeProfitPct=1.0
	exec.OnPriceTick("ETHUSDT", 1900.0, cfg)
	if exec.OpenCount() != 1 {
		t.Fatalf("expected manual-close position to remain open on profit")
	}

	// Intrabar wick hits StopLoss (2025 * 1.025 = 2075.625) even though close recovers to 2010 -> must stop out!
	exec.OnPriceRange("ETHUSDT", 2010.0, 2080.0, 2005.0, cfg)
	if exec.OpenCount() != 0 {
		t.Fatalf("expected intrabar wick stop-loss to close position")
	}
}
