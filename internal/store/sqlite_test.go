package store

import (
	"path/filepath"
	"testing"
	"time"

	"fomo/internal/config"
)

func TestStoreCRUDAndMigrations(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Overrides persistence
	cfg := config.DefaultConfig()
	cfg.RunMode = config.ModeAlert
	cfg.Trading.StopLossPct = 3.2
	cfg.Trading.DailyWatchlist.Symbols = []string{"BTCUSDT", "ETHUSDT"}
	if err := st.SaveOverrides(cfg); err != nil {
		t.Fatalf("save overrides: %v", err)
	}
	ov, err := st.LoadOverrides()
	if err != nil || ov == nil || *ov.RunMode != config.ModeAlert || *ov.StopLossPct != 3.2 {
		t.Fatalf("unexpected overrides: %+v err=%v", ov, err)
	}

	// Signals insert & query
	if _, err := st.InsertSignal(SignalRecord{
		Timestamp:  time.Now().UTC(),
		Symbol:     "AGTUSDT",
		SignalType: "PIN_1K_UP",
		Direction:  "SELL",
		Price:      0.035,
		Amplitude:  12.5,
		PosStars:   1,
		NegStars:   -1,
		Action:     "ORDERED",
		Summary:    "[Pin 1K 上涨振幅警报]",
		DetailJSON: "{}",
	}); err != nil {
		t.Fatalf("insert signal: %v", err)
	}
	sigs, err := st.RecentSignals(10)
	if err != nil || len(sigs) != 1 || sigs[0].Symbol != "AGTUSDT" {
		t.Fatalf("unexpected signals: %+v err=%v", sigs, err)
	}

	// Orders lifecycle with trailing/best_price fields
	now := time.Now().UTC()
	if err := st.InsertOrder(OrderRecord{
		OrderID:       "ORD-1",
		Mode:          "paper",
		Symbol:        "AGTUSDT",
		Strategy:      "PIN_1K_UP",
		Side:          "SELL",
		EntryPrice:    100,
		Quantity:      2,
		NotionalUSDT:  200,
		StopLoss:      102.5,
		StopLossPct:   2.5,
		TrailingPct:   1.5,
		BestPrice:     100,
		Status:        "OPEN",
		FeeUSDT:       0.08,
		OpenedAt:      now,
	}); err != nil {
		t.Fatalf("insert order: %v", err)
	}
	if err := st.UpdateOrderBestPrice("ORD-1", 95.5); err != nil {
		t.Fatalf("update best price: %v", err)
	}
	open, err := st.OpenOrders("paper")
	if err != nil || len(open) != 1 || open[0].TrailingPct != 1.5 || open[0].BestPrice != 95.5 || open[0].StopLossPct != 2.5 {
		t.Fatalf("unexpected open order: %+v err=%v", open, err)
	}

	if err := st.CloseOrder("ORD-1", 97, "触发 1.5% 移动止盈", 5.84, 0.16, now.Add(time.Minute)); err != nil {
		t.Fatalf("close order: %v", err)
	}
	pnl, wins, closed, err := st.DailyRealizedPnL(now.Truncate(24*time.Hour), "paper")
	if err != nil || closed != 1 || wins != 1 || pnl < 5.8 {
		t.Fatalf("unexpected daily pnl: pnl=%.2f wins=%d closed=%d err=%v", pnl, wins, closed, err)
	}

	// Diff-only RuntimeOverrides must NOT clobber untouched YAML fields
	baseCfg := config.DefaultConfig()
	mgr := config.NewManager(baseCfg, nil)
	_, err = mgr.Update(func(c *config.Config) error {
		c.Trading.StopLossPct = 3.5
		return nil
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if err := st.SaveRuntimeOverrides(mgr.Overrides()); err != nil {
		t.Fatalf("save runtime overrides: %v", err)
	}
	loadedOv, err := st.LoadOverrides()
	if err != nil || loadedOv == nil || loadedOv.StopLossPct == nil || *loadedOv.StopLossPct != 3.5 || loadedOv.AutoOrder != nil {
		t.Fatalf("expected only StopLossPct=3.5 in overrides (AutoOrder=nil), got %+v err=%v", loadedOv, err)
	}

	// PruneOldSignals deletes expired rows without touching recent ones
	if _, err := st.InsertSignal(SignalRecord{
		Timestamp:  now.Add(-45 * 24 * time.Hour),
		Symbol:     "OLDUSDT",
		SignalType: "PIN_1K_UP",
		Direction:  "SELL",
		Price:      1.0,
		Action:     "ALERT_ONLY",
		Summary:    "old",
		DetailJSON: "{}",
	}); err != nil {
		t.Fatalf("insert old signal: %v", err)
	}
	pruned, err := st.PruneOldSignals(30 * 24 * time.Hour)
	if err != nil || pruned != 1 {
		t.Fatalf("expected 1 old signal pruned, got %d err=%v", pruned, err)
	}

	// BuildAnalytics computes strategy attribution, equity curve, profit factor & max drawdown
	_ = st.InsertOrder(OrderRecord{OrderID: "ORD-2", Mode: "paper", Symbol: "ETHUSDT", Strategy: "PIN_1K_DOWN", Side: "BUY", EntryPrice: 2000, Quantity: 1, NotionalUSDT: 2000, StopLoss: 1950, Status: "OPEN", OpenedAt: now.Add(2 * time.Minute)})
	_ = st.CloseOrder("ORD-2", 1980, "止损", -10.0, 0.2, now.Add(5*time.Minute))
	_ = st.InsertOrder(OrderRecord{OrderID: "ORD-3", Mode: "paper", Symbol: "AGTUSDT", Strategy: "PIN_1K_UP", Side: "SELL", EntryPrice: 1, Quantity: 200, NotionalUSDT: 200, StopLoss: 1.025, Status: "OPEN", OpenedAt: now.Add(6 * time.Minute)})
	_ = st.CloseOrder("ORD-3", 0.9, "止盈", 20.0, 0.16, now.Add(10*time.Minute))

	rep, err := st.BuildAnalytics(now.Truncate(24*time.Hour), "paper")
	if err != nil {
		t.Fatalf("build analytics: %v", err)
	}
	if rep.TotalTrades != 3 || rep.Wins != 2 || rep.Losses != 1 || rep.MaxDrawdown != 10.0 || len(rep.ByStrategy) != 2 || len(rep.EquityCurve) != 3 {
		t.Fatalf("unexpected analytics report: %+v", rep)
	}
	txt := FormatReportText("测试战报", rep)
	if txt == "" {
		t.Fatalf("expected non-empty formatted report")
	}
}
