package strategy

import (
	"math"
	"strings"
	"testing"
	"time"

	"fomo/internal/config"
	"fomo/internal/market"
)

func TestHighPriceCoinThresholdAndFalseBreakoutPlusStar(t *testing.T) {
	cfg := config.DefaultConfig()
	eng := NewPinEngine()
	now := time.Now().UTC()

	// Build 30m history with a confirmed resistance near 1570
	bars30m := make([]market.Candle, 0, 30)
	for i := 0; i < 30; i++ {
		hi := 1560.0
		if i == 5 || i == 15 || i == 25 {
			hi = 1570.0
		}
		bars30m = append(bars30m, market.Candle{
			OpenTime: now.Add(time.Duration(i-30) * 30 * time.Minute),
			Open:     1550,
			High:     hi,
			Low:      1545,
			Close:    1555,
			Closed:   true,
		})
	}

	// High-price coin (ETHUSDT > 30U): 1.15% spike should trigger (vs 8% for low-price coins)
	// High=1575 > 1570 resistance, Close=1568 < 1570 -> false breakout rejection (+1 star)
	snap := market.Snapshot{
		Symbol:          "ETHUSDT",
		Price:           1568.0,
		EventTime:       now,
		History20dReady: true,
		HasCurrent1m:    true,
		Current1m: market.Candle{
			OpenTime: now.Truncate(time.Minute),
			Open:     1555.0,
			High:     1575.0, // +1.286%
			Low:      1554.0,
			Close:    1568.0,
		},
		Closed30m:        bars30m,
		Closed30mVersion: 1,
	}

	sigs := eng.Evaluate(snap, cfg)
	if len(sigs) == 0 {
		t.Fatalf("expected high-price coin 1.28%% spike to trigger")
	}
	sig := sigs[0]
	if sig.PosStars < 1 {
		t.Fatalf("expected +1 star for false breakout rejection, got +%d/%d reasons=%v", sig.PosStars, sig.NegStars, sig.Reasons)
	}
	foundRejection := false
	for _, r := range sig.Reasons {
		if strings.Contains(r, "冲过压力后回到其下") {
			foundRejection = true
		}
	}
	if !foundRejection {
		t.Fatalf("expected rejection reason in %v", sig.Reasons)
	}
	if math.Abs(sig.Cur1mBodyPct-1.286) > 0.02 {
		t.Fatalf("expected directional excursion pct ~1.286%%, got %.4f%%", sig.Cur1mBodyPct)
	}
	// Default HighPriceAlertOnly=true prevents 1.28% high-price coin alert from auto-ordering
	if sig.OrderEligible || sig.PauseReason == "" {
		t.Fatalf("expected high-price 1.28%% alert to be alert-only (OrderEligible=false), got eligible=%v pause=%q", sig.OrderEligible, sig.PauseReason)
	}
}

func TestDailyVolumeDropShort(t *testing.T) {
	cfg := config.DefaultConfig()
	eng := NewDailyVolumeDropEngine()
	now := time.Now().UTC()

	closed5m := make([]market.Candle, 0, 21)
	for i := 0; i < 20; i++ {
		closed5m = append(closed5m, market.Candle{
			OpenTime: now.Add(time.Duration(i-21) * 5 * time.Minute),
			Open:     1.00,
			High:     1.02,
			Low:      0.99,
			Close:    1.00,
			Volume:   1000,
			Closed:   true,
		})
	}
	// Last 5m bar: 4x volume, -3% bearish body, closes below prev10 low (0.99)
	closed5m = append(closed5m, market.Candle{
		OpenTime: now.Add(-5 * time.Minute),
		Open:     1.00,
		High:     1.00,
		Low:      0.965,
		Close:    0.97,
		Volume:   4000,
		Closed:   true,
	})

	sigs := eng.Evaluate(market.Snapshot{
		Symbol:          "AGTUSDT",
		Price:           0.97,
		EventTime:       now,
		History20dReady: true,
		Closed5m:        closed5m,
	}, cfg, true)
	if len(sigs) != 1 || sigs[0].Type != SignalDailyVolDropShort || sigs[0].Side != "SELL" || !sigs[0].OrderEligible {
		t.Fatalf("expected eligible DailyVolDropShort signal, got %+v", sigs)
	}

	// Re-evaluating the exact same closed 5m bar 1m later must NOT re-trigger
	if dup := eng.Evaluate(market.Snapshot{
		Symbol:          "AGTUSDT",
		Price:           0.97,
		EventTime:       now.Add(time.Minute),
		History20dReady: true,
		Closed5m:        closed5m,
	}, cfg, true); len(dup) != 0 {
		t.Fatalf("expected no duplicate trigger on same 5m bar, got %+v", dup)
	}

	// A new consecutive closed 5m bar (even 4m59s later) MUST trigger
	closed5m = append(closed5m, market.Candle{
		OpenTime: now,
		Open:     0.97,
		High:     0.97,
		Low:      0.93,
		Close:    0.94,
		Volume:   5000,
		Closed:   true,
	})
	if next := eng.Evaluate(market.Snapshot{
		Symbol:          "AGTUSDT",
		Price:           0.94,
		EventTime:       now.Add(4*time.Minute + 59*time.Second),
		History20dReady: true,
		Closed5m:        closed5m,
	}, cfg, true); len(next) != 1 {
		t.Fatalf("expected consecutive 5m bar to trigger, got %+v", next)
	}
}

func TestETHSpreadCounterTrend(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Trading.ETH.Enabled = true
	cfg.Trading.ETH.UnilateralSpreadUSDT = 40.0
	cfg.Trading.ETH.OrderQtyETH = 2.0
	cfg.Trading.ETH.WindowMinutes = 5

	eng := NewETHSpreadEngine()
	now := time.Now().UTC()
	closed1m := []market.Candle{
		{Open: 2000, High: 2010, Low: 1995, Close: 2008, Closed: true},
		{Open: 2008, High: 2020, Low: 2005, Close: 2018, Closed: true},
		{Open: 2018, High: 2030, Low: 2015, Close: 2028, Closed: true},
		{Open: 2028, High: 2035, Low: 2025, Close: 2033, Closed: true},
	}
	snap := market.Snapshot{
		Symbol:       "ETHUSDT",
		Price:        2042.0,
		EventTime:    now,
		HasCurrent1m: true,
		Current1m:    market.Candle{Open: 2033, High: 2046, Low: 2030, Close: 2042},
		Closed1m:     closed1m,
	}

	sigs := eng.Evaluate(snap, cfg)
	if len(sigs) != 1 || sigs[0].Type != SignalETHSpreadUp || sigs[0].Side != "SELL" {
		t.Fatalf("expected counter-trend SELL on 5m +51U spread, got %+v", sigs)
	}
}
