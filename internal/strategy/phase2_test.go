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

func TestPinTipPullbackGateAndVolumeDropFilters(t *testing.T) {
	cfg := config.DefaultConfig()
	pin := NewPinEngine()
	now := time.Now().UTC()

	// 1. Vertical spike at PinTipPos=1.0 (> 0.85) -> alerts with PauseReason, NOT OrderEligible
	snap1 := market.Snapshot{
		Symbol:          "AGTUSDT",
		Price:           1.10,
		EventTime:       now,
		History20dReady: true,
		HasCurrent1m:    true,
		Current1m:       market.Candle{OpenTime: now.Truncate(time.Minute), Open: 1.00, High: 1.10, Low: 1.00, Close: 1.10},
	}
	sigs1 := pin.Evaluate(snap1, cfg)
	if len(sigs1) != 1 || sigs1[0].OrderEligible || !strings.Contains(sigs1[0].PauseReason, "针尖位置") {
		t.Fatalf("expected vertical spike paused awaiting pullback, got %+v", sigs1)
	}

	// 2. 5s later price pulls back to 1.075 (PinTipPos=0.75 <= 0.85) -> separate debounce bucket allows OrderEligible=true!
	snap2 := snap1
	snap2.Price = 1.075
	snap2.EventTime = now.Add(5 * time.Second)
	snap2.Current1m.Close = 1.075
	sigs2 := pin.Evaluate(snap2, cfg)
	if len(sigs2) != 1 || !sigs2[0].OrderEligible {
		t.Fatalf("expected pullback confirmation to become OrderEligible=true, got %+v", sigs2)
	}

	// 3. DailyVolumeDropEngine rejects stale 5m bars and long-lower-wick hammer bars
	vd := NewDailyVolumeDropEngine()
	bars := make([]market.Candle, 0, 21)
	for i := 0; i < 20; i++ {
		bars = append(bars, market.Candle{OpenTime: now.Add(time.Duration(i-25) * 5 * time.Minute), Open: 1.0, High: 1.02, Low: 0.99, Close: 1.0, Volume: 1000, Closed: true})
	}
	// Hammer bar: Open=1.00, Close=0.97 (body=0.03), Low=0.93 (lowerWick=0.04 -> ratio 1.33 > 0.5)
	bars = append(bars, market.Candle{OpenTime: now.Add(-5 * time.Minute), Open: 1.0, High: 1.0, Low: 0.93, Close: 0.97, Volume: 5000, Closed: true})
	if res := vd.Evaluate(market.Snapshot{Symbol: "AGTUSDT", Price: 0.97, EventTime: now, History20dReady: true, Closed5m: bars}, cfg, true); len(res) != 0 {
		t.Fatalf("expected hammer bar with long lower wick to be rejected, got %+v", res)
	}

	// 4. Pin 2K composite PinTipPos must measure against [prev.Open, max(prev.High, cur.High)] (not cur.Open!)
	// prev: 1.00 -> 1.15 (close 1.14), cur: open 1.14, high 1.16, close 1.138 -> 2K tip = (1.138-1.00)/(1.16-1.00) = 0.8625 (> 0.85 -> paused!)
	pin2 := NewPinEngine()
	sigs2k := pin2.Evaluate(market.Snapshot{
		Symbol:          "TAKEUSDT",
		Price:           1.138,
		EventTime:       now,
		History20dReady: true,
		HasCurrent1m:    true,
		Current1m:       market.Candle{OpenTime: now.Truncate(time.Minute), Open: 1.14, High: 1.16, Low: 1.135, Close: 1.138},
		Closed1m:        []market.Candle{{OpenTime: now.Add(-time.Minute).Truncate(time.Minute), Open: 1.00, High: 1.15, Low: 1.00, Close: 1.14, Closed: true}},
	}, cfg)
	if len(sigs2k) != 1 || sigs2k[0].Type != SignalPin2KUp || sigs2k[0].PinTipPos < 0.86 || sigs2k[0].OrderEligible {
		t.Fatalf("expected 2K composite PinTipPos ~0.8625 (>0.85 paused), got %+v", sigs2k)
	}

	// 5. Extreme negative funding rate (-0.8% <= -0.5%) blocks short auto-order to avoid short squeeze
	pin3 := NewPinEngine()
	sigsFund := pin3.Evaluate(market.Snapshot{
		Symbol:          "POWERUSDT",
		Price:           1.07,
		EventTime:       now,
		History20dReady: true,
		HasFundingRate:  true,
		FundingRate:     -0.008, // -0.8%
		HasCurrent1m:    true,
		Current1m:       market.Candle{OpenTime: now.Truncate(time.Minute), Open: 1.00, High: 1.10, Low: 1.00, Close: 1.07},
	}, cfg)
	if len(sigsFund) != 1 || sigsFund[0].OrderEligible || !strings.Contains(sigsFund[0].PauseReason, "资金费率") {
		t.Fatalf("expected extreme negative funding rate to pause short auto-order, got %+v", sigsFund)
	}
}

func TestBoll10mPierceAndAutoPoolSelection(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Trading.Pin.Boll10mPierceEnabled = true
	cfg.Trading.Pin.MaxPinTipPosForOrder = 0 // isolate pierce trigger
	now := time.Now().UTC()

	// Build 22 closed 10m bars oscillating tightly around 1.00 (BOLL upper ~1.01, lower ~0.99, width ~0.02)
	closed10m := make([]market.Candle, 22)
	for i := range closed10m {
		c := 1.00 + float64(i%2)*0.005
		closed10m[i] = market.Candle{OpenTime: now.Add(time.Duration(i-22) * 10 * time.Minute), Open: 1.00, High: c + 0.002, Low: 0.998, Close: c, Closed: true}
	}
	pin := NewPinEngine()
	// 1m bar spikes to 1.05 (+5% >= 4%, pierces upper ~1.01 by ~0.04 which is >> 50% of width ~0.01)
	sigs := pin.Evaluate(market.Snapshot{
		Symbol:          "AGTUSDT",
		Price:           1.045,
		EventTime:       now,
		History20dReady: true,
		HasCurrent1m:    true,
		Current1m:       market.Candle{OpenTime: now.Truncate(time.Minute), Open: 1.00, High: 1.05, Low: 1.00, Close: 1.045},
		Closed10m:       closed10m,
	}, cfg)
	foundPierce := false
	for _, s := range sigs {
		if s.Type == SignalBoll10mPierceUp && s.Side == "SELL" {
			foundPierce = true
		}
	}
	if !foundPierce {
		t.Fatalf("expected SignalBoll10mPierceUp in %+v", sigs)
	}

	// Verify auto-pool keeps pinned symbol, picks high-vol liquid contracts, excludes blacklist, reports diff
	dw := config.DailyWatchlistConfig{
		Symbols:              []string{"OLDUSDT"},
		PinnedSymbols:        []string{"PINUSDT"},
		AutoPoolEnabled:      true,
		AutoPoolMaxSize:      3,
		AutoPoolMinChangePct: 15,
		AutoPoolMinAmpPct:    20,
		AutoPoolMinQuoteVol:  20_000_000,
	}
	tickers := []market.Ticker24h{
		{Symbol: "HOTUSDT", PriceChangePc: 35, HighPrice: 1.5, LowPrice: 1.0, QuoteVolume: 80_000_000},
		{Symbol: "WARMUSDT", PriceChangePc: -22, HighPrice: 1.3, LowPrice: 1.0, QuoteVolume: 50_000_000},
		{Symbol: "ILLIQUSDT", PriceChangePc: 90, HighPrice: 2.0, LowPrice: 1.0, QuoteVolume: 1_000_000},
		{Symbol: "BADUSDT", PriceChangePc: 99, HighPrice: 2.0, LowPrice: 1.0, QuoteVolume: 100_000_000},
	}
	selected, added, removed := SelectAutoPool(tickers, dw, []string{"BADUSDT"})
	if len(selected) != 3 || selected[0] != "PINUSDT" || selected[1] != "HOTUSDT" || selected[2] != "WARMUSDT" {
		t.Fatalf("unexpected auto-pool selection: %+v", selected)
	}
	if len(removed) != 1 || removed[0] != "OLDUSDT" || len(added) != 3 {
		t.Fatalf("unexpected auto-pool diff: added=%+v removed=%+v", added, removed)
	}
}
