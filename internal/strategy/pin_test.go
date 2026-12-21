package strategy

import (
	"strings"
	"testing"
	"time"

	"fomo/internal/config"
	"fomo/internal/market"
)

func TestPinEngineNonOffsettingStarsAndHistoryGate(t *testing.T) {
	cfg := config.DefaultConfig()
	eng := NewPinEngine()

	now := time.Now().UTC()

	// Build 25 closed 1m candles with tight BOLL band around 0.031, ending with 2 bullish bars
	closed1m := make([]market.Candle, 25)
	for i := range closed1m {
		open := 0.0310 + float64(i%2)*0.00005
		closePx := open + 0.00004
		closed1m[i] = market.Candle{
			OpenTime: now.Add(time.Duration(i-25) * time.Minute),
			Open:     open,
			High:     closePx + 0.00002,
			Low:      open - 0.00002,
			Close:    closePx,
			Volume:   1000,
			Closed:   true,
		}
	}

	// Build 20 closed 3m candles in uptrend so M7 > M14
	closed3m := make([]market.Candle, 20)
	for i := range closed3m {
		px := 0.0300 + float64(i)*0.0001
		closed3m[i] = market.Candle{
			OpenTime: now.Add(time.Duration(i-20) * 3 * time.Minute),
			Open:     px,
			High:     px + 0.0001,
			Low:      px - 0.0001,
			Close:    px + 0.00005,
			Closed:   true,
		}
	}

	snap := market.Snapshot{
		Symbol:          "AGTUSDT",
		Price:           0.03549,
		EventTime:       now,
		Ticker24h:       market.Ticker24h{Symbol: "AGTUSDT", PriceChangePc: 8.49},
		PrevMin24hHigh:  0.03383,
		PrevMin24hLow:   0.03002,
		HasPrevMin24h:   true,
		TodayOpen:       0.0322,
		History20dReady: false, // should trigger pause gate
		HasCurrent1m:    true,
		Current1m: market.Candle{
			OpenTime:    now.Truncate(time.Minute),
			Open:        0.03123,
			High:        0.03558,
			Low:         0.03122,
			Close:       0.03549,
			Volume:      100000,
			QuoteVolume: 3440,
		},
		Closed1m: closed1m,
		Closed3m: closed3m,
	}

	sigs := eng.Evaluate(snap, cfg)
	if len(sigs) == 0 {
		t.Fatalf("expected at least 1 Pin signal")
	}
	sig := sigs[0]
	if sig.Type != SignalPin1KUp {
		t.Fatalf("got signal type %s, want %s", sig.Type, SignalPin1KUp)
	}
	if sig.PosStars != 1 {
		t.Fatalf("got pos stars %d, want 1 (2涨后上涨)", sig.PosStars)
	}
	if sig.NegStars > -3 {
		t.Fatalf("expected <= -3 neg stars (BOLL Q, 3m trend, prev 24h high), got %d", sig.NegStars)
	}
	if sig.PauseReason == "" {
		t.Fatalf("expected pause reason when History20dReady=false")
	}
	if sig.OrderEligible {
		t.Fatalf("expected OrderEligible=false")
	}
	if sig.SuggestedOrderUSDT != 200.0 {
		t.Fatalf("expected 200 USDT for 13.93%% spike, got %.2f", sig.SuggestedOrderUSDT)
	}

	card := sig.FormatCard("测试仅观察")
	if !strings.Contains(card, "(不抵消)") || !strings.Contains(card, "针尖位置: 0.979") {
		t.Fatalf("unexpected card output:\n%s", card)
	}
}
