package indicator

import (
	"math"
	"testing"
	"time"

	"fomo/internal/market"
)

func TestScreenshotAGTFormulas(t *testing.T) {
	// Verify exact numbers from the AGTUSDT 17:06:21 (Pin 1K) & 17:07:04 (Pin 2K) screenshot
	k1 := market.Candle{
		Open:  0.03123000,
		High:  0.03558000,
		Low:   0.03122000,
		Close: 0.03549000,
	}
	k2 := market.Candle{
		Open:  0.03556000,
		High:  0.03685000,
		Low:   0.03522000,
		Close: 0.03650000,
	}

	amp1k := Pin1KUpAmp(k1)
	if math.Abs(amp1k-13.93) > 0.01 {
		t.Fatalf("Pin1KUpAmp got %.4f%%, want 13.93%%", amp1k)
	}

	amp2k := Pin2KUpAmp(k1, k2)
	if math.Abs(amp2k-18.00) > 0.01 {
		t.Fatalf("Pin2KUpAmp got %.4f%%, want 18.00%%", amp2k)
	}

	tip1 := PinTipPositionUp(k1, 0.03549000)
	if math.Abs(tip1-0.979) > 0.001 {
		t.Fatalf("PinTipPositionUp(1K) got %.4f, want 0.979", tip1)
	}

	tip2 := PinTipPositionUp(k2, 0.03650000)
	if math.Abs(tip2-0.729) > 0.001 {
		t.Fatalf("PinTipPositionUp(2K) got %.4f, want 0.729", tip2)
	}
}

func TestClusterSupportResistance(t *testing.T) {
	// Synthesize 30m bars with repeated touches near 0.03624 (resistance) and 0.03548 (support)
	baseTime := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	bars := make([]market.Candle, 0, 40)
	pattern := []struct{ h, l float64 }{
		{0.0358, 0.0356}, {0.0359, 0.0357}, {0.03624, 0.0358}, {0.0359, 0.0357}, {0.0358, 0.03548},
		{0.0359, 0.0356}, {0.0360, 0.0357}, {0.03623, 0.0358}, {0.0360, 0.0357}, {0.0358, 0.03549},
	}
	for rep := 0; rep < 3; rep++ {
		for _, p := range pattern {
			bars = append(bars, market.Candle{
				OpenTime: baseTime.Add(time.Duration(len(bars)) * 30 * time.Minute),
				Open:     (p.h + p.l) / 2,
				High:     p.h,
				Low:      p.l,
				Close:    (p.h + p.l) / 2,
				Closed:   true,
			})
		}
	}

	supports, resistances := ClusterSupportResistance(bars, 2, 0.4)
	if len(resistances) == 0 || len(supports) == 0 {
		t.Fatalf("expected non-empty supports (%d) and resistances (%d)", len(supports), len(resistances))
	}
	res, ok := NearestAbove(0.0359, resistances)
	if !ok || math.Abs(res.Price-0.036235) > 0.0002 || res.Confirmations < 4 {
		t.Fatalf("unexpected resistance cluster: %+v (ok=%v)", res, ok)
	}
	sup, ok := NearestBelow(0.0359, supports)
	if !ok || math.Abs(sup.Price-0.035485) > 0.0002 || sup.Confirmations < 4 {
		t.Fatalf("unexpected support cluster: %+v (ok=%v)", sup, ok)
	}
}
