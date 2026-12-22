package market

import (
	"testing"
	"time"
)

func TestHubAggregationAndSeed1mMerge(t *testing.T) {
	hub := NewHub()
	base := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)

	// Simulate a live closed 1m candle arriving from WS BEFORE Seed1m finishes.
	liveBar := Candle{
		OpenTime:  base.Add(30 * time.Minute),
		CloseTime: base.Add(31*time.Minute - time.Millisecond),
		Open:      100,
		High:      105,
		Low:       99,
		Close:     104,
		Volume:    50,
		Closed:    true,
	}
	hub.UpdateKline1m("BTCUSDT", liveBar, base.Add(31*time.Minute))

	// Seed 30 historical closed 1m candles [10:00 .. 10:29]
	hist := make([]Candle, 0, 30)
	for i := 0; i < 30; i++ {
		ts := base.Add(time.Duration(i) * time.Minute)
		hist = append(hist, Candle{
			OpenTime:  ts,
			CloseTime: ts.Add(time.Minute - time.Millisecond),
			Open:      90 + float64(i)*0.1,
			High:      91 + float64(i)*0.1,
			Low:       89 + float64(i)*0.1,
			Close:     90.5 + float64(i)*0.1,
			Volume:    10,
			Closed:    true,
		})
	}
	hub.Seed1m("BTCUSDT", hist)

	snap, ok := hub.Snapshot("BTCUSDT")
	if !ok {
		t.Fatalf("expected snapshot")
	}
	// 30 seeded + 1 live newer candle preserved = 31
	if len(snap.Closed1m) != 31 {
		t.Fatalf("expected 31 closed 1m candles (merged), got %d", len(snap.Closed1m))
	}
	if snap.Closed1m[30].Close != 104 {
		t.Fatalf("expected preserved live candle close=104, got %.2f", snap.Closed1m[30].Close)
	}
	if len(snap.Closed3m) != 10 {
		t.Fatalf("expected 10 closed 3m bars, got %d", len(snap.Closed3m))
	}
	if len(snap.Closed10m) != 3 {
		t.Fatalf("expected 3 closed 10m bars, got %d", len(snap.Closed10m))
	}
	if len(snap.Closed30m) != 1 || snap.Closed30mVersion == 0 {
		t.Fatalf("expected 1 aggregated 30m bar and version > 0, got len=%d ver=%d", len(snap.Closed30m), snap.Closed30mVersion)
	}
}

func TestHub20dHistoryAnd30mVersion(t *testing.T) {
	hub := NewHub()
	day0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	daily := make([]Candle, 0, 20)
	for i := 0; i < 20; i++ {
		ts := day0.Add(time.Duration(i) * 24 * time.Hour)
		daily = append(daily, Candle{
			OpenTime:  ts,
			CloseTime: ts.Add(24*time.Hour - time.Millisecond),
			Open:      10,
			High:      10 + float64(i),
			Low:       5 + float64(i)*0.1,
			Close:     10 + float64(i)*0.5,
			Closed:    true,
		})
	}
	hub.Seed1d("ETHUSDT", daily)

	snap, _ := hub.Snapshot("ETHUSDT")
	if !snap.History20dReady || snap.High20d != 29 || snap.Low20d != 5 {
		t.Fatalf("unexpected 20d range: ready=%v high=%.2f low=%.2f", snap.History20dReady, snap.High20d, snap.Low20d)
	}

	v0 := snap.Closed30mVersion
	hub.Seed30m("ETHUSDT", []Candle{{OpenTime: day0, CloseTime: day0.Add(30*time.Minute - time.Millisecond), High: 12, Low: 10, Close: 11, Closed: true}})
	snap2, _ := hub.Snapshot("ETHUSDT")
	if snap2.Closed30mVersion <= v0 {
		t.Fatalf("expected Closed30mVersion to increment after Seed30m")
	}
}
