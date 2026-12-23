package risk

import (
	"testing"
	"time"

	"fomo/internal/config"
	"fomo/internal/strategy"
)

func baseSignal() strategy.Signal {
	return strategy.Signal{
		Symbol:             "AGTUSDT",
		Type:               strategy.SignalPin1KUp,
		Side:               "SELL",
		Price:              0.035,
		PosStars:           1,
		NegStars:           -1,
		SuggestedOrderUSDT: 200,
		OrderEligible:      true,
	}
}

func TestGateChecks(t *testing.T) {
	now := time.Now()
	cfg := config.DefaultConfig()
	g := NewGate()

	// 1. Happy path (notional mode)
	dec := g.Check(baseSignal(), Context{
		Cfg:          cfg,
		LastWSUpdate: now.Add(-1 * time.Second),
		Now:          now,
	})
	if !dec.Allow || dec.NotionalUSDT != 200 {
		t.Fatalf("expected allow 200U, got %+v", dec)
	}

	// 2. Margin sizing mode multiplies by leverage
	marginCfg := cfg
	marginCfg.Trading.SizingMode = "margin"
	marginCfg.Trading.DefaultLeverage = 5
	dec = g.Check(baseSignal(), Context{Cfg: marginCfg, LastWSUpdate: now, Now: now})
	if !dec.Allow || dec.NotionalUSDT != 1000 {
		t.Fatalf("expected allow 1000U in margin mode, got %+v", dec)
	}

	// 3. Alert mode blocks
	alertCfg := cfg
	alertCfg.RunMode = config.ModeAlert
	if dec := g.Check(baseSignal(), Context{Cfg: alertCfg, Now: now}); dec.Allow {
		t.Fatalf("expected alert mode to block")
	}

	// 4. AutoOrder off blocks
	offCfg := cfg
	offCfg.AutoOrder = false
	if dec := g.Check(baseSignal(), Context{Cfg: offCfg, Now: now}); dec.Allow {
		t.Fatalf("expected auto_order=false to block")
	}

	// 5. PauseReason (20d history incomplete) blocks
	pausedSig := baseSignal()
	pausedSig.PauseReason = "20日高低点历史不完整"
	if dec := g.Check(pausedSig, Context{Cfg: cfg, Now: now}); dec.Allow {
		t.Fatalf("expected pause reason to block")
	}

	// 6. WS delay > threshold blocks
	if dec := g.Check(baseSignal(), Context{Cfg: cfg, LastWSUpdate: now.Add(-10 * time.Second), Now: now}); dec.Allow {
		t.Fatalf("expected stale WS to block")
	}

	// 7. Duplicate symbol / max positions / daily loss circuit breaker
	if dec := g.Check(baseSignal(), Context{Cfg: cfg, HasOpenSymbol: true, Now: now}); dec.Allow {
		t.Fatalf("expected open symbol to block")
	}
	if dec := g.Check(baseSignal(), Context{Cfg: cfg, OpenPositions: 5, Now: now}); dec.Allow {
		t.Fatalf("expected max open positions to block")
	}
	if dec := g.Check(baseSignal(), Context{Cfg: cfg, OpenPositions: 3, OpenLimits: 2, Now: now}); dec.Allow {
		t.Fatalf("expected combined open positions + open limits to block")
	}
	if dec := g.Check(baseSignal(), Context{Cfg: cfg, DailyRealizedPL: -500, Now: now}); dec.Allow || !dec.DailyLossBreached {
		t.Fatalf("expected daily max loss breach flag, got %+v", dec)
	}

	// MaxSingleOrderUSDT hard cap blocks oversized orders
	capCfg := cfg
	capCfg.Risk.MaxSingleOrderUSDT = 150
	if dec := g.Check(baseSignal(), Context{Cfg: capCfg, LastWSUpdate: now, Now: now}); dec.Allow {
		t.Fatalf("expected max_single_order_usdt=150 to block 200U order")
	}

	// 8. Cooldown blocks right after RecordOrder and allows after expiry
	g.RecordOrder("AGTUSDT", now)
	if dec := g.Check(baseSignal(), Context{Cfg: cfg, LastWSUpdate: now, Now: now.Add(60 * time.Second)}); dec.Allow {
		t.Fatalf("expected cooldown to block")
	}
	if dec := g.Check(baseSignal(), Context{Cfg: cfg, LastWSUpdate: now.Add(301 * time.Second), Now: now.Add(301 * time.Second)}); !dec.Allow {
		t.Fatalf("expected allow after cooldown, got %+v", dec)
	}

	// 9. Same-direction position cap blocks correlated overexposure
	if dec := g.Check(baseSignal(), Context{Cfg: cfg, SameDirectionPositions: 3, LastWSUpdate: now.Add(301 * time.Second), Now: now.Add(301 * time.Second)}); dec.Allow {
		t.Fatalf("expected MaxSameDirectionPositions=3 to block")
	}

	// 10. Consecutive losses trigger global cooldown
	t2 := now.Add(400 * time.Second)
	g.RecordTradeResult(-5.0, t2, cfg)
	g.RecordTradeResult(-5.0, t2, cfg)
	triggered, _ := g.RecordTradeResult(-5.0, t2, cfg)
	if !triggered {
		t.Fatalf("expected 3 consecutive losses to trigger cooldown")
	}
	if dec := g.Check(baseSignal(), Context{Cfg: cfg, LastWSUpdate: t2.Add(time.Minute), Now: t2.Add(time.Minute)}); dec.Allow {
		t.Fatalf("expected global loss cooldown to block")
	}
}
