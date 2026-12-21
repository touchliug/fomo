package strategy

import (
	"fmt"
	"sync"
	"time"

	"fomo/internal/config"
	"fomo/internal/indicator"
	"fomo/internal/market"
)

// AuxiliaryEngine generates informational alerts: "3分钟步步低" and "接近30分钟压力位".
type AuxiliaryEngine struct {
	mu           sync.Mutex
	lastAlertMap map[string]time.Time
}

func NewAuxiliaryEngine() *AuxiliaryEngine {
	return &AuxiliaryEngine{
		lastAlertMap: make(map[string]time.Time),
	}
}

func (a *AuxiliaryEngine) Evaluate(snap market.Snapshot, cfg config.Config, klineClosed bool) []Signal {
	aux := cfg.Trading.Auxiliary
	now := snap.EventTime
	if now.IsZero() {
		now = time.Now().UTC()
	}

	var out []Signal

	// 1. 3分钟步步低 (checked when 1m candle closes on configured symbols)
	if aux.StepDown3mEnabled && klineClosed && containsSymbol(aux.StepDownSymbols, snap.Symbol) && len(snap.Closed1m) >= 3 {
		n := len(snap.Closed1m)
		c1 := snap.Closed1m[n-3]
		c2 := snap.Closed1m[n-2]
		c3 := snap.Closed1m[n-1]
		if c2.High < c1.High && c3.High < c2.High &&
			c2.Low < c1.Low && c3.Low < c2.Low &&
			c1.Close < c1.Open && c2.Close < c2.Open && c3.Close < c3.Open {
			if a.allow(snap.Symbol, SignalStepDown3m, now, 3*time.Minute) {
				dropPct := 0.0
				if c1.Open > 0 {
					dropPct = (c1.Open - c3.Close) / c1.Open * 100.0
				}
				out = append(out, Signal{
					Timestamp:    now,
					Symbol:       snap.Symbol,
					Type:         SignalStepDown3m,
					Title:        "[3分钟步步低]",
					Side:         "WATCH",
					Price:        snap.Price,
					AmplitudePct: dropPct,
					Change24hPct: snap.Ticker24h.PriceChangePc,
					Reasons: []string{
						fmt.Sprintf("连续3根1m高点与低点同步下移，累计跌幅 %.2f%%", dropPct),
						fmt.Sprintf("区间: %s -> %s", fmtPx(c1.Open), fmtPx(c3.Close)),
					},
				})
			}
		}
	}

	// 2. 【重点关注】接近 30 分钟压力位 (on Daily Watchlist symbols)
	if aux.Near30mResistanceEnabled && snap.Price > 0 && len(snap.Closed30m) >= 15 &&
		containsSymbol(cfg.Trading.DailyWatchlist.Symbols, snap.Symbol) {
		_, resistances := indicator.ClusterSupportResistance(
			snap.Closed30m, cfg.Trading.Pin.ResistancePivotSpan, cfg.Trading.Pin.ResistanceClusterPct,
		)
		if res, ok := indicator.NearestAbove(snap.Price, resistances); ok && res.Confirmations >= 2 {
			distPct := (res.Price - snap.Price) / res.Price * 100.0
			if distPct > 0 && distPct <= aux.Near30mResistancePct {
				if a.allow(snap.Symbol, SignalNear30mResist, now, 15*time.Minute) {
					r := res
					out = append(out, Signal{
						Timestamp:     now,
						Symbol:        snap.Symbol,
						Type:          SignalNear30mResist,
						Title:         "【重点关注】接近 30 分钟压力位",
						Side:          "WATCH",
						Price:         snap.Price,
						Change24hPct:  snap.Ticker24h.PriceChangePc,
						Resistance30m: &r,
						Reasons: []string{
							fmt.Sprintf("30m 历史压力位: %s (%d次确认)，距压力位仅 %.2f%%", fmtPx(res.Price), res.Confirmations, distPct),
						},
					})
				}
			}
		}
	}

	return out
}

func (a *AuxiliaryEngine) allow(symbol string, stype SignalType, now time.Time, cd time.Duration) bool {
	key := symbol + ":" + string(stype)
	a.mu.Lock()
	defer a.mu.Unlock()
	if prev, ok := a.lastAlertMap[key]; ok && now.Sub(prev) < cd {
		return false
	}
	a.lastAlertMap[key] = now
	return true
}

func containsSymbol(list []string, sym string) bool {
	for _, s := range list {
		if s == sym {
			return true
		}
	}
	return false
}
