package strategy

import (
	"fmt"
	"math"
	"sync"
	"time"

	"fomo/internal/config"
	"fomo/internal/indicator"
	"fomo/internal/market"
)

type stepTrendState struct {
	dir        int // +1 step-up, -1 step-down, 0 none
	crossTime  time.Time
	crossIdx   int
	confirmed  bool
	last3mOpen time.Time
}

// AuxiliaryEngine generates informational alerts:
// - 3分钟步步高 / 3分钟步步低 (已确认 & 形态结束, based on 3m M3/M7/M14)
// - 【重点关注】接近 30 分钟压力位 / 支撑位
type AuxiliaryEngine struct {
	mu           sync.Mutex
	lastAlertMap map[string]time.Time
	stepStates   map[string]*stepTrendState
	srCache      *indicator.SRCache
}

func NewAuxiliaryEngine() *AuxiliaryEngine {
	return &AuxiliaryEngine{
		lastAlertMap: make(map[string]time.Time),
		stepStates:   make(map[string]*stepTrendState),
		srCache:      indicator.NewSRCache(),
	}
}

func (a *AuxiliaryEngine) Evaluate(snap market.Snapshot, cfg config.Config, klineClosed bool) []Signal {
	aux := cfg.Trading.Auxiliary
	now := snap.EventTime
	if now.IsZero() {
		now = time.Now().UTC()
	}

	var out []Signal

	// 1. 3分钟步步高 / 3分钟步步低 (evaluated on 3m close for configured symbols)
	if aux.StepDown3mEnabled && klineClosed && containsSymbol(aux.StepDownSymbols, snap.Symbol) && len(snap.Closed3m) >= 18 {
		if sig, ok := a.evalStep3m(snap, now); ok {
			out = append(out, sig)
		}
	}

	// 2. 【重点关注】接近 30 分钟压力位 / 支撑位 (on Daily Watchlist symbols)
	if aux.Near30mResistanceEnabled && snap.Price > 0 && len(snap.Closed30m) >= 15 &&
		containsSymbol(cfg.Trading.DailyWatchlist.Symbols, snap.Symbol) {
		supports, resistances := a.srCache.GetOrCompute(
			snap.Symbol, snap.Closed30mVersion, snap.Closed30m, cfg.Trading.Pin.ResistancePivotSpan, cfg.Trading.Pin.ResistanceClusterPct,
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
		if sup, ok := indicator.NearestBelow(snap.Price, supports); ok && sup.Confirmations >= 2 {
			distPct := (snap.Price - sup.Price) / sup.Price * 100.0
			if distPct > 0 && distPct <= aux.Near30mResistancePct {
				if a.allow(snap.Symbol, SignalNear30mSupport, now, 15*time.Minute) {
					s := sup
					out = append(out, Signal{
						Timestamp:    now,
						Symbol:       snap.Symbol,
						Type:         SignalNear30mSupport,
						Title:        "【重点关注】接近 30 分钟支撑位",
						Side:         "WATCH",
						Price:        snap.Price,
						Change24hPct: snap.Ticker24h.PriceChangePc,
						Support30m:   &s,
						Reasons: []string{
							fmt.Sprintf("30m 历史支撑位: %s (%d次确认)，距支撑位仅 %.2f%%", fmtPx(sup.Price), sup.Confirmations, distPct),
						},
					})
				}
			}
		}
	}

	return out
}

func (a *AuxiliaryEngine) evalStep3m(snap market.Snapshot, now time.Time) (Signal, bool) {
	bars := snap.Closed3m
	n := len(bars)
	last := bars[n-1]

	a.mu.Lock()
	st := a.stepStates[snap.Symbol]
	if st == nil {
		st = &stepTrendState{}
		a.stepStates[snap.Symbol] = st
	}
	if st.last3mOpen.Equal(last.OpenTime) {
		a.mu.Unlock()
		return Signal{}, false
	}
	st.last3mOpen = last.OpenTime
	a.mu.Unlock()

	m3, ok3 := indicator.SMA(bars, 3)
	m7, ok7 := indicator.SMA(bars, 7)
	m14, ok14 := indicator.SMA(bars, 14)
	if !(ok3 && ok7 && ok14) {
		return Signal{}, false
	}

	// Find most recent M7/M14 cross in closed 3m history
	crossDir := 0
	crossIdx := -1
	for i := n - 1; i >= 15; i-- {
		c7, a1 := indicator.SMAAt(bars, i, 7)
		c14, a2 := indicator.SMAAt(bars, i, 14)
		p7, a3 := indicator.SMAAt(bars, i-1, 7)
		p14, a4 := indicator.SMAAt(bars, i-1, 14)
		if !(a1 && a2 && a3 && a4) {
			continue
		}
		if p7 <= p14 && c7 > c14 {
			crossDir = 1
			crossIdx = i
			break
		}
		if p7 >= p14 && c7 < c14 {
			crossDir = -1
			crossIdx = i
			break
		}
	}
	if crossDir == 0 || crossIdx < 0 {
		return Signal{}, false
	}

	// Compute M7 adherence rate since cross & trend efficiency over last 6 bars (3 x 6m steps)
	totalSince := n - crossIdx
	adhereCount := 0
	for i := crossIdx; i < n; i++ {
		v7, ok := indicator.SMAAt(bars, i, 7)
		if !ok {
			continue
		}
		if (crossDir == 1 && bars[i].Close >= v7*0.9985) || (crossDir == -1 && bars[i].Close <= v7*1.0015) {
			adhereCount++
		}
	}
	adherePct := 0.0
	if totalSince > 0 {
		adherePct = float64(adhereCount) / float64(totalSince) * 100.0
	}

	// Check end condition when already confirmed: >=20% of closed 3m body lies on reverse side of M14
	a.mu.Lock()
	wasConfirmed := st.confirmed && st.dir == crossDir && st.crossTime.Equal(bars[crossIdx].OpenTime)
	a.mu.Unlock()

	if wasConfirmed {
		body := math.Abs(last.Close - last.Open)
		if body > 0 {
			lo := math.Min(last.Open, last.Close)
			hi := math.Max(last.Open, last.Close)
			var reverseFrac float64
			if crossDir == 1 && lo < m14 {
				reverseFrac = (math.Min(hi, m14) - lo) / body
			} else if crossDir == -1 && hi > m14 {
				reverseFrac = (hi - math.Max(lo, m14)) / body
			}
			if reverseFrac >= 0.20 {
				a.mu.Lock()
				st.confirmed = false
				a.mu.Unlock()
				stype := SignalStepUp3m
				title := "[3分钟步步高 · 形态结束]"
				if crossDir == -1 {
					stype = SignalStepDown3m
					title = "[3分钟步步低 · 形态结束]"
				}
				chgPct := 0.0
				if last.Open > 0 {
					chgPct = (last.Close - last.Open) / last.Open * 100.0
				}
				return Signal{
					Timestamp:    now,
					Symbol:       snap.Symbol,
					Type:         stype,
					Title:        title,
					Side:         "WATCH",
					Price:        snap.Price,
					AmplitudePct: chgPct,
					Change24hPct: snap.Ticker24h.PriceChangePc,
					Reasons: []string{
						fmt.Sprintf("M3 %s / M7 %s / M14 %s", fmtPx(m3), fmtPx(m7), fmtPx(m14)),
						"已收盘3分钟K线实体至少20%位于M14反向一侧，行情结束 · 仅监控提醒",
						fmt.Sprintf("交叉后3m M7贴合率 %.2f%% (%d/%d根) · 交叉: %s", adherePct, adhereCount, totalSince, bars[crossIdx].OpenTime.In(beijingLoc).Format("01-02 15:04:00")),
					},
				}, true
			}
		}
		return Signal{}, false
	}

	// Confirm condition: >= 6 bars (18m = 3 x 6m steps), monotonic step closes, net move >= 0.30%, efficiency >= 10%, M7 adherence >= 80%
	if totalSince >= 6 && n >= 6 && adherePct >= 80.0 {
		win := bars[n-6:]
		if win[0].Open <= 0 {
			return Signal{}, false
		}
		step1 := win[1].Close
		step2 := win[3].Close
		step3 := win[5].Close
		netMove := (step3 - win[0].Open) / win[0].Open * 100.0
		pathLen := 0.0
		for _, c := range win {
			pathLen += math.Abs(c.Close - c.Open)
		}
		eff := 0.0
		if pathLen > 0 {
			eff = math.Abs(step3-win[0].Open) / pathLen * 100.0
		}

		isUp := crossDir == 1 && m3 > m7 && m7 > m14 && step2 > step1 && step3 > step2 && netMove >= 0.30 && eff >= 10.0
		isDown := crossDir == -1 && m3 < m7 && m7 < m14 && step2 < step1 && step3 < step2 && netMove <= -0.30 && eff >= 10.0
		if isUp || isDown {
			stype := SignalStepUp3m
			title := "[3分钟步步高 · 已确认]"
			if isDown {
				stype = SignalStepDown3m
				title = "[3分钟步步低 · 已确认]"
			}
			if a.allow(snap.Symbol, stype, now, 12*time.Minute) {
				a.mu.Lock()
				st.dir = crossDir
				st.crossTime = bars[crossIdx].OpenTime
				st.crossIdx = crossIdx
				st.confirmed = true
				a.mu.Unlock()
				return Signal{
					Timestamp:    now,
					Symbol:       snap.Symbol,
					Type:         stype,
					Title:        title,
					Side:         "WATCH",
					Price:        snap.Price,
					AmplitudePct: math.Abs(netMove),
					Change24hPct: snap.Ticker24h.PriceChangePc,
					Reasons: []string{
						fmt.Sprintf("18分钟 · 3个6分钟台阶 | 净变动 %+.2f%% | 趋势效率 %.0f%%", netMove, eff),
						fmt.Sprintf("M3 %s / M7 %s / M14 %s | 3m M7贴合率 %.2f%% (%d/%d根)", fmtPx(m3), fmtPx(m7), fmtPx(m14), adherePct, adhereCount, totalSince),
					},
				}, true
			}
		}
	}

	return Signal{}, false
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
