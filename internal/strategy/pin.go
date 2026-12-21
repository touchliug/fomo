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

// PinEngine evaluates Pin 1K / Pin 2K spikes and produces non-offsetting star diagnostics.
type PinEngine struct {
	mu           sync.Mutex
	lastAlertMap map[string]time.Time
}

func NewPinEngine() *PinEngine {
	return &PinEngine{
		lastAlertMap: make(map[string]time.Time),
	}
}

// Evaluate checks a symbol snapshot against Pin 1K and Pin 2K criteria.
func (e *PinEngine) Evaluate(snap market.Snapshot, cfg config.Config) []Signal {
	pinCfg := cfg.Trading.Pin
	if !pinCfg.Enabled || !snap.HasCurrent1m || snap.Price <= 0 {
		return nil
	}

	cur := snap.Current1m
	now := snap.EventTime
	if now.IsZero() {
		now = time.Now().UTC()
	}

	var out []Signal

	// 1. Upward spike -> SHORT candidate
	if pinCfg.AllowShort {
		amp1k := indicator.Pin1KUpAmp(cur)
		if amp1k >= pinCfg.MinAmp1KPct && e.allowAlert(snap.Symbol, SignalPin1KUp, now, pinCfg.AlertDebounceSeconds) {
			sig := e.buildPinSignal(snap, cfg, SignalPin1KUp, "[Pin 1K 上涨振幅警报]", "SELL", amp1k, false)
			out = append(out, sig)
		}
		if len(snap.Closed1m) > 0 {
			prev := snap.Closed1m[len(snap.Closed1m)-1]
			amp2k := indicator.Pin2KUpAmp(prev, cur)
			// Trigger 2K if it meets threshold and meaningfully extends beyond 1K (or 1K alone wasn't >= threshold)
			if amp2k >= pinCfg.MinAmp2KPct && amp2k > amp1k+0.5 && e.allowAlert(snap.Symbol, SignalPin2KUp, now, pinCfg.AlertDebounceSeconds) {
				sig := e.buildPinSignal(snap, cfg, SignalPin2KUp, "[Pin 2K 上涨振幅警报]", "SELL", amp2k, true)
				out = append(out, sig)
			}
		}
	}

	// 2. Downward spike -> LONG candidate
	if pinCfg.AllowLong {
		amp1k := indicator.Pin1KDownAmp(cur)
		if amp1k >= pinCfg.MinAmp1KPct && e.allowAlert(snap.Symbol, SignalPin1KDown, now, pinCfg.AlertDebounceSeconds) {
			sig := e.buildPinSignal(snap, cfg, SignalPin1KDown, "[Pin 1K 下跌振幅警报]", "BUY", amp1k, false)
			out = append(out, sig)
		}
		if len(snap.Closed1m) > 0 {
			prev := snap.Closed1m[len(snap.Closed1m)-1]
			amp2k := indicator.Pin2KDownAmp(prev, cur)
			if amp2k >= pinCfg.MinAmp2KPct && amp2k > amp1k+0.5 && e.allowAlert(snap.Symbol, SignalPin2KDown, now, pinCfg.AlertDebounceSeconds) {
				sig := e.buildPinSignal(snap, cfg, SignalPin2KDown, "[Pin 2K 下跌振幅警报]", "BUY", amp2k, true)
				out = append(out, sig)
			}
		}
	}

	return out
}

func (e *PinEngine) allowAlert(symbol string, stype SignalType, now time.Time, debounceSec int) bool {
	if debounceSec <= 0 {
		debounceSec = 30
	}
	key := symbol + ":" + string(stype)
	e.mu.Lock()
	defer e.mu.Unlock()
	if prev, ok := e.lastAlertMap[key]; ok && now.Sub(prev) < time.Duration(debounceSec)*time.Second {
		return false
	}
	e.lastAlertMap[key] = now
	return true
}

func (e *PinEngine) buildPinSignal(
	snap market.Snapshot,
	cfg config.Config,
	stype SignalType,
	title string,
	side string,
	amp float64,
	is2K bool,
) Signal {
	pinCfg := cfg.Trading.Pin
	cur := snap.Current1m
	price := snap.Price
	isShort := side == "SELL"

	todayChg := 0.0
	if snap.TodayOpen > 0 {
		todayChg = (price - snap.TodayOpen) / snap.TodayOpen * 100.0
	}

	sig := Signal{
		Timestamp:      snap.EventTime,
		Symbol:         snap.Symbol,
		Type:           stype,
		Title:          title,
		Side:           side,
		Price:          price,
		AmplitudePct:   amp,
		Change24hPct:   snap.Ticker24h.PriceChangePc,
		TodayChangePc:  todayChg,
		Cur1mBodyPct:   indicator.Cur1mBodyPct(cur),
		Is2KComposite:  is2K,
		VolCenterPct:   indicator.VolumeCenterPct(cur),
		PrevMin24hHigh: snap.PrevMin24hHigh,
		PrevMin24hLow:  snap.PrevMin24hLow,
		High20d:        snap.High20d,
		Low20d:         snap.Low20d,
		Has20dHistory:  snap.History20dReady,
		BarOpen:        cur.Open,
		BarHigh:        cur.High,
		BarLow:         cur.Low,
	}
	if sig.Timestamp.IsZero() {
		sig.Timestamp = time.Now().UTC()
	}

	if isShort {
		sig.PinTipPos = indicator.PinTipPositionUp(cur, price)
	} else {
		sig.PinTipPos = indicator.PinTipPositionDown(cur, price)
	}

	// Tiered sizing: 8-25% -> Tier1 (200U), 25%+ -> Tier2 (400U)
	if amp >= pinCfg.Tier2AmpPct {
		sig.SuggestedOrderUSDT = pinCfg.Tier2OrderUSDT
	} else {
		sig.SuggestedOrderUSDT = pinCfg.Tier1OrderUSDT
	}

	// Data integrity gate: 20d high/low required
	if cfg.Risk.Require20dHistory && !snap.History20dReady {
		sig.PauseReason = "20日高低点历史不完整，等待完整历史数据"
	}

	// --- Non-offsetting Star Scoring Engine (+X / -Y) ---

	// Factor 1: Body / BOLL width ratio (Q)
	if q, ok := indicator.BodyToBollWidthQ(cur, snap.Closed1m); ok && q >= pinCfg.BollBodyQThreshold {
		sig.NegStars--
		sig.Reasons = append(sig.Reasons, fmt.Sprintf("实体/BOLL宽度比-1星 (Q=%.3f)", q))
	}

	// Factor 2: Previous closed 3m MA7 vs MA14 trend filter
	if len(snap.Closed3m) >= 14 {
		m7, ok7 := indicator.SMA(snap.Closed3m, 7)
		m14, ok14 := indicator.SMA(snap.Closed3m, 14)
		if ok7 && ok14 {
			if isShort && m7 > m14 {
				sig.NegStars--
				sig.Reasons = append(sig.Reasons, fmt.Sprintf(
					"来源: 上一根已收线3m · M7>M14 (%s / %s)\n顺势上涨，开空风险-1",
					fmtPx(m7), fmtPx(m14),
				))
			} else if !isShort && m7 < m14 {
				sig.NegStars--
				sig.Reasons = append(sig.Reasons, fmt.Sprintf(
					"来源: 上一根已收线3m · M7<M14 (%s / %s)\n顺势下跌，开多风险-1",
					fmtPx(m7), fmtPx(m14),
				))
			}
		}
	}

	// Factor 3: Closed 30m historical support / resistance clusters
	if len(snap.Closed30m) >= 10 {
		supports, resistances := indicator.ClusterSupportResistance(
			snap.Closed30m, pinCfg.ResistancePivotSpan, pinCfg.ResistanceClusterPct,
		)
		if sup, ok := indicator.NearestBelow(price, supports); ok {
			s := sup
			sig.Support30m = &s
		}
		if res, ok := indicator.NearestAbove(price, resistances); ok {
			r := res
			sig.Resistance30m = &r
		}

		// Detect breakout through historical 30m resistance (for SHORT) or breakdown through support (for LONG)
		if isShort {
			if brokenRes, ok := indicator.NearestBelow(price, resistances); ok {
				// Considered newly broken if the spike originated below this resistance (or within 12% below current price)
				originPrice := cur.Open
				if is2K && len(snap.Closed1m) > 0 {
					originPrice = math.Min(originPrice, snap.Closed1m[len(snap.Closed1m)-1].Open)
				}
				if originPrice < brokenRes.Price || (price-brokenRes.Price)/brokenRes.Price <= 0.05 {
					sig.NegStars--
					msg := fmt.Sprintf(
						"来源: 已收线30m历史压力 %s (%d次确认)\n向上突破压力，现价仍在上方 · 开空风险-1",
						fmtPx(brokenRes.Price), brokenRes.Confirmations,
					)
					if brokenRes.Confirmations >= 2 {
						msg += "\n注意回踩可小单做多"
					}
					sig.Reasons = append(sig.Reasons, msg)
				}
			}
		} else {
			if brokenSup, ok := indicator.NearestAbove(price, supports); ok {
				originPrice := cur.Open
				if is2K && len(snap.Closed1m) > 0 {
					originPrice = math.Max(originPrice, snap.Closed1m[len(snap.Closed1m)-1].Open)
				}
				if originPrice > brokenSup.Price || (brokenSup.Price-price)/brokenSup.Price <= 0.05 {
					sig.NegStars--
					sig.Reasons = append(sig.Reasons, fmt.Sprintf(
						"来源: 已收线30m历史支撑 %s (%d次确认)\n向下跌破支撑，现价仍在下方 · 开多风险-1",
						fmtPx(brokenSup.Price), brokenSup.Confirmations,
					))
				}
			}
		}
	}

	// Factor 4: Consecutive momentum exhaustion ("2涨后上涨，开空+1星" / "2跌后下跌，开多+1星")
	if len(snap.Closed1m) >= 2 {
		c1 := snap.Closed1m[len(snap.Closed1m)-1]
		c2 := snap.Closed1m[len(snap.Closed1m)-2]
		if isShort && c2.Close > c2.Open && c1.Close > c1.Open && cur.Close > cur.Open {
			sig.PosStars++
			sig.Reasons = append(sig.Reasons, "2涨后上涨，开空+1星")
		} else if !isShort && c2.Close < c2.Open && c1.Close < c1.Open && cur.Close < cur.Open {
			sig.PosStars++
			sig.Reasons = append(sig.Reasons, "2跌后下跌，开多+1星")
		}
	}

	// Factor 5: Holding above previous 24h high (or below previous 24h low)
	if snap.HasPrevMin24h {
		if isShort && snap.PrevMin24hHigh > 0 && price > snap.PrevMin24hHigh {
			sig.NegStars--
			sig.Reasons = append(sig.Reasons, "保持在旧24h高点上方，反向-1星")
		} else if !isShort && snap.PrevMin24hLow > 0 && price < snap.PrevMin24hLow {
			sig.NegStars--
			sig.Reasons = append(sig.Reasons, "保持在旧24h低点下方，反向-1星")
		}
	}

	// Informational Reference (non-blocking): 10m M14 / BOLL Mid cross base price
	if basePx, ok := indicator.FindLatest10mCrossBase(snap.Closed10m, isShort); ok && basePx > 0 {
		var distPct float64
		var dirLabel string
		if isShort {
			distPct = (price - basePx) / basePx * 100.0
			dirLabel = "上涨"
		} else {
			distPct = (basePx - price) / basePx * 100.0
			dirLabel = "下跌"
		}
		statusTxt := fmt.Sprintf("未达到%.0f%%参考幅度", pinCfg.CrossRefPctThreshold)
		if distPct >= pinCfg.CrossRefPctThreshold {
			statusTxt = fmt.Sprintf("达到%.0f%%参考幅度", pinCfg.CrossRefPctThreshold)
		}
		crossName := "金叉"
		if !isShort {
			crossName = "死叉"
		}
		sig.Hints = append(sig.Hints, fmt.Sprintf(
			"交叉参考: 10m M14/中轨%s基准价=%s，距基准%s %.4f%%，%s；仅提示，不影响下单",
			crossName, fmtPx(basePx), dirLabel, distPct, statusTxt,
		))
	}

	// Eligibility check against non-offsetting thresholds
	if sig.PauseReason == "" && sig.NegStars >= pinCfg.MaxNegativeStars && sig.PosStars >= pinCfg.MinPositiveStars {
		sig.OrderEligible = true
	}

	return sig
}
