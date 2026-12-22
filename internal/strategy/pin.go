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
	srCache      *indicator.SRCache
}

func NewPinEngine() *PinEngine {
	return &PinEngine{
		lastAlertMap: make(map[string]time.Time),
		srCache:      indicator.NewSRCache(),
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

	minAmp1K := pinCfg.MinAmp1KPct
	minAmp2K := pinCfg.MinAmp2KPct
	min2KDelta := 0.5
	if pinCfg.HighPriceThreshold > 0 && snap.Price > pinCfg.HighPriceThreshold && pinCfg.HighPriceMinAmpPct > 0 {
		minAmp1K = pinCfg.HighPriceMinAmpPct
		minAmp2K = pinCfg.HighPriceMinAmpPct
		min2KDelta = 0.15
	}

	var out []Signal

	// 1. Upward spike -> SHORT candidate
	if pinCfg.AllowShort {
		amp1k := indicator.Pin1KUpAmp(cur)
		if amp1k >= minAmp1K {
			sig := e.buildPinSignal(snap, cfg, SignalPin1KUp, "[Pin 1K 上涨振幅警报]", "SELL", amp1k, false)
			if e.allowAlert(snap.Symbol, SignalPin1KUp, sig.OrderEligible, now, pinCfg.AlertDebounceSeconds) {
				out = append(out, sig)
			}
		}
		if len(snap.Closed1m) > 0 {
			prev := snap.Closed1m[len(snap.Closed1m)-1]
			amp2k := indicator.Pin2KUpAmp(prev, cur)
			if amp2k >= minAmp2K && amp2k > amp1k+min2KDelta {
				sig := e.buildPinSignal(snap, cfg, SignalPin2KUp, "[Pin 2K 上涨振幅警报]", "SELL", amp2k, true)
				if e.allowAlert(snap.Symbol, SignalPin2KUp, sig.OrderEligible, now, pinCfg.AlertDebounceSeconds) {
					out = append(out, sig)
				}
			}
		}
	}

	// 2. Downward spike -> LONG candidate
	if pinCfg.AllowLong {
		amp1k := indicator.Pin1KDownAmp(cur)
		if amp1k >= minAmp1K {
			sig := e.buildPinSignal(snap, cfg, SignalPin1KDown, "[Pin 1K 下跌振幅警报]", "BUY", amp1k, false)
			if e.allowAlert(snap.Symbol, SignalPin1KDown, sig.OrderEligible, now, pinCfg.AlertDebounceSeconds) {
				out = append(out, sig)
			}
		}
		if len(snap.Closed1m) > 0 {
			prev := snap.Closed1m[len(snap.Closed1m)-1]
			amp2k := indicator.Pin2KDownAmp(prev, cur)
			if amp2k >= minAmp2K && amp2k > amp1k+min2KDelta {
				sig := e.buildPinSignal(snap, cfg, SignalPin2KDown, "[Pin 2K 下跌振幅警报]", "BUY", amp2k, true)
				if e.allowAlert(snap.Symbol, SignalPin2KDown, sig.OrderEligible, now, pinCfg.AlertDebounceSeconds) {
					out = append(out, sig)
				}
			}
		}
	}

	// 3. Optional 10m BOLL piercing auto-entry signal (phase2_design.md §1.3)
	if pinCfg.Boll10mPierceEnabled && len(snap.Closed10m) >= 20 {
		out = append(out, e.evalBoll10mPierce(snap, cfg, now)...)
	}

	return out
}

func (e *PinEngine) evalBoll10mPierce(snap market.Snapshot, cfg config.Config, now time.Time) []Signal {
	pinCfg := cfg.Trading.Pin
	cur := snap.Current1m
	price := snap.Price
	if cur.Open <= 0 || price <= 0 {
		return nil
	}
	_, upper, lower, ok := indicator.Bollinger(snap.Closed10m, 20, 2.0)
	if !ok {
		return nil
	}
	width := upper - lower
	if width <= 0 {
		return nil
	}
	widthRatio := pinCfg.Boll10mPierceWidthRatio
	if widthRatio <= 0 {
		widthRatio = 0.50
	}
	minGain := pinCfg.Boll10mPierceMinGainPct
	if pinCfg.HighPriceThreshold > 0 && price > pinCfg.HighPriceThreshold && pinCfg.Boll10mPierceHighPriceGainPct > 0 {
		minGain = pinCfg.Boll10mPierceHighPriceGainPct
	}
	if minGain <= 0 {
		minGain = 4.0
	}

	var out []Signal
	// Upward pierce above 10m BOLL upper band -> SHORT candidate
	if pinCfg.AllowShort && cur.High > upper {
		pierceRatio := (cur.High - upper) / width
		gainPct := indicator.Pin1KUpAmp(cur)
		tip := indicator.PinTipPositionUp(cur, price)
		if pierceRatio >= widthRatio && gainPct >= minGain && tip >= 0.55 {
			sig := e.buildPinSignal(snap, cfg, SignalBoll10mPierceUp, "[10m BOLL 刺穿做空]", "SELL", gainPct, false)
			sig.Reasons = append([]string{
				fmt.Sprintf("1m 刺穿前10m BOLL上轨 %s 达宽度的 %.1f%% (门槛 %.0f%%)", fmtPx(upper), pierceRatio*100, widthRatio*100),
			}, sig.Reasons...)
			if e.allowAlert(snap.Symbol, SignalBoll10mPierceUp, sig.OrderEligible, now, pinCfg.AlertDebounceSeconds) {
				out = append(out, sig)
			}
		}
	}
	// Downward pierce below 10m BOLL lower band -> LONG candidate
	if pinCfg.AllowLong && cur.Low > 0 && cur.Low < lower {
		pierceRatio := (lower - cur.Low) / width
		gainPct := indicator.Pin1KDownAmp(cur)
		tip := indicator.PinTipPositionDown(cur, price)
		if pierceRatio >= widthRatio && gainPct >= minGain && tip >= 0.55 {
			sig := e.buildPinSignal(snap, cfg, SignalBoll10mPierceDown, "[10m BOLL 刺穿做多]", "BUY", gainPct, false)
			sig.Reasons = append([]string{
				fmt.Sprintf("1m 刺穿前10m BOLL下轨 %s 达宽度的 %.1f%% (门槛 %.0f%%)", fmtPx(lower), pierceRatio*100, widthRatio*100),
			}, sig.Reasons...)
			if e.allowAlert(snap.Symbol, SignalBoll10mPierceDown, sig.OrderEligible, now, pinCfg.AlertDebounceSeconds) {
				out = append(out, sig)
			}
		}
	}
	return out
}

func (e *PinEngine) allowAlert(symbol string, stype SignalType, eligible bool, now time.Time, debounceSec int) bool {
	if debounceSec <= 0 {
		debounceSec = 30
	}
	// Separate debounce buckets for paused alerts vs order-eligible pullback confirmations so an early
	// vertical-spike alert doesn't suppress the confirmed pullback entry 5-15s later.
	bucket := "alert"
	if eligible {
		bucket = "order"
	}
	key := symbol + ":" + string(stype) + ":" + bucket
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

	// For Pin 2K signals, compute composite 2K bar for PinTipPos, VolCenterPct, and Open/High/Low display.
	refBar := cur
	if is2K && len(snap.Closed1m) > 0 {
		prev := snap.Closed1m[len(snap.Closed1m)-1]
		refBar = market.Candle{
			OpenTime:    prev.OpenTime,
			CloseTime:   cur.CloseTime,
			Open:        prev.Open,
			High:        math.Max(prev.High, cur.High),
			Low:         math.Min(prev.Low, cur.Low),
			Close:       cur.Close,
			Volume:      prev.Volume + cur.Volume,
			QuoteVolume: prev.QuoteVolume + cur.QuoteVolume,
		}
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
		Cur1mBodyPct:   indicator.Cur1mExcursionPct(cur, isShort),
		Is2KComposite:  is2K,
		VolCenterPct:   indicator.VolumeCenterPct(refBar),
		PrevMin24hHigh: snap.PrevMin24hHigh,
		PrevMin24hLow:  snap.PrevMin24hLow,
		High20d:        snap.High20d,
		Low20d:         snap.Low20d,
		Has20dHistory:  snap.History20dReady,
		BarOpen:        refBar.Open,
		BarHigh:        refBar.High,
		BarLow:         refBar.Low,
	}
	if sig.Timestamp.IsZero() {
		sig.Timestamp = time.Now().UTC()
	}

	if isShort {
		sig.PinTipPos = indicator.PinTipPositionUp(refBar, price)
	} else {
		sig.PinTipPos = indicator.PinTipPositionDown(refBar, price)
	}

	// Tiered sizing: 8-25% -> Tier1 (200U), 25%+ -> Tier2 (400U)
	if amp >= pinCfg.Tier2AmpPct {
		sig.SuggestedOrderUSDT = pinCfg.Tier2OrderUSDT
	} else {
		sig.SuggestedOrderUSDT = pinCfg.Tier1OrderUSDT
	}

	// Data integrity, funding rate squeeze protection, high-price alert-only, and pin-tip pullback confirmation gates.
	orderMinAmp := pinCfg.MinAmp1KPct
	if is2K {
		orderMinAmp = pinCfg.MinAmp2KPct
	}
	if cfg.Risk.Require20dHistory && !snap.History20dReady {
		sig.PauseReason = "20日高低点历史不完整，等待完整历史数据"
	} else if pinCfg.MaxAdverseFundingRatePct > 0 && snap.HasFundingRate &&
		((isShort && snap.FundingRate*100.0 <= -pinCfg.MaxAdverseFundingRatePct) ||
			(!isShort && snap.FundingRate*100.0 >= pinCfg.MaxAdverseFundingRatePct)) {
		sig.PauseReason = fmt.Sprintf("资金费率极端 (%.3f%%)，规避单边逼空/挤多风险", snap.FundingRate*100.0)
	} else if pinCfg.HighPriceAlertOnly && pinCfg.HighPriceThreshold > 0 && price > pinCfg.HighPriceThreshold && amp < orderMinAmp {
		sig.PauseReason = fmt.Sprintf("高价币(>%.0fU) %.2f%% 仅观察警报，未达 %.0f%% 下单门槛", pinCfg.HighPriceThreshold, amp, orderMinAmp)
	} else if pinCfg.MaxPinTipPosForOrder > 0 && pinCfg.MaxPinTipPosForOrder < 1.0 && sig.PinTipPos > pinCfg.MaxPinTipPosForOrder {
		sig.PauseReason = fmt.Sprintf("针尖位置 %.3f > %.2f（仍在加速冲刺段，等待回落确认）", sig.PinTipPos, pinCfg.MaxPinTipPosForOrder)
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
			} else if isShort && m7 < m14 {
				sig.Reasons = append(sig.Reasons, fmt.Sprintf(
					"来源: 上一根已收线3m · M7<M14 (%s / %s)\n反弹候选，不仅凭均线+1",
					fmtPx(m7), fmtPx(m14),
				))
			} else if !isShort && m7 < m14 {
				sig.NegStars--
				sig.Reasons = append(sig.Reasons, fmt.Sprintf(
					"来源: 上一根已收线3m · M7<M14 (%s / %s)\n顺势下跌，开多风险-1",
					fmtPx(m7), fmtPx(m14),
				))
			} else if !isShort && m7 > m14 {
				sig.Reasons = append(sig.Reasons, fmt.Sprintf(
					"来源: 上一根已收线3m · M7>M14 (%s / %s)\n回调候选，不仅凭均线+1",
					fmtPx(m7), fmtPx(m14),
				))
			}
		}
	}

	// Factor 3: Closed 30m historical support / resistance clusters
	if len(snap.Closed30m) >= 10 {
		supports, resistances := e.srCache.GetOrCompute(
			snap.Symbol, snap.Closed30mVersion, snap.Closed30m, pinCfg.ResistancePivotSpan, pinCfg.ResistanceClusterPct,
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
			// False breakout rejection: high (including prev bar on 2K) pierced 30m resistance, but price fell back below it (+1 star for SHORT)
			spikeHigh := cur.High
			if is2K && len(snap.Closed1m) > 0 && snap.Closed1m[len(snap.Closed1m)-1].High > spikeHigh {
				spikeHigh = snap.Closed1m[len(snap.Closed1m)-1].High
			}
			if sig.Resistance30m != nil && spikeHigh > sig.Resistance30m.Price && price < sig.Resistance30m.Price {
				sig.PosStars++
				sig.Reasons = append(sig.Reasons, fmt.Sprintf(
					"来源: 已收线30m历史压力 %s (%d次确认)\n冲过压力后回到其下 · 开空支持+1",
					fmtPx(sig.Resistance30m.Price), sig.Resistance30m.Confirmations,
				))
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
			// False breakdown bounce: low (including prev bar on 2K) pierced 30m support, but price recovered above it (+1 star for LONG)
			spikeLow := cur.Low
			if is2K && len(snap.Closed1m) > 0 && snap.Closed1m[len(snap.Closed1m)-1].Low > 0 && (spikeLow == 0 || snap.Closed1m[len(snap.Closed1m)-1].Low < spikeLow) {
				spikeLow = snap.Closed1m[len(snap.Closed1m)-1].Low
			}
			if sig.Support30m != nil && spikeLow > 0 && spikeLow < sig.Support30m.Price && price > sig.Support30m.Price {
				sig.PosStars++
				sig.Reasons = append(sig.Reasons, fmt.Sprintf(
					"来源: 已收线30m历史支撑 %s (%d次确认)\n跌破支撑后回到其上 · 开多支持+1",
					fmtPx(sig.Support30m.Price), sig.Support30m.Confirmations,
				))
			}
		}
	}

	// Factor 4: Consecutive momentum exhaustion ("2涨后上涨" / "3涨后上涨" -> +1 star, or reverse warning)
	if len(snap.Closed1m) >= 2 {
		upStreak := countStreak(snap.Closed1m, true)
		downStreak := countStreak(snap.Closed1m, false)
		if isShort && cur.Close > cur.Open {
			if upStreak >= 2 {
				sig.PosStars++
				sig.Reasons = append(sig.Reasons, fmt.Sprintf("%d涨后上涨，开空+1星", upStreak))
			} else if downStreak >= 2 {
				resNote := "暂无"
				if sig.Resistance30m != nil {
					resNote = fmt.Sprintf("%s (%d次确认)", fmtPx(sig.Resistance30m.Price), sig.Resistance30m.Confirmations)
				}
				sig.Reasons = append(sig.Reasons, fmt.Sprintf("%d跌后上涨，注意压力位 %s", downStreak, resNote))
			}
		} else if !isShort && cur.Close < cur.Open {
			if downStreak >= 2 {
				sig.PosStars++
				sig.Reasons = append(sig.Reasons, fmt.Sprintf("%d跌后下跌，开多+1星", downStreak))
			} else if upStreak >= 2 {
				supNote := "暂无"
				if sig.Support30m != nil {
					supNote = fmt.Sprintf("%s (%d次确认)", fmtPx(sig.Support30m.Price), sig.Support30m.Confirmations)
				}
				sig.Reasons = append(sig.Reasons, fmt.Sprintf("%d涨后下跌，注意支撑位 %s", upStreak, supNote))
			}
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
	crossRefPct := pinCfg.CrossRefPctThreshold
	if pinCfg.HighPriceThreshold > 0 && price > pinCfg.HighPriceThreshold && pinCfg.HighPriceCrossRefPct > 0 {
		crossRefPct = pinCfg.HighPriceCrossRefPct
	}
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
		statusTxt := fmt.Sprintf("未达到%.0f%%参考幅度", crossRefPct)
		if distPct >= crossRefPct {
			statusTxt = fmt.Sprintf("达到%.0f%%参考幅度", crossRefPct)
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

func countStreak(bars []market.Candle, bullish bool) int {
	n := 0
	for i := len(bars) - 1; i >= 0; i-- {
		if bullish {
			if bars[i].Close > bars[i].Open {
				n++
			} else {
				break
			}
		} else {
			if bars[i].Close < bars[i].Open {
				n++
			} else {
				break
			}
		}
	}
	return n
}
