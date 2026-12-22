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

// DailyVolumeDropEngine detects 5m high-volume breakdown drops on Daily Watchlist symbols -> market SHORT.
type DailyVolumeDropEngine struct {
	mu         sync.Mutex
	last5mOpen map[string]time.Time
	srCache    *indicator.SRCache
}

func NewDailyVolumeDropEngine() *DailyVolumeDropEngine {
	return &DailyVolumeDropEngine{
		last5mOpen: make(map[string]time.Time),
		srCache:    indicator.NewSRCache(),
	}
}

func (d *DailyVolumeDropEngine) Evaluate(snap market.Snapshot, cfg config.Config, kline1mClosed bool) []Signal {
	dw := cfg.Trading.DailyWatchlist
	if !dw.VolumeDropShortEnabled || !kline1mClosed || snap.Price <= 0 {
		return nil
	}
	if !containsSymbol(dw.Symbols, snap.Symbol) {
		return nil
	}
	if len(snap.Closed5m) < 21 {
		return nil
	}

	// Evaluate each closed 5m candle exactly once by OpenTime (avoids stale re-eval and 5m clock-jitter drops).
	cur5m := snap.Closed5m[len(snap.Closed5m)-1]
	now := snap.EventTime
	if now.IsZero() {
		now = time.Now().UTC()
	}

	d.mu.Lock()
	if prev, ok := d.last5mOpen[snap.Symbol]; ok && prev.Equal(cur5m.OpenTime) {
		d.mu.Unlock()
		return nil
	}
	d.last5mOpen[snap.Symbol] = cur5m.OpenTime
	d.mu.Unlock()

	// Freshness guard: do NOT trigger on an older historical 5m bar right after startup/reconnect warmup.
	barClose := cur5m.CloseTime
	if barClose.IsZero() && !cur5m.OpenTime.IsZero() {
		barClose = cur5m.OpenTime.Add(5 * time.Minute)
	}
	if !barClose.IsZero() && now.Sub(barClose) > 90*time.Second {
		return nil
	}

	if cur5m.Open <= 0 || cur5m.Close >= cur5m.Open {
		return nil
	}
	bodyDropPct := (cur5m.Open - cur5m.Close) / cur5m.Open * 100.0
	if bodyDropPct < dw.VolumeDropMinBodyPct {
		return nil
	}
	// Hammer / sell-climax filter: avoid chasing shorts into candles with long lower bounce wicks.
	if dw.VolumeDropMaxLowerWickRatio > 0 && cur5m.Low > 0 {
		body := cur5m.Open - cur5m.Close
		lowerWick := cur5m.Close - cur5m.Low
		if body > 0 && lowerWick > 0 && lowerWick/body > dw.VolumeDropMaxLowerWickRatio {
			return nil
		}
	}

	// Volume multiplier vs previous 20 closed 5m bars.
	prev20 := snap.Closed5m[len(snap.Closed5m)-21 : len(snap.Closed5m)-1]
	avgVol := 0.0
	for _, b := range prev20 {
		avgVol += b.Volume
	}
	avgVol /= float64(len(prev20))
	if avgVol <= 0 {
		return nil
	}
	volMult := cur5m.Volume / avgVol
	if volMult < dw.VolumeDropVolMult {
		return nil
	}

	// Structural breakdown: broke lowest low of previous 10 closed 5m bars OR broke confirmed 30m support.
	prev10 := snap.Closed5m[len(snap.Closed5m)-11 : len(snap.Closed5m)-1]
	prev10Low := math.MaxFloat64
	for _, b := range prev10 {
		if b.Low > 0 && b.Low < prev10Low {
			prev10Low = b.Low
		}
	}
	brokePrevLow := prev10Low < math.MaxFloat64 && cur5m.Close < prev10Low

	brokeSupport30m := false
	var brokenSup *indicator.LevelCluster
	if len(snap.Closed30m) >= 15 {
		supports, _ := d.srCache.GetOrCompute(
			snap.Symbol, snap.Closed30mVersion, snap.Closed30m, cfg.Trading.Pin.ResistancePivotSpan, cfg.Trading.Pin.ResistanceClusterPct,
		)
		if sup, ok := indicator.NearestAbove(cur5m.Close, supports); ok && sup.Confirmations >= 2 && cur5m.Open >= sup.Price {
			brokeSupport30m = true
			s := sup
			brokenSup = &s
		}
	}
	if !brokePrevLow && !brokeSupport30m {
		return nil
	}

	reasons := []string{
		fmt.Sprintf("5m 放量 %.2fx (均量20) · 阴线实体跌幅 %.2f%%", volMult, bodyDropPct),
	}
	if brokePrevLow {
		reasons = append(reasons, fmt.Sprintf("收盘 %s 跌破近10根5m低点 %s", fmtPx(cur5m.Close), fmtPx(prev10Low)))
	}
	if brokeSupport30m && brokenSup != nil {
		reasons = append(reasons, fmt.Sprintf("跌破30m历史支撑 %s (%d次确认)", fmtPx(brokenSup.Price), brokenSup.Confirmations))
	}

	pauseReason := ""
	if cfg.Risk.Require20dHistory && !snap.History20dReady {
		pauseReason = "20日高低点历史不完整，等待完整历史数据"
	}

	return []Signal{{
		Timestamp:          now,
		Symbol:             snap.Symbol,
		Type:               SignalDailyVolDropShort,
		Title:              "[日K名单 · 5m放量下跌追空]",
		Side:               "SELL",
		Price:              snap.Price,
		AmplitudePct:       bodyDropPct,
		Change24hPct:       snap.Ticker24h.PriceChangePc,
		High20d:            snap.High20d,
		Low20d:             snap.Low20d,
		Has20dHistory:      snap.History20dReady,
		Support30m:         brokenSup,
		BarOpen:            cur5m.Open,
		BarHigh:            cur5m.High,
		BarLow:             cur5m.Low,
		Reasons:            reasons,
		PauseReason:        pauseReason,
		SuggestedOrderUSDT: dw.VolumeDropOrderUSDT,
		OrderEligible:      pauseReason == "",
	}}
}

// ETHSpreadEngine monitors ETHUSDT 5m sliding window absolute USDT spread for counter-trend entries.
type ETHSpreadEngine struct {
	mu           sync.Mutex
	lastAlertMap map[string]time.Time
}

func NewETHSpreadEngine() *ETHSpreadEngine {
	return &ETHSpreadEngine{
		lastAlertMap: make(map[string]time.Time),
	}
}

func (e *ETHSpreadEngine) Evaluate(snap market.Snapshot, cfg config.Config) []Signal {
	ethCfg := cfg.Trading.ETH
	if !ethCfg.Enabled || snap.Symbol != "ETHUSDT" || !snap.HasCurrent1m || snap.Price <= 0 {
		return nil
	}
	if ethCfg.UnilateralSpreadUSDT <= 0 || ethCfg.OrderQtyETH <= 0 {
		return nil
	}
	winMin := ethCfg.WindowMinutes
	if winMin <= 0 {
		winMin = 5
	}

	// Build sliding window of the last `winMin` 1m candles (previous winMin-1 closed + current 1m).
	winHigh := snap.Current1m.High
	winLow := snap.Current1m.Low
	prevCount := winMin - 1
	if prevCount > len(snap.Closed1m) {
		prevCount = len(snap.Closed1m)
	}
	for i := len(snap.Closed1m) - prevCount; i < len(snap.Closed1m); i++ {
		c := snap.Closed1m[i]
		if c.High > winHigh {
			winHigh = c.High
		}
		if c.Low > 0 && (winLow == 0 || c.Low < winLow) {
			winLow = c.Low
		}
	}
	if winLow <= 0 || winHigh <= winLow {
		return nil
	}

	now := snap.EventTime
	if now.IsZero() {
		now = time.Now().UTC()
	}
	debounce := cfg.Trading.Pin.AlertDebounceSeconds
	if debounce <= 0 {
		debounce = 30
	}

	notional := ethCfg.OrderQtyETH * snap.Price
	upSpread := snap.Current1m.High - winLow
	downSpread := winHigh - snap.Current1m.Low
	span := winHigh - winLow

	pauseReason := ""
	if cfg.Risk.Require20dHistory && !snap.History20dReady {
		pauseReason = "20日高低点历史不完整，等待完整历史数据"
	}

	var out []Signal

	// Counter-trend SHORT on sharp 5m upward move when price is in upper 40% of window
	if upSpread >= ethCfg.UnilateralSpreadUSDT && (snap.Price-winLow)/span >= 0.60 {
		if e.allow(SignalETHSpreadUp, now, debounce) {
			ampPct := upSpread / winLow * 100.0
			out = append(out, Signal{
				Timestamp:          now,
				Symbol:             snap.Symbol,
				Type:               SignalETHSpreadUp,
				Title:              fmt.Sprintf("[ETH %dm单边暴涨价差 · 逆势空]", winMin),
				Side:               "SELL",
				Price:              snap.Price,
				AmplitudePct:       ampPct,
				Change24hPct:       snap.Ticker24h.PriceChangePc,
				High20d:            snap.High20d,
				Low20d:             snap.Low20d,
				Has20dHistory:      snap.History20dReady,
				BarOpen:            snap.Current1m.Open,
				BarHigh:            winHigh,
				BarLow:             winLow,
				PauseReason:        pauseReason,
				SuggestedOrderUSDT: notional,
				OrderEligible:      pauseReason == "",
				Reasons: []string{
					fmt.Sprintf("%dm 滑动窗口上涨价差 %.2f USDT >= 阈值 %.0f USDT (低 %s -> 高 %s)", winMin, upSpread, ethCfg.UnilateralSpreadUSDT, fmtPx(winLow), fmtPx(snap.Current1m.High)),
					fmt.Sprintf("目标数量: %.2f ETH (约 %.0f USDT)", ethCfg.OrderQtyETH, notional),
				},
			})
		}
	}

	// Counter-trend LONG on sharp 5m downward move when price is in lower 40% of window
	if downSpread >= ethCfg.UnilateralSpreadUSDT && (winHigh-snap.Price)/span >= 0.60 {
		if e.allow(SignalETHSpreadDown, now, debounce) {
			ampPct := downSpread / winHigh * 100.0
			out = append(out, Signal{
				Timestamp:          now,
				Symbol:             snap.Symbol,
				Type:               SignalETHSpreadDown,
				Title:              fmt.Sprintf("[ETH %dm单边暴跌价差 · 逆势多]", winMin),
				Side:               "BUY",
				Price:              snap.Price,
				AmplitudePct:       ampPct,
				Change24hPct:       snap.Ticker24h.PriceChangePc,
				High20d:            snap.High20d,
				Low20d:             snap.Low20d,
				Has20dHistory:      snap.History20dReady,
				BarOpen:            snap.Current1m.Open,
				BarHigh:            winHigh,
				BarLow:             winLow,
				PauseReason:        pauseReason,
				SuggestedOrderUSDT: notional,
				OrderEligible:      pauseReason == "",
				Reasons: []string{
					fmt.Sprintf("%dm 滑动窗口下跌价差 %.2f USDT >= 阈值 %.0f USDT (高 %s -> 低 %s)", winMin, downSpread, ethCfg.UnilateralSpreadUSDT, fmtPx(winHigh), fmtPx(snap.Current1m.Low)),
					fmt.Sprintf("目标数量: %.2f ETH (约 %.0f USDT)", ethCfg.OrderQtyETH, notional),
				},
			})
		}
	}

	return out
}

func (e *ETHSpreadEngine) allow(stype SignalType, now time.Time, debounceSec int) bool {
	key := string(stype)
	e.mu.Lock()
	defer e.mu.Unlock()
	if prev, ok := e.lastAlertMap[key]; ok && now.Sub(prev) < time.Duration(debounceSec)*time.Second {
		return false
	}
	e.lastAlertMap[key] = now
	return true
}
