package risk

import (
	"fmt"
	"sync"
	"time"

	"fomo/internal/config"
	"fomo/internal/strategy"
)

// Decision is the result of evaluating a trading signal against all risk rules.
type Decision struct {
	Allow             bool
	NotionalUSDT      float64
	Reason            string
	DailyLossBreached bool
}

type Gate struct {
	mu           sync.Mutex
	lastOrderMap map[string]time.Time
}

func NewGate() *Gate {
	return &Gate{
		lastOrderMap: make(map[string]time.Time),
	}
}

type Context struct {
	Cfg             config.Config
	OpenPositions   int
	HasOpenSymbol   bool
	DailyRealizedPL float64
	LastWSUpdate    time.Time
	Now             time.Time
}

func (g *Gate) Check(sig strategy.Signal, rctx Context) Decision {
	cfg := rctx.Cfg
	now := rctx.Now
	if now.IsZero() {
		now = time.Now()
	}

	if sig.Side != "BUY" && sig.Side != "SELL" {
		return Decision{Allow: false, Reason: "纯观察信号"}
	}
	if cfg.RunMode == config.ModeAlert {
		return Decision{Allow: false, Reason: "当前为 ALERT 仅警报模式"}
	}
	if !cfg.AutoOrder {
		return Decision{Allow: false, Reason: "自动下单开关已关闭"}
	}
	if sig.PauseReason != "" {
		return Decision{Allow: false, Reason: sig.PauseReason}
	}
	if !sig.OrderEligible {
		return Decision{
			Allow: false,
			Reason: fmt.Sprintf(
				"未满足星级放行门槛 (+%d/%d, 要求正星>=%d 且负星>=%d)",
				sig.PosStars, sig.NegStars, cfg.Trading.Pin.MinPositiveStars, cfg.Trading.Pin.MaxNegativeStars,
			),
		}
	}
	if cfg.Risk.MaxWSDelaySeconds > 0 && !rctx.LastWSUpdate.IsZero() {
		delay := now.Sub(rctx.LastWSUpdate)
		if delay > time.Duration(cfg.Risk.MaxWSDelaySeconds)*time.Second {
			return Decision{Allow: false, Reason: fmt.Sprintf("行情延迟 %.1fs 超过阈值 %ds，暂停下单", delay.Seconds(), cfg.Risk.MaxWSDelaySeconds)}
		}
	}
	if rctx.HasOpenSymbol {
		return Decision{Allow: false, Reason: "该币种已有持仓，跳过重复开仓"}
	}
	if cfg.Risk.MaxOpenPositions > 0 && rctx.OpenPositions >= cfg.Risk.MaxOpenPositions {
		return Decision{Allow: false, Reason: fmt.Sprintf("已达最大同时持仓数上限 (%d)", cfg.Risk.MaxOpenPositions)}
	}
	if cfg.Risk.DailyMaxLossUSDT > 0 && rctx.DailyRealizedPL <= -cfg.Risk.DailyMaxLossUSDT {
		return Decision{
			Allow:             false,
			DailyLossBreached: true,
			Reason:            fmt.Sprintf("触发单日最大亏损熔断 (今日已实现 %.2f USDT <= -%.2f USDT)", rctx.DailyRealizedPL, cfg.Risk.DailyMaxLossUSDT),
		}
	}

	g.mu.Lock()
	cd := time.Duration(cfg.Trading.Pin.CooldownSeconds) * time.Second
	if cd > 0 {
		if last, ok := g.lastOrderMap[sig.Symbol]; ok && now.Sub(last) < cd {
			remain := int((cd - now.Sub(last)).Seconds())
			g.mu.Unlock()
			return Decision{Allow: false, Reason: fmt.Sprintf("币种冷却中 (剩余 %ds)", remain)}
		}
	}
	g.mu.Unlock()

	notional := sig.SuggestedOrderUSDT
	if cfg.Trading.SizingMode == "margin" {
		lev := cfg.Trading.DefaultLeverage
		if lev <= 0 {
			lev = 1
		}
		notional = sig.SuggestedOrderUSDT * float64(lev)
	}
	if notional <= 0 {
		return Decision{Allow: false, Reason: "下单金额 <= 0"}
	}
	if cfg.Risk.MaxSingleOrderUSDT > 0 && notional > cfg.Risk.MaxSingleOrderUSDT {
		return Decision{
			Allow:  false,
			Reason: fmt.Sprintf("下单金额 %.0f USDT 超过单笔硬上限 %.0f USDT", notional, cfg.Risk.MaxSingleOrderUSDT),
		}
	}

	return Decision{
		Allow:        true,
		NotionalUSDT: notional,
		Reason:       "通过全部风控校验",
	}
}

func (g *Gate) RecordOrder(symbol string, now time.Time) {
	if now.IsZero() {
		now = time.Now()
	}
	g.mu.Lock()
	g.lastOrderMap[symbol] = now
	g.mu.Unlock()
}

// IsCoolingDown reports whether `symbol` is currently within its post-order cooldown window.
func (g *Gate) IsCoolingDown(symbol string, cooldownSec int, now time.Time) bool {
	if cooldownSec <= 0 {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	cd := time.Duration(cooldownSec) * time.Second
	g.mu.Lock()
	defer g.mu.Unlock()
	if last, ok := g.lastOrderMap[symbol]; ok && now.Sub(last) < cd {
		return true
	}
	return false
}
