package notify

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"fomo/internal/config"
	"fomo/internal/execution"
	"fomo/internal/market"
	"fomo/internal/store"
)

type CommandRouter struct {
	cfgMgr       *config.Manager
	hub          *market.Hub
	paper         *execution.PaperExecutor
	live          *execution.LiveExecutor
	store         *store.Store
	onWatchAdded  func(symbol string)
	intelStatusFn func() string

	confirmMu        sync.Mutex
	liveCode         string
	liveCodeUntil    time.Time
	liveCodeFailures int
}

func NewCommandRouter(cfgMgr *config.Manager, hub *market.Hub, paper *execution.PaperExecutor, st *store.Store) *CommandRouter {
	return &CommandRouter{
		cfgMgr: cfgMgr,
		hub:    hub,
		paper:  paper,
		store:  st,
	}
}

func (r *CommandRouter) SetLiveExecutor(live *execution.LiveExecutor) {
	r.live = live
}

// SetOnWatchAdded registers a hook called when a new symbol is added to the daily watchlist.
func (r *CommandRouter) SetOnWatchAdded(fn func(symbol string)) {
	r.onWatchAdded = fn
}

// SetIntelStatusProvider registers a formatter returning upcoming macro calendar & BSC watcher summary.
func (r *CommandRouter) SetIntelStatusProvider(fn func() string) {
	r.intelStatusFn = fn
}

func (r *CommandRouter) activeExecutor() execution.Executor {
	if r.cfgMgr.Get().RunMode == config.ModeLive && r.live != nil {
		return r.live
	}
	return r.paper
}

func (r *CommandRouter) Handle(ctx context.Context, raw string) string {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) == 0 {
		return ""
	}
	cmd := strings.ToLower(fields[0])
	if idx := strings.Index(cmd, "@"); idx > 0 {
		cmd = cmd[:idx]
	}
	args := fields[1:]

	switch cmd {
	case "/help", "/start":
		return r.helpText()
	case "/status":
		return r.handleStatus()
	case "/auto":
		return r.handleAuto(ctx, args)
	case "/mode":
		return r.handleMode(ctx, args)
	case "/set":
		return r.handleSet(ctx, args)
	case "/watchlist":
		return r.handleWatchlist()
	case "/watch":
		return r.handleWatch(ctx, args)
	case "/positions", "/pos":
		return r.handlePositions()
	case "/limits":
		return r.handleLimits()
	case "/cancellimit":
		return r.handleCancelLimit(ctx, args)
	case "/cancellimits":
		return r.handleCancelAllLimits(ctx)
	case "/close":
		return r.handleClose(ctx, args)
	case "/closeall":
		return r.handleCloseAll(ctx)
	case "/report":
		return r.handleReport(args)
	case "/intel":
		return r.handleIntel()
	default:
		return fmt.Sprintf("未知指令 %s，发送 /help 查看可用命令。", cmd)
	}
}

func (r *CommandRouter) helpText() string {
	return strings.TrimSpace(`
FOMO 控制台指令:
/status                          查看服务器配置、行情状态与今日盈亏
/auto on|off                     一键开启/关闭自动下单
/mode alert|paper|live           切换模式 (切入 live 需二次确认)
/set sl <pct>                    设置默认止损百分比 (如 /set sl 2.5)
/set tp <pct>                    设置固定止盈百分比 (0=手动平仓)
/set trail <pct> [act_pct]       设置移动止盈回撤%及盈利激活% (0=关闭)
/set hold <minutes>              设置非手动仓位最大持仓时长分钟数 (0=不限)
/set tip <0..1>                  设置接针针尖回落确认门槛 (如 0.85, 0=关闭)
/set funding <pct>               设置极端不利资金费率过滤阈值% (如 0.5, 0=关闭)
/set pin <u1> <u2>               设置接针两档金额 (如 /set pin 200 400)
/set neg <n>                     设置负星放行门槛 (如 /set neg -1)
/set maxorder <usdt>             设置单笔下单金额硬上限 (0=不限)
/set limit on|off [rise_pct]     开关日K名单档位2移动挂单及上涨幅度%
/set voldrop on|off [usdt]       开关日K 5m放量下跌追空及下单金额
/set eth <spread> <qty>          设置ETH 5m单边价差与数量
/set eth_on on|off               开关ETH 5m单边价差逆势接针
/set eth_limit on|off [sp] [qty] 开关ETH手动平仓移动挂单及价差/数量
/set pierce on|off               开关10m BOLL刺穿自动接针
/set autopool on|off             开关日K名单自动选币入池
/set calendar on|off             开关宏观财经日历L3避险熔断
/set bsc on|off                  开关BSC链上大额充币监控
/set report on|off               开关每日/每周复盘战报推送
/report [daily|weekly|all]       查看分策略胜率与盈亏复盘报表
/intel                           查看宏观财经日历与链上异动状态
/watchlist                       查看日K监控名单
/watch add|del <SYM>             增删日K监控币种 (自动动态订阅+预热)
/positions                       查看当前持仓及浮动盈亏
/limits                          查看活跃移动限价挂单
/cancellimit <SYM> / /cancellimits 撤销指定或全部限价挂单
/close <SYM> / /closeall         市价平仓指定币种或全部持仓
`)
}

func (r *CommandRouter) handleStatus() string {
	cfg := r.cfgMgr.Get()
	lastWS := r.hub.LastWSUpdate()
	wsTxt := "等待连接"
	if !lastWS.IsZero() {
		wsTxt = fmt.Sprintf("正常 (%.1fs前)", time.Since(lastWS).Seconds())
	}

	var pnl float64
	var wins, total int
	if r.store != nil {
		startOfDay := time.Now().UTC().Truncate(24 * time.Hour)
		pnl, wins, total, _ = r.store.DailyRealizedPnL(startOfDay, string(cfg.RunMode))
	}
	winRate := 0.0
	if total > 0 {
		winRate = float64(wins) / float64(total) * 100.0
	}
	exec := r.activeExecutor()

	return fmt.Sprintf(
		"📊 服务器当前配置\n%s\n行情WS: %s | 监控币种: %d (20日就绪: %d)\n当前持仓: %d / %d | 活跃挂单: %d\n今日已平仓: %d 笔 (胜率 %.1f%%) | 净盈亏: %+.2f USDT",
		cfg.SummaryLine(),
		wsTxt, r.hub.TrackedCount(), r.hub.Ready20dCount(),
		exec.OpenCount(), cfg.Risk.MaxOpenPositions, len(exec.OpenLimitOrders()),
		total, winRate, pnl,
	)
}

func (r *CommandRouter) handleAuto(ctx context.Context, args []string) string {
	if len(args) == 0 {
		return "用法: /auto on 或 /auto off"
	}
	enabled, ok := parseBoolArg(args[0])
	if !ok {
		return "用法: /auto on 或 /auto off"
	}
	cfg, err := r.cfgMgr.Update(func(c *config.Config) error {
		c.AutoOrder = enabled
		return nil
	})
	if err != nil {
		return "更新失败: " + err.Error()
	}
	extra := ""
	if !enabled {
		if n := r.activeExecutor().CancelAllLimits(ctx); n > 0 {
			extra = fmt.Sprintf("\n已自动撤销 %d 笔活跃移动限价挂单", n)
		}
	}
	return "✅ 已同步服务器配置\n" + cfg.SummaryLine() + extra
}

func (r *CommandRouter) handleMode(ctx context.Context, args []string) string {
	if len(args) == 0 {
		return "用法: /mode alert | /mode paper | /mode live"
	}
	m := config.RunMode(strings.ToLower(args[0]))
	if m == config.ModeLive {
		return r.handleModeLive(ctx, args[1:])
	}
	prevMode := r.cfgMgr.Get().RunMode
	prevExec := r.activeExecutor()
	cfg, err := r.cfgMgr.Update(func(c *config.Config) error {
		c.RunMode = m
		return nil
	})
	if err != nil {
		return "切换失败: " + err.Error()
	}
	extra := ""
	// Always cancel resting moving limit orders on the previous executor when switching modes
	// so LIVE exchange orders are never left orphaned after switching back to PAPER or ALERT.
	if prevMode != m {
		if n := prevExec.CancelAllLimits(ctx); n > 0 {
			extra = fmt.Sprintf("\n已自动撤销旧模式 (%s) 的 %d 笔活跃移动限价挂单", strings.ToUpper(string(prevMode)), n)
		}
	}
	return "✅ 模式已切换并同步\n" + cfg.SummaryLine() + extra
}

func (r *CommandRouter) handleModeLive(ctx context.Context, subArgs []string) string {
	if r.live == nil || !r.live.IsConfigured() {
		return "⚠️ 无法切入 LIVE 实盘：未配置 Binance API Key / Secret（请在 config.yaml 或环境变量 BINANCE_API_KEY / BINANCE_API_SECRET 中配置）。"
	}

	// Step 2: /mode live confirm <CODE>
	if len(subArgs) >= 2 && strings.EqualFold(subArgs[0], "confirm") {
		code := strings.ToUpper(strings.TrimSpace(subArgs[1]))
		r.confirmMu.Lock()
		valid := r.liveCode != "" && time.Now().Before(r.liveCodeUntil) && code == r.liveCode
		if valid {
			r.liveCode = ""
			r.liveCodeFailures = 0
		} else if r.liveCode != "" {
			r.liveCodeFailures++
			if r.liveCodeFailures >= 3 {
				r.liveCode = ""
				r.liveCodeFailures = 0
			}
		}
		r.confirmMu.Unlock()
		if !valid {
			return "❌ 确认码无效或已过期，请重新发送 /mode live 获取新的确认码。"
		}
		wallet, avail, err := r.live.VerifyAccount(ctx)
		if err != nil {
			return "❌ 实盘前置校验失败: " + err.Error()
		}
		prevMode := r.cfgMgr.Get().RunMode
		prevExec := r.activeExecutor()
		cfg, err := r.cfgMgr.Update(func(c *config.Config) error {
			c.RunMode = config.ModeLive
			return nil
		})
		if err != nil {
			return "切换失败: " + err.Error()
		}
		if prevMode != config.ModeLive && prevExec != nil {
			prevExec.CancelAllLimits(ctx)
		}
		return fmt.Sprintf("🔴 已切入 LIVE 实盘模式（双向持仓已验证）\nUSDT 钱包余额: %.2f | 可用: %.2f\n%s", wallet, avail, cfg.SummaryLine())
	}

	// Step 1: verify account & issue 60s confirmation code
	wallet, avail, err := r.live.VerifyAccount(ctx)
	if err != nil {
		return "❌ 无法切入 LIVE 实盘: " + err.Error()
	}
	var b [2]byte
	_, _ = rand.Read(b[:])
	code := strings.ToUpper(hex.EncodeToString(b[:]))

	r.confirmMu.Lock()
	r.liveCode = code
	r.liveCodeUntil = time.Now().Add(60 * time.Second)
	r.liveCodeFailures = 0
	r.confirmMu.Unlock()

	cfg := r.cfgMgr.Get()
	return fmt.Sprintf(
		"⚠️ 实盘二次确认 (60秒内有效)\n账户校验: ✅ 双向持仓 (Hedge Mode)\nUSDT 余额: %.2f (可用 %.2f)\n当前单笔硬上限: %.0f USDT | 默认止损: %.1f%%\n请在 60 秒内发送以下指令确认切入实盘:\n/mode live confirm %s",
		wallet, avail, cfg.Risk.MaxSingleOrderUSDT, cfg.Trading.StopLossPct, code,
	)
}

func (r *CommandRouter) handleSet(ctx context.Context, args []string) string {
	if len(args) < 2 {
		return "用法: /set sl|tp|pin|neg|maxorder|limit|voldrop|eth|eth_on|eth_limit <参数...>"
	}
	key := strings.ToLower(args[0])
	cancelDailyLimits := false
	cancelETHLimits := false

	cfg, err := r.cfgMgr.Update(func(c *config.Config) error {
		switch key {
		case "sl":
			v, err := strconv.ParseFloat(args[1], 64)
			if err != nil {
				return err
			}
			c.Trading.StopLossPct = v
		case "tp":
			v, err := strconv.ParseFloat(args[1], 64)
			if err != nil {
				return err
			}
			c.Trading.TakeProfitPct = v
		case "trail":
			v, err := strconv.ParseFloat(args[1], 64)
			if err != nil {
				return err
			}
			c.Trading.TrailingStopPct = v
			if len(args) >= 3 {
				act, err := strconv.ParseFloat(args[2], 64)
				if err != nil {
					return err
				}
				c.Trading.TrailingActivationPct = act
			}
		case "hold":
			v, err := strconv.Atoi(args[1])
			if err != nil {
				return err
			}
			c.Trading.MaxHoldMinutes = v
		case "tip":
			v, err := strconv.ParseFloat(args[1], 64)
			if err != nil {
				return err
			}
			c.Trading.Pin.MaxPinTipPosForOrder = v
		case "funding":
			v, err := strconv.ParseFloat(args[1], 64)
			if err != nil {
				return err
			}
			c.Trading.Pin.MaxAdverseFundingRatePct = v
		case "pierce":
			on, ok := parseBoolArg(args[1])
			if !ok {
				return fmt.Errorf("用法: /set pierce on|off")
			}
			c.Trading.Pin.Boll10mPierceEnabled = on
		case "autopool":
			on, ok := parseBoolArg(args[1])
			if !ok {
				return fmt.Errorf("用法: /set autopool on|off")
			}
			c.Trading.DailyWatchlist.AutoPoolEnabled = on
		case "calendar":
			on, ok := parseBoolArg(args[1])
			if !ok {
				return fmt.Errorf("用法: /set calendar on|off")
			}
			c.Intel.Calendar.Enabled = on
		case "bsc":
			on, ok := parseBoolArg(args[1])
			if !ok {
				return fmt.Errorf("用法: /set bsc on|off")
			}
			c.Intel.BSC.Enabled = on
		case "report":
			on, ok := parseBoolArg(args[1])
			if !ok {
				return fmt.Errorf("用法: /set report on|off")
			}
			c.Notify.Report.DailyEnabled = on
		case "pin":
			if len(args) < 3 {
				return fmt.Errorf("用法: /set pin <8-25%%金额> <25%%+金额>")
			}
			v1, err := strconv.ParseFloat(args[1], 64)
			if err != nil {
				return err
			}
			v2, err := strconv.ParseFloat(args[2], 64)
			if err != nil {
				return err
			}
			c.Trading.Pin.Tier1OrderUSDT = v1
			c.Trading.Pin.Tier2OrderUSDT = v2
		case "neg":
			v, err := strconv.Atoi(args[1])
			if err != nil {
				return err
			}
			if v > 0 {
				v = -v
			}
			c.Trading.Pin.MaxNegativeStars = v
		case "maxorder":
			v, err := strconv.ParseFloat(args[1], 64)
			if err != nil {
				return err
			}
			c.Risk.MaxSingleOrderUSDT = v
		case "limit":
			on, ok := parseBoolArg(args[1])
			if !ok {
				return fmt.Errorf("用法: /set limit on|off [上涨幅度%%]")
			}
			c.Trading.DailyWatchlist.AutoLimitTier2Enabled = on
			if !on {
				cancelDailyLimits = true
			}
			if len(args) >= 3 {
				pct, err := strconv.ParseFloat(args[2], 64)
				if err != nil {
					return err
				}
				c.Trading.DailyWatchlist.AutoLimitRisePct = pct
			}
		case "voldrop":
			on, ok := parseBoolArg(args[1])
			if !ok {
				return fmt.Errorf("用法: /set voldrop on|off [金额USDT]")
			}
			c.Trading.DailyWatchlist.VolumeDropShortEnabled = on
			if len(args) >= 3 {
				amt, err := strconv.ParseFloat(args[2], 64)
				if err != nil {
					return err
				}
				c.Trading.DailyWatchlist.VolumeDropOrderUSDT = amt
			}
		case "eth":
			if len(args) < 3 {
				return fmt.Errorf("用法: /set eth <价差USDT> <数量ETH>")
			}
			sp, err := strconv.ParseFloat(args[1], 64)
			if err != nil {
				return err
			}
			qty, err := strconv.ParseFloat(args[2], 64)
			if err != nil {
				return err
			}
			c.Trading.ETH.UnilateralSpreadUSDT = sp
			c.Trading.ETH.OrderQtyETH = qty
		case "eth_on":
			on, ok := parseBoolArg(args[1])
			if !ok {
				return fmt.Errorf("用法: /set eth_on on|off")
			}
			c.Trading.ETH.Enabled = on
		case "eth_limit":
			on, ok := parseBoolArg(args[1])
			if !ok {
				return fmt.Errorf("用法: /set eth_limit on|off [价差USDT] [数量ETH]")
			}
			c.Trading.ETH.ManualCloseLimitEnabled = on
			if !on {
				cancelETHLimits = true
			}
			if len(args) >= 3 {
				sp, err := strconv.ParseFloat(args[2], 64)
				if err != nil {
					return err
				}
				c.Trading.ETH.ManualCloseRiseSpreadUSDT = sp
			}
			if len(args) >= 4 {
				qty, err := strconv.ParseFloat(args[3], 64)
				if err != nil {
					return err
				}
				c.Trading.ETH.ManualCloseLimitQtyETH = qty
			}
		default:
			return fmt.Errorf("不支持的配置项 %q", key)
		}
		return nil
	})
	if err != nil {
		return "参数更新失败: " + err.Error()
	}
	if cancelDailyLimits {
		for _, sym := range cfg.Trading.DailyWatchlist.Symbols {
			_ = r.activeExecutor().CancelLimitOrder(ctx, sym, "DAILY_LIMIT_TIER2")
		}
	}
	if cancelETHLimits {
		_ = r.activeExecutor().CancelLimitOrder(ctx, "ETHUSDT", "ETH_MANUAL_LIMIT")
	}
	return "✅ 参数已更新并持久化\n" + cfg.SummaryLine()
}

func (r *CommandRouter) handleWatchlist() string {
	cfg := r.cfgMgr.Get()
	syms := cfg.Trading.DailyWatchlist.Symbols
	if len(syms) == 0 {
		return "日K监控名单为空。使用 /watch add AGTUSDT 添加。"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "📋 日K监控名单 (%d 个):\n", len(syms))
	for _, s := range syms {
		if snap, ok := r.hub.Snapshot(s); ok && snap.Price > 0 {
			fmt.Fprintf(&b, "• %s  现价: %.6g  24h: %+.2f%%  20日就绪: %v\n", s, snap.Price, snap.Ticker24h.PriceChangePc, snap.History20dReady)
		} else {
			fmt.Fprintf(&b, "• %s  (等待行情)\n", s)
		}
	}
	return strings.TrimRight(b.String(), "\n")
}

func (r *CommandRouter) handleWatch(ctx context.Context, args []string) string {
	if len(args) < 2 {
		return "用法: /watch add <SYMBOL> 或 /watch del <SYMBOL>"
	}
	op := strings.ToLower(args[0])
	sym := strings.ToUpper(strings.TrimSpace(args[1]))
	if !strings.HasSuffix(sym, "USDT") {
		sym += "USDT"
	}
	added := false
	removed := false
	_, err := r.cfgMgr.Update(func(c *config.Config) error {
		cur := c.Trading.DailyWatchlist.Symbols
		switch op {
		case "add":
			for _, s := range cur {
				if s == sym {
					return nil
				}
			}
			c.Trading.DailyWatchlist.Symbols = append(cur, sym)
			added = true
		case "del", "rm", "remove":
			var next []string
			for _, s := range cur {
				if s != sym {
					next = append(next, s)
				} else {
					removed = true
				}
			}
			c.Trading.DailyWatchlist.Symbols = next
		default:
			return fmt.Errorf("用法: /watch add|del <SYMBOL>")
		}
		return nil
	})
	if err != nil {
		return "操作失败: " + err.Error()
	}
	if added && r.onWatchAdded != nil {
		r.onWatchAdded(sym)
	}
	if removed {
		_ = r.activeExecutor().CancelLimitOrder(ctx, sym, "DAILY_LIMIT_TIER2")
	}
	return "✅ 名单已更新\n" + r.handleWatchlist()
}

func (r *CommandRouter) handlePositions() string {
	list := r.activeExecutor().Positions()
	if len(list) == 0 {
		return "当前无持仓。"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "💼 当前持仓 (%d 笔 · %s):\n", len(list), strings.ToUpper(r.activeExecutor().Mode()))
	for _, pos := range list {
		mark, _ := r.hub.LastPrice(pos.Symbol)
		upnl, pct := execution.UnrealizedPnL(pos, mark)
		fmt.Fprintf(&b, "• %s %s(%s) | 均价: %.6g | 现价: %.6g | 仓位: %.0fU | 止损: %.6g | 浮盈: %+.2fU (%+.2f%%)\n",
			pos.Symbol, pos.Side, pos.PositionSide, pos.EntryPrice, mark, pos.NotionalUSDT, pos.StopLoss, upnl, pct)
	}
	return strings.TrimRight(b.String(), "\n")
}

func (r *CommandRouter) handleLimits() string {
	list := r.activeExecutor().OpenLimitOrders()
	if len(list) == 0 {
		return "当前无活跃移动限价挂单。"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "📌 活跃移动限价挂单 (%d 笔):\n", len(list))
	for _, lo := range list {
		mark, _ := r.hub.LastPrice(lo.Symbol)
		dist := 0.0
		if mark > 0 {
			dist = (lo.Price - mark) / mark * 100.0
		}
		fmt.Fprintf(&b, "• %s %s(%s) | 挂单价: %.6g (距现价 %+.2f%%) | 金额: %.0fU | 策略: %s\n",
			lo.Symbol, lo.Side, lo.PositionSide, lo.Price, dist, lo.NotionalUSDT, lo.Strategy)
	}
	return strings.TrimRight(b.String(), "\n")
}

func (r *CommandRouter) handleCancelLimit(ctx context.Context, args []string) string {
	if len(args) == 0 {
		return "用法: /cancellimit <SYMBOL>"
	}
	sym := strings.ToUpper(strings.TrimSpace(args[0]))
	if !strings.HasSuffix(sym, "USDT") {
		sym += "USDT"
	}
	if err := r.activeExecutor().CancelLimitOrder(ctx, sym, ""); err != nil {
		return "撤单失败: " + err.Error()
	}
	return fmt.Sprintf("✅ 已撤销 %s 的活跃限价挂单", sym)
}

func (r *CommandRouter) handleCancelAllLimits(ctx context.Context) string {
	n := r.activeExecutor().CancelAllLimits(ctx)
	return fmt.Sprintf("✅ 已撤销全部 %d 笔活跃限价挂单", n)
}

func (r *CommandRouter) handleClose(ctx context.Context, args []string) string {
	if len(args) == 0 {
		return "用法: /close <SYMBOL>"
	}
	sym := strings.ToUpper(strings.TrimSpace(args[0]))
	if !strings.HasSuffix(sym, "USDT") {
		sym += "USDT"
	}
	mark, _ := r.hub.LastPrice(sym)
	recs, err := r.activeExecutor().CloseSymbol(ctx, sym, mark, "手动指令平仓", r.cfgMgr.Get())
	if err != nil {
		return "平仓失败: " + err.Error()
	}
	var b strings.Builder
	for i, rec := range recs {
		if i > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(execution.FormatCloseReceipt(rec))
	}
	return b.String()
}

func (r *CommandRouter) handleCloseAll(ctx context.Context) string {
	recs := r.activeExecutor().CloseAll(ctx, r.hub.LastPrice, "一键全平指令", r.cfgMgr.Get())
	if len(recs) == 0 {
		return "当前无持仓需要平仓。"
	}
	var b strings.Builder
	for i, rec := range recs {
		if i > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(execution.FormatCloseReceipt(rec))
	}
	return b.String()
}

func (r *CommandRouter) handleReport(args []string) string {
	if r.store == nil {
		return "数据库未启用，无法生成复盘报表。"
	}
	period := "daily"
	if len(args) > 0 {
		period = strings.ToLower(strings.TrimSpace(args[0]))
	}
	now := time.Now().UTC()
	var since time.Time
	var title string
	switch period {
	case "week", "weekly", "7d":
		since = now.Add(-7 * 24 * time.Hour)
		title = "周度复盘战报"
	case "month", "30d":
		since = now.Add(-30 * 24 * time.Hour)
		title = "30日复盘战报"
	case "all":
		since = time.Unix(0, 0).UTC()
		title = "历史累计复盘战报"
	default:
		since = now.Truncate(24 * time.Hour)
		title = "今日复盘战报"
	}
	mode := string(r.cfgMgr.Get().RunMode)
	rep, err := r.store.BuildAnalytics(since, mode)
	if err != nil {
		return "生成复盘报表失败: " + err.Error()
	}
	return store.FormatReportText(title, rep)
}

func (r *CommandRouter) handleIntel() string {
	if r.intelStatusFn == nil {
		return "情报模块未初始化。"
	}
	return r.intelStatusFn()
}

func parseBoolArg(s string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "on", "1", "true":
		return true, true
	case "off", "0", "false":
		return false, true
	default:
		return false, false
	}
}
