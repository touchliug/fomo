package notify

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"fomo/internal/config"
	"fomo/internal/execution"
	"fomo/internal/market"
	"fomo/internal/store"
)

type CommandRouter struct {
	cfgMgr *config.Manager
	hub    *market.Hub
	paper  *execution.PaperExecutor
	store  *store.Store
}

func NewCommandRouter(cfgMgr *config.Manager, hub *market.Hub, paper *execution.PaperExecutor, st *store.Store) *CommandRouter {
	return &CommandRouter{
		cfgMgr: cfgMgr,
		hub:    hub,
		paper:  paper,
		store:  st,
	}
}

func (r *CommandRouter) Handle(_ context.Context, raw string) string {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) == 0 {
		return ""
	}
	cmd := strings.ToLower(fields[0])
	// Strip @botname suffix in Telegram group commands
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
		return r.handleAuto(args)
	case "/mode":
		return r.handleMode(args)
	case "/set":
		return r.handleSet(args)
	case "/watchlist":
		return r.handleWatchlist()
	case "/watch":
		return r.handleWatch(args)
	case "/positions", "/pos":
		return r.handlePositions()
	case "/close":
		return r.handleClose(args)
	case "/closeall":
		return r.handleCloseAll()
	default:
		return fmt.Sprintf("未知指令 %s，发送 /help 查看可用命令。", cmd)
	}
}

func (r *CommandRouter) helpText() string {
	return strings.TrimSpace(`
FOMO 控制台指令:
/status                查看服务器配置、行情状态与今日盈亏
/auto on|off           一键开启/关闭自动下单
/mode alert|paper      切换仅警报 / 模拟盘模式
/set sl <pct>          设置默认止损百分比 (如 /set sl 2.5)
/set tp <pct>          设置固定止盈百分比 (0=手动平仓)
/set pin <u1> <u2>     设置接针两档金额 (如 /set pin 200 400)
/set neg <n>           设置负星放行门槛 (如 /set neg -1)
/set eth <spread> <q>  设置ETH价差与数量 (如 /set eth 100 10)
/watchlist             查看日K监控名单
/watch add|del <SYM>   增删日K监控币种
/positions             查看当前持仓及浮动盈亏
/close <SYM>           市价平仓指定币种
/closeall              市价平仓全部持仓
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

	return fmt.Sprintf(
		"📊 服务器当前配置\n%s\n行情WS: %s | 监控币种: %d (20日就绪: %d)\n当前持仓: %d / %d\n今日已平仓: %d 笔 (胜率 %.1f%%) | 净盈亏: %+.2f USDT",
		cfg.SummaryLine(),
		wsTxt, r.hub.TrackedCount(), r.hub.Ready20dCount(),
		r.paper.OpenCount(), cfg.Risk.MaxOpenPositions,
		total, winRate, pnl,
	)
}

func (r *CommandRouter) handleAuto(args []string) string {
	if len(args) == 0 {
		return "用法: /auto on 或 /auto off"
	}
	var enabled bool
	switch strings.ToLower(args[0]) {
	case "on", "1", "true":
		enabled = true
	case "off", "0", "false":
		enabled = false
	default:
		return "用法: /auto on 或 /auto off"
	}
	cfg, err := r.cfgMgr.Update(func(c *config.Config) error {
		c.AutoOrder = enabled
		return nil
	})
	if err != nil {
		return "更新失败: " + err.Error()
	}
	return "✅ 已同步服务器配置\n" + cfg.SummaryLine()
}

func (r *CommandRouter) handleMode(args []string) string {
	if len(args) == 0 {
		return "用法: /mode alert 或 /mode paper"
	}
	m := config.RunMode(strings.ToLower(args[0]))
	if m == config.ModeLive {
		return "⚠️ 实盘执行模块将在第二阶段接入；当前支持 alert / paper 模式。"
	}
	cfg, err := r.cfgMgr.Update(func(c *config.Config) error {
		c.RunMode = m
		return nil
	})
	if err != nil {
		return "切换失败: " + err.Error()
	}
	return "✅ 模式已切换并同步\n" + cfg.SummaryLine()
}

func (r *CommandRouter) handleSet(args []string) string {
	if len(args) < 2 {
		return "用法: /set sl|tp|pin|neg|eth <参数...>"
	}
	key := strings.ToLower(args[0])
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
		default:
			return fmt.Errorf("不支持的配置项 %q", key)
		}
		return nil
	})
	if err != nil {
		return "参数更新失败: " + err.Error()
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

func (r *CommandRouter) handleWatch(args []string) string {
	if len(args) < 2 {
		return "用法: /watch add <SYMBOL> 或 /watch del <SYMBOL>"
	}
	op := strings.ToLower(args[0])
	sym := strings.ToUpper(strings.TrimSpace(args[1]))
	if !strings.HasSuffix(sym, "USDT") {
		sym += "USDT"
	}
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
		case "del", "rm", "remove":
			var next []string
			for _, s := range cur {
				if s != sym {
					next = append(next, s)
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
	return "✅ 名单已更新\n" + r.handleWatchlist()
}

func (r *CommandRouter) handlePositions() string {
	list := r.paper.Positions()
	if len(list) == 0 {
		return "当前无持仓。"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "💼 当前持仓 (%d 笔):\n", len(list))
	for _, pos := range list {
		mark, _ := r.hub.LastPrice(pos.Symbol)
		upnl, pct := execution.UnrealizedPnL(pos, mark)
		fmt.Fprintf(&b, "• %s %s | 均价: %.6g | 现价: %.6g | 仓位: %.0fU | 止损: %.6g | 浮盈: %+.2fU (%+.2f%%)\n",
			pos.Symbol, pos.Side, pos.EntryPrice, mark, pos.NotionalUSDT, pos.StopLoss, upnl, pct)
	}
	return strings.TrimRight(b.String(), "\n")
}

func (r *CommandRouter) handleClose(args []string) string {
	if len(args) == 0 {
		return "用法: /close <SYMBOL>"
	}
	sym := strings.ToUpper(strings.TrimSpace(args[0]))
	if !strings.HasSuffix(sym, "USDT") {
		sym += "USDT"
	}
	mark, _ := r.hub.LastPrice(sym)
	rec, err := r.paper.CloseSymbol(sym, mark, "手动指令平仓", r.cfgMgr.Get())
	if err != nil {
		return "平仓失败: " + err.Error()
	}
	return execution.FormatCloseReceipt(*rec)
}

func (r *CommandRouter) handleCloseAll() string {
	recs := r.paper.CloseAll(r.hub.LastPrice, "一键全平指令", r.cfgMgr.Get())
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
