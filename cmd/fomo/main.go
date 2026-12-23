package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"

	"fomo/internal/api"
	"fomo/internal/config"
	"fomo/internal/exchange/binance"
	"fomo/internal/execution"
	"fomo/internal/indicator"
	"fomo/internal/intel"
	"fomo/internal/market"
	"fomo/internal/notify"
	"fomo/internal/risk"
	"fomo/internal/store"
	"fomo/internal/strategy"
)

func main() {
	cfgPath := flag.String("config", "configs/config.yaml", "path to YAML configuration file")
	flag.Parse()

	cfg, err := loadConfigWithFallback(*cfgPath)
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}

	st, err := store.Open(cfg.Storage.SQLitePath)
	if err != nil {
		log.Fatalf("open sqlite failed: %v", err)
	}
	defer st.Close()

	var cfgMgr *config.Manager
	cfgMgr = config.NewManager(cfg, func(_ config.Config) {
		if err := st.SaveRuntimeOverrides(cfgMgr.Overrides()); err != nil {
			log.Printf("[Config] save overrides failed: %v", err)
		}
	})

	if ov, err := st.LoadOverrides(); err != nil {
		log.Printf("[Config] load overrides warning: %v", err)
	} else if ov != nil {
		cfgMgr.ApplyOverrides(*ov)
		if rawOv, mErr := json.Marshal(ov); mErr == nil {
			log.Printf("[Config] restored persisted runtime overrides: %s", string(rawOv))
		} else {
			log.Printf("[Config] restored persisted runtime overrides")
		}
	}

	if pruned, err := st.PruneOldSignals(30 * 24 * time.Hour); err == nil && pruned > 0 {
		log.Printf("[Store] pruned %d signals older than 30 days", pruned)
	}

	cfg = cfgMgr.Get()
	log.Printf("[FOMO] starting | %s", cfg.SummaryLine())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	hub := market.NewHub()
	pinEngine := strategy.NewPinEngine()
	auxEngine := strategy.NewAuxiliaryEngine()
	volDropEngine := strategy.NewDailyVolumeDropEngine()
	ethSpreadEngine := strategy.NewETHSpreadEngine()
	riskGate := risk.NewGate()

	var notifier *notify.MultiNotifier
	var apiSrv *api.Server
	var activeExec func() execution.Executor
	onPositionClosed := func(rec execution.CloseReceipt) {
		if notifier != nil {
			notifier.Broadcast(ctx, execution.FormatCloseReceipt(rec))
		}
		if apiSrv != nil {
			apiSrv.BroadcastEvent("order", map[string]any{"event": "closed", "symbol": rec.Position.Symbol, "pnl": rec.RealizedPnL})
		}
		curCfg := cfgMgr.Get()
		if triggered, until := riskGate.RecordTradeResult(rec.RealizedPnL, rec.ClosedAt, curCfg); triggered {
			canceled := 0
			if activeExec != nil {
				canceled = activeExec().CancelAllLimits(ctx)
			}
			if notifier != nil {
				notifier.Broadcast(ctx, fmt.Sprintf("🧊 [连续止损冷静期触发]\n已连续亏损 %d 笔，暂停自动下单至 %s，并撤销 %d 笔活跃限价挂单。", curCfg.Risk.MaxConsecutiveLosses, until.In(time.FixedZone("CST", 8*3600)).Format("15:04:05"), canceled))
			}
		}
	}
	onLimitFilled := func(pos execution.Position) {
		riskGate.RecordOrder(pos.Symbol, time.Now())
		if notifier != nil {
			notifier.Broadcast(ctx, execution.FormatLimitFilledReceipt(pos))
		}
		if apiSrv != nil {
			apiSrv.BroadcastEvent("order", map[string]any{"event": "limit_filled", "symbol": pos.Symbol})
		}
	}
	onAlert := func(msg string) {
		if notifier != nil {
			notifier.Broadcast(ctx, msg)
		}
		if apiSrv != nil {
			apiSrv.BroadcastEvent("intel", map[string]any{"message": msg})
		}
	}

	paperExec, err := execution.NewPaperExecutor(st, onPositionClosed)
	if err != nil {
		log.Fatalf("init paper executor failed: %v", err)
	}
	paperExec.SetOnLimitFilled(onLimitFilled)

	// Binance REST client + optional authenticated TradeClient for LIVE Hedge Mode
	restClient, err := binance.NewClient(cfg.Exchange.RESTBaseURL, cfg.Exchange.ProxyURL)
	if err != nil {
		log.Fatalf("init binance client failed: %v", err)
	}
	tradeClient, err := binance.NewTradeClient(cfg.Exchange.RESTBaseURL, cfg.Exchange.APIKey, cfg.Exchange.APISecret, cfg.Exchange.ProxyURL)
	if err != nil {
		log.Fatalf("init binance trade client failed: %v", err)
	}
	liveExec, err := execution.NewLiveExecutor(tradeClient, hub, st, onPositionClosed, onLimitFilled, onAlert)
	if err != nil {
		log.Fatalf("init live executor failed: %v", err)
	}
	liveExec.SetConfigProvider(cfgMgr.Get)

	activeExec = func() execution.Executor {
		if cfgMgr.Get().RunMode == config.ModeLive && liveExec.IsConfigured() {
			return liveExec
		}
		return paperExec
	}

	// Safety: if persisted config had live mode without valid API credentials, downgrade to paper.
	if cfg.RunMode == config.ModeLive && !liveExec.IsConfigured() {
		log.Printf("[Config] run_mode=live requested without API credentials, falling back to paper mode")
		_, _ = cfgMgr.Update(func(c *config.Config) error {
			c.RunMode = config.ModePaper
			return nil
		})
		cfg = cfgMgr.Get()
	} else if cfg.RunMode == config.ModeLive && liveExec.IsConfigured() {
		// On restart in LIVE mode: align Binance clock, confirm Hedge Mode, recover resting limit orders, and reconcile positions.
		if err := liveExec.SyncOnStartup(ctx); err != nil {
			log.Printf("[Live Startup] verification/sync failed (%v), falling back to paper mode for safety", err)
			_, _ = cfgMgr.Update(func(c *config.Config) error {
				c.RunMode = config.ModePaper
				return nil
			})
			cfg = cfgMgr.Get()
		}
	}

	cmdRouter := notify.NewCommandRouter(cfgMgr, hub, paperExec, st)
	cmdRouter.SetLiveExecutor(liveExec)

	// Build notification channels
	var senders []notify.Sender
	if cfg.Notify.Console {
		senders = append(senders, notify.ConsoleSender{})
	}
	var tgBot *notify.TelegramBot
	if cfg.Notify.Telegram.Enabled && cfg.Notify.Telegram.BotToken != "" {
		tgBot, err = notify.NewTelegramBot(cfg.Notify.Telegram, cmdRouter.Handle)
		if err != nil {
			log.Fatalf("init telegram bot failed: %v", err)
		}
		senders = append(senders, tgBot)
	}
	if cfg.Notify.Feishu.Enabled && cfg.Notify.Feishu.WebhookURL != "" {
		senders = append(senders, notify.NewFeishuSender(cfg.Notify.Feishu))
	}
	if cfg.Notify.WeCom.Enabled && cfg.Notify.WeCom.WebhookURL != "" {
		senders = append(senders, notify.NewWeComSender(cfg.Notify.WeCom))
	}
	notifier = notify.NewMultiNotifier(senders...)
	defer notifier.Close()

	symbols, err := discoverSymbols(ctx, restClient, hub, cfg)
	if err != nil {
		log.Fatalf("discover binance symbols failed: %v", err)
	}
	log.Printf("[Market] discovered %d active USDT perpetuals to monitor", len(symbols))

	// Thread-safe monitored symbol set (prevents non-USDT / low-volume tickers from polluting hub state).
	var monitoredMu sync.RWMutex
	monitored := make(map[string]bool, len(symbols))
	for _, s := range symbols {
		monitored[s] = true
	}
	isMonitored := func(sym string) bool {
		monitoredMu.RLock()
		ok := monitored[sym]
		monitoredMu.RUnlock()
		return ok
	}
	addMonitored := func(sym string) bool {
		monitoredMu.Lock()
		defer monitoredMu.Unlock()
		if monitored[sym] {
			return false
		}
		monitored[sym] = true
		return true
	}

	// Initialize Phase 3 external intelligence watchers (Macro Calendar L3 & BSC on-chain deposits)
	calWatcher := intel.NewCalendarWatcher(
		func() config.CalendarConfig { return cfgMgr.Get().Intel.Calendar },
		onAlert,
		func(_ intel.MacroEvent) {
			if activeExec != nil {
				activeExec().CancelAllLimits(ctx)
			}
		},
	)
	bscWatcher := intel.NewBSCWatcher(
		func() config.BSCConfig { return cfgMgr.Get().Intel.BSC },
		hub.LastPrice,
		onAlert,
	)

	cmdRouter.SetIntelStatusProvider(func() string {
		now := time.Now().UTC()
		cCfg := cfgMgr.Get().Intel.Calendar
		bCfg := cfgMgr.Get().Intel.BSC
		ps := calWatcher.PauseWindow(now)
		up := calWatcher.UpcomingEvents(now, 5)
		out := fmt.Sprintf("🛰️ 情报层状态\n财经日历 L3: %v (避险: 前%dm/后%dm)\nBSC 大额监控: %v (门槛 $%.0f, %d 代币)",
			cCfg.Enabled, cCfg.PauseBeforeMinutes, cCfg.PauseAfterMinutes, bCfg.Enabled, bCfg.MinTransferUSD, len(bCfg.Tokens))
		if ps.Paused {
			out += "\n🛡️ 当前避险暂停中: " + ps.Reason
		}
		if len(up) > 0 {
			out += "\n\n近期高影响事件:"
			for _, ev := range up {
				out += fmt.Sprintf("\n• %s  %s (%s)", ev.Time.In(time.FixedZone("CST", 8*3600)).Format("01-02 15:04"), ev.Title, ev.Impact)
			}
		} else {
			out += "\n\n近期无匹配高影响事件。"
		}
		return out
	})

	// Start HTTP REST API, WebSocket event hub & embedded Vue dashboard
	if cfg.API.Enabled {
		apiSrv = api.NewServer(cfg.API.ListenAddr, cfgMgr, hub, paperExec, st, cmdRouter)
		apiSrv.SetExecutorProvider(activeExec)
		apiSrv.SetIntelProvider(func() map[string]any {
			return map[string]any{
				"calendar": calWatcher.Status(time.Now().UTC()),
				"bsc":      bscWatcher.Status(),
			}
		})
		go func() {
			if err := apiSrv.Run(ctx); err != nil {
				log.Printf("[API] server error: %v", err)
			}
		}()
	}

	// Start Phase 3 intel watchers & scheduled daily/weekly performance reports
	go calWatcher.Run(ctx)
	go bscWatcher.Run(ctx)
	go func() {
		cst := time.FixedZone("CST", 8*3600)
		lastDaily := ""
		lastWeekly := ""
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case t := <-ticker.C:
				curCfg := cfgMgr.Get()
				repCfg := curCfg.Notify.Report
				local := t.In(cst)
				if local.Hour() != repCfg.DailyHourCST || local.Minute() > 2 {
					continue
				}
				dayKey := local.Format("2006-01-02")
				if repCfg.DailyEnabled && lastDaily != dayKey {
					lastDaily = dayKey
					since := time.Now().UTC().Add(-24 * time.Hour)
					if rep, err := st.BuildAnalytics(since, string(curCfg.RunMode)); err == nil {
						notifier.Broadcast(ctx, store.FormatReportText("每日复盘战报", rep))
					}
				}
				if repCfg.WeeklyEnabled && local.Weekday() == time.Monday && lastWeekly != dayKey {
					lastWeekly = dayKey
					since := time.Now().UTC().Add(-7 * 24 * time.Hour)
					if rep, err := st.BuildAnalytics(since, string(curCfg.RunMode)); err == nil {
						notifier.Broadcast(ctx, store.FormatReportText("每周复盘战报", rep))
					}
				}
			}
		}
	}()

	// Start Telegram command polling
	if tgBot != nil {
		go tgBot.RunPolling(ctx)
	}

	// Start Binance User Data Stream + 60s position reconciliation if API credentials are present
	if liveExec.IsConfigured() {
		uds := binance.NewUserDataStream(tradeClient, cfg.Exchange.WSBaseURL, cfg.Exchange.ProxyURL, func(ev binance.OrderTradeEvent) {
			liveExec.HandleOrderTradeUpdate(ctx, ev, cfgMgr.Get())
		})
		go uds.Run(ctx)
		go func() {
			ticker := time.NewTicker(60 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if cfgMgr.Get().RunMode == config.ModeLive {
						if err := liveExec.Reconcile(ctx); err != nil {
							log.Printf("[Live Reconcile] error: %v", err)
						}
					}
				}
			}
		}()
	}

	// Start background historical warmup & funding rate poller
	go warmupHistory(ctx, restClient, hub, symbols, cfg)
	go func() {
		pollFunding := func() {
			if rates, err := restClient.GetFundingRates(ctx); err == nil {
				hub.UpdateFundingRates(rates)
			}
		}
		pollFunding()
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				pollFunding()
			}
		}
	}()

	// Periodic time-based stop checker (every 30s) for non-ManualClose positions + daily signal DB pruning.
	go func() {
		holdTicker := time.NewTicker(30 * time.Second)
		pruneTicker := time.NewTicker(24 * time.Hour)
		defer holdTicker.Stop()
		defer pruneTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-pruneTicker.C:
				if pruned, err := st.PruneOldSignals(30 * 24 * time.Hour); err == nil && pruned > 0 {
					log.Printf("[Store] pruned %d signals older than 30 days", pruned)
				}
			case <-holdTicker.C:
				curCfg := cfgMgr.Get()
				maxMin := curCfg.Trading.MaxHoldMinutes
				if maxMin <= 0 {
					continue
				}
				maxDur := time.Duration(maxMin) * time.Minute
				exec := activeExec()
				for _, pos := range exec.Positions() {
					if pos.ManualClose || pos.OpenedAt.IsZero() {
						continue
					}
					if time.Since(pos.OpenedAt) < maxDur {
						continue
					}
					mark, _ := hub.LastPrice(pos.Symbol)
					reason := fmt.Sprintf("持仓超时 (%dm) 自动平仓", maxMin)
					recs, err := exec.CloseSymbol(ctx, pos.Symbol, mark, reason, curCfg)
					if err != nil {
						log.Printf("[TimeStop] close %s failed: %v", pos.Symbol, err)
						continue
					}
					for _, rec := range recs {
						onPositionClosed(rec)
					}
				}
			}
		}
	}()

	notifier.Broadcast(ctx, fmt.Sprintf("🟢 FOMO 监控引擎已启动\n%s\n监控合约数: %d (历史K线后台预热中...)", cfg.SummaryLine(), len(symbols)))

	// Handle incoming strategy signals
	handleSignal := func(sig strategy.Signal) {
		curCfg := cfgMgr.Get()
		action := "ALERT_ONLY"
		actionNote := ""

		if sig.Side == "BUY" || sig.Side == "SELL" {
			exec := activeExec()
			startOfDay := time.Now().UTC().Truncate(24 * time.Hour)
			dailyPnL, _, _, _ := st.DailyRealizedPnL(startOfDay, string(curCfg.RunMode))

			dec := riskGate.Check(sig, risk.Context{
				Cfg:                    curCfg,
				OpenPositions:          exec.OpenCount(),
				OpenLimits:             len(exec.OpenLimitOrders()),
				SameDirectionPositions: exec.CountBySide(execution.PositionSideForOrderSide(sig.Side)),
				HasOpenSymbol:          exec.HasOpen(sig.Symbol),
				DailyRealizedPL:        dailyPnL,
				LastWSUpdate:           hub.LastWSUpdate(),
				MacroPauseReason:       calWatcher.PauseWindow(time.Now().UTC()).Reason,
				Now:                    time.Now(),
			})

			if dec.Allow {
				pos, err := exec.OpenMarket(ctx, sig, dec.NotionalUSDT, curCfg)
				if err != nil {
					action = "PAUSED"
					actionNote = fmt.Sprintf("%s下单失败: %v", exec.Mode(), err)
				} else {
					riskGate.RecordOrder(sig.Symbol, time.Now())
					action = "ORDERED"
					actionNote = fmt.Sprintf("%s已开仓 %s(%s) %.0fU (止损 %.1f%%)", exec.Mode(), pos.Side, pos.PositionSide, pos.NotionalUSDT, curCfg.Trading.StopLossPct)
					notifier.Broadcast(ctx, execution.FormatOpenReceipt(pos))
				}
			} else {
				action = "PAUSED"
				actionNote = dec.Reason
				if dec.DailyLossBreached && curCfg.AutoOrder {
					// Auto-disable AutoOrder and cancel all resting moving limits on daily max loss circuit breaker
					_, _ = cfgMgr.Update(func(c *config.Config) error {
						c.AutoOrder = false
						return nil
					})
					canceled := exec.CancelAllLimits(ctx)
					notifier.Broadcast(ctx, fmt.Sprintf("🚨 [单日亏损熔断]\n%s\n已自动关闭全局「自动下单」总开关，并撤销 %d 笔活跃限价挂单！", dec.Reason, canceled))
				}
			}
		}

		detailRaw, _ := json.Marshal(sig)
		if _, err := st.InsertSignal(store.SignalRecord{
			Timestamp:  sig.Timestamp,
			Symbol:     sig.Symbol,
			SignalType: string(sig.Type),
			Direction:  sig.Side,
			Price:      sig.Price,
			Amplitude:  sig.AmplitudePct,
			PosStars:   sig.PosStars,
			NegStars:   sig.NegStars,
			Action:     action,
			Summary:    sig.Title,
			DetailJSON: string(detailRaw),
		}); err != nil {
			log.Printf("[Store] insert signal failed (%s %s): %v", sig.Symbol, sig.Type, err)
		}

		notifier.Broadcast(ctx, sig.FormatCard(actionNote))
		if apiSrv != nil {
			apiSrv.BroadcastEvent("signal", map[string]any{
				"symbol": sig.Symbol,
				"type":   sig.Type,
				"action": action,
				"price":  sig.Price,
			})
		}
	}

	// Asynchronous signal execution worker pool so HTTP order placement & SQLite writes NEVER block WS shard loops.
	signalCh := make(chan strategy.Signal, 256)
	var symLockMu sync.Mutex
	symLocks := make(map[string]*sync.Mutex)
	getSymLock := func(sym string) *sync.Mutex {
		symLockMu.Lock()
		mu, ok := symLocks[sym]
		if !ok {
			mu = &sync.Mutex{}
			symLocks[sym] = mu
		}
		symLockMu.Unlock()
		return mu
	}
	for i := 0; i < 4; i++ {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case sig := <-signalCh:
					sl := getSymLock(sig.Symbol)
					sl.Lock()
					handleSignal(sig)
					sl.Unlock()
				}
			}
		}()
	}
	dispatchSignal := func(sig strategy.Signal) {
		select {
		case signalCh <- sig:
		default:
			log.Printf("[Signal] worker queue full (256), dropping %s %s", sig.Symbol, sig.Type)
		}
	}

	// Track last minute open per symbol for per-minute moving limit orders (Daily Tier2 +15% & ETH +25U)
	var limitMinMu sync.Mutex
	lastLimitMinute := make(map[string]time.Time)
	lastCapWarn := make(map[string]time.Time)

	warnOversizedLimit := func(sym, strat string, notional, capUSDT float64) {
		limitMinMu.Lock()
		prev := lastCapWarn[sym+":"+strat]
		if time.Since(prev) < 15*time.Minute {
			limitMinMu.Unlock()
			return
		}
		lastCapWarn[sym+":"+strat] = time.Now()
		limitMinMu.Unlock()
		log.Printf("[MovingLimit] skipped %s (%s): notional %.0f USDT exceeds max_single_order_usdt %.0f USDT", sym, strat, notional, capUSDT)
	}

	syncMovingLimits := func(snap market.Snapshot, curCfg config.Config) {
		if !curCfg.AutoOrder || curCfg.RunMode == config.ModeAlert || !snap.HasCurrent1m || snap.Current1m.Open <= 0 {
			return
		}
		limitMinMu.Lock()
		prevMin := lastLimitMinute[snap.Symbol]
		if prevMin.Equal(snap.Current1m.OpenTime) {
			limitMinMu.Unlock()
			return
		}
		lastLimitMinute[snap.Symbol] = snap.Current1m.OpenTime
		limitMinMu.Unlock()

		now := time.Now()
		exec := activeExec()

		// Enforce WS delay, consecutive-loss cooldown, per-symbol cooldown, 20d history, and daily max loss circuit breaker.
		if curCfg.Risk.MaxWSDelaySeconds > 0 {
			if lastWS := hub.LastWSUpdate(); !lastWS.IsZero() && now.Sub(lastWS) > time.Duration(curCfg.Risk.MaxWSDelaySeconds)*time.Second {
				return
			}
		}
		if _, cooling := riskGate.IsLossCoolingDown(now); cooling {
			if len(exec.OpenLimitOrders()) > 0 {
				exec.CancelAllLimits(ctx)
			}
			return
		}
		if ps := calWatcher.PauseWindow(now.UTC()); ps.Paused {
			if len(exec.OpenLimitOrders()) > 0 {
				exec.CancelAllLimits(ctx)
			}
			return
		}
		if curCfg.Risk.DailyMaxLossUSDT > 0 {
			startOfDay := now.UTC().Truncate(24 * time.Hour)
			dailyPnL, _, _, _ := st.DailyRealizedPnL(startOfDay, string(curCfg.RunMode))
			if dailyPnL <= -curCfg.Risk.DailyMaxLossUSDT {
				_, _ = cfgMgr.Update(func(c *config.Config) error {
					c.AutoOrder = false
					return nil
				})
				canceled := exec.CancelAllLimits(ctx)
				notifier.Broadcast(ctx, fmt.Sprintf("🚨 [单日亏损熔断 · 移动挂单]\n今日已实现 %.2f USDT <= -%.2f USDT\n已自动关闭全局「自动下单」总开关，并撤销 %d 笔活跃限价挂单！", dailyPnL, curCfg.Risk.DailyMaxLossUSDT, canceled))
				return
			}
		}
		if curCfg.Risk.Require20dHistory && !snap.History20dReady {
			return
		}
		if riskGate.IsCoolingDown(snap.Symbol, curCfg.Trading.Pin.CooldownSeconds, now) {
			return
		}

		canPlaceNewSlot := func(sym, strat, posSide string) bool {
			if exec.HasOpen(sym) {
				return false
			}
			alreadyHasLimit := exec.HasLimit(sym, strat)
			if curCfg.Risk.MaxOpenPositions > 0 {
				used := exec.OpenCount() + len(exec.OpenLimitOrders())
				if !alreadyHasLimit && used >= curCfg.Risk.MaxOpenPositions {
					return false
				}
			}
			if curCfg.Risk.MaxSameDirectionPositions > 0 && !alreadyHasLimit && exec.CountBySide(posSide) >= curCfg.Risk.MaxSameDirectionPositions {
				return false
			}
			return true
		}

		// 1. Daily Watchlist Tier2 moving limit SHORT (+AutoLimitRisePct% above current 1m open)
		if curCfg.Trading.DailyWatchlist.AutoLimitTier2Enabled && hasSymbol(curCfg.Trading.DailyWatchlist.Symbols, snap.Symbol) {
			if canPlaceNewSlot(snap.Symbol, "DAILY_LIMIT_TIER2", "SHORT") {
				notional := curCfg.Trading.Pin.Tier2OrderUSDT
				if curCfg.Trading.SizingMode == "margin" {
					lev := curCfg.Trading.DefaultLeverage
					if lev <= 0 {
						lev = 1
					}
					notional *= float64(lev)
				}
				if curCfg.Risk.MaxSingleOrderUSDT > 0 && notional > curCfg.Risk.MaxSingleOrderUSDT {
					warnOversizedLimit(snap.Symbol, "DAILY_LIMIT_TIER2", notional, curCfg.Risk.MaxSingleOrderUSDT)
				} else {
					targetPx := snap.Current1m.Open * (1.0 + curCfg.Trading.DailyWatchlist.AutoLimitRisePct/100.0)
					go func(sym string, px, not float64, c config.Config) {
						if _, err := exec.UpsertLimitOrder(ctx, execution.LimitOrder{
							Symbol:       sym,
							Strategy:     "DAILY_LIMIT_TIER2",
							Side:         "SELL",
							PositionSide: "SHORT",
							Price:        px,
							NotionalUSDT: not,
						}, c); err != nil {
							log.Printf("[MovingLimit] daily upsert %s failed: %v", sym, err)
						}
					}(snap.Symbol, targetPx, notional, curCfg)
				}
			}
		}

		// 2. ETH Manual-Close moving limit SHORT (+ManualCloseRiseSpreadUSDT above current 1m open, ManualClose=true)
		if curCfg.Trading.ETH.ManualCloseLimitEnabled && snap.Symbol == "ETHUSDT" {
			if canPlaceNewSlot("ETHUSDT", "ETH_MANUAL_LIMIT", "SHORT") {
				targetPx := snap.Current1m.Open + curCfg.Trading.ETH.ManualCloseRiseSpreadUSDT
				qty := curCfg.Trading.ETH.ManualCloseLimitQtyETH
				notional := qty * targetPx
				if curCfg.Risk.MaxSingleOrderUSDT > 0 && notional > curCfg.Risk.MaxSingleOrderUSDT {
					warnOversizedLimit("ETHUSDT", "ETH_MANUAL_LIMIT", notional, curCfg.Risk.MaxSingleOrderUSDT)
				} else {
					go func(px, q, not float64, c config.Config) {
						if _, err := exec.UpsertLimitOrder(ctx, execution.LimitOrder{
							Symbol:       "ETHUSDT",
							Strategy:     "ETH_MANUAL_LIMIT",
							Side:         "SELL",
							PositionSide: "SHORT",
							Price:        px,
							Quantity:     q,
							NotionalUSDT: not,
							ManualClose:  true,
						}, c); err != nil {
							log.Printf("[MovingLimit] ETH upsert failed: %v", err)
						}
					}(targetPx, qty, notional, curCfg)
				}
			}
		}
	}

	wsMgr := binance.NewWSManager(cfg.Exchange.WSBaseURL, cfg.Exchange.ProxyURL, cfg.Exchange.MaxStreamsPerConn, binance.WSHandler{
		OnTicker: func(t market.Ticker24h) {
			if !isMonitored(t.Symbol) && !paperExec.HasOpen(t.Symbol) && !liveExec.HasOpen(t.Symbol) {
				return
			}
			hub.UpdateTicker(t)
			curCfg := cfgMgr.Get()
			if curCfg.RunMode == config.ModePaper || paperExec.HasOpen(t.Symbol) {
				paperExec.OnPriceTick(t.Symbol, t.LastPrice, curCfg)
			}
		},
		OnKline1m: func(symbol string, c market.Candle, eventTime time.Time) {
			ft := hub.UpdateKline1mFast(symbol, c, eventTime)
			curCfg := cfgMgr.Get()
			if curCfg.RunMode == config.ModePaper || paperExec.HasOpen(symbol) || len(paperExec.OpenLimitOrders()) > 0 {
				paperExec.OnPriceRangeAt(symbol, ft.Price, c.High, c.Low, c.OpenTime, curCfg)
			}

			// Fast-path filter: skip copying 1,000+ historical candles unless a bar closed, minute rolled, or a strategy might fire.
			if !c.Closed && !ft.IsNewMinute && !mightTriggerIntrabar(ft, curCfg) {
				return
			}
			snap, ok := hub.Snapshot(symbol)
			if !ok {
				return
			}

			syncMovingLimits(snap, curCfg)

			for _, sig := range pinEngine.Evaluate(snap, curCfg) {
				dispatchSignal(sig)
			}
			for _, sig := range volDropEngine.Evaluate(snap, curCfg, c.Closed) {
				dispatchSignal(sig)
			}
			for _, sig := range ethSpreadEngine.Evaluate(snap, curCfg) {
				dispatchSignal(sig)
			}
			for _, sig := range auxEngine.Evaluate(snap, curCfg, c.Closed) {
				dispatchSignal(sig)
			}
		},
	})

	// Dynamically subscribe & warm up newly added watchlist symbols without restarting.
	cmdRouter.SetOnWatchAdded(func(sym string) {
		if _, ok := hub.Filter(sym); !ok {
			log.Printf("[Watchlist] %s is not an active USDT perpetual on Binance", sym)
			return
		}
		if addMonitored(sym) {
			wsMgr.SubscribeSymbols(sym)
			go warmupSymbol(ctx, restClient, hub, sym, cfgMgr.Get())
			log.Printf("[Watchlist] dynamically subscribed and warming up %s", sym)
		}
	})

	// Periodically refresh active USDT perpetuals (30m).
	go func() {
		ticker := time.NewTicker(30 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				curCfg := cfgMgr.Get()
				fresh, err := discoverSymbols(ctx, restClient, hub, curCfg)
				if err != nil {
					log.Printf("[Market] periodic symbol refresh warning: %v", err)
					continue
				}
				var newlyAdded []string
				for _, sym := range fresh {
					if addMonitored(sym) {
						newlyAdded = append(newlyAdded, sym)
					}
				}
				if len(newlyAdded) > 0 {
					wsMgr.SubscribeSymbols(newlyAdded...)
					go warmupHistory(ctx, restClient, hub, newlyAdded, curCfg)
					log.Printf("[Market] dynamically discovered and subscribed %d new perpetuals: %v", len(newlyAdded), newlyAdded)
				}
			}
		}
	}()

	// Periodically refresh optional Daily Watchlist auto-pool using configured auto_pool_refresh_minutes.
	go func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		lastRefresh := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				curCfg := cfgMgr.Get()
				if !curCfg.Trading.DailyWatchlist.AutoPoolEnabled {
					continue
				}
				intervalMin := curCfg.Trading.DailyWatchlist.AutoPoolRefreshMinutes
				if intervalMin <= 0 {
					intervalMin = 30
				}
				if time.Since(lastRefresh) < time.Duration(intervalMin)*time.Minute {
					continue
				}
				lastRefresh = time.Now()
				tickers, tErr := restClient.Get24hTickers(ctx)
				if tErr != nil {
					log.Printf("[AutoPool] fetch tickers warning: %v", tErr)
					continue
				}
				selected, added, removed := strategy.SelectAutoPool(tickers, curCfg.Trading.DailyWatchlist, curCfg.Exchange.ExcludeSymbols)
				if len(added) > 0 || len(removed) > 0 {
					_, _ = cfgMgr.Update(func(c *config.Config) error {
						c.Trading.DailyWatchlist.Symbols = selected
						return nil
					})
					for _, sym := range added {
						if addMonitored(sym) {
							wsMgr.SubscribeSymbols(sym)
							go warmupSymbol(ctx, restClient, hub, sym, cfgMgr.Get())
						}
					}
					for _, sym := range removed {
						_ = activeExec().CancelLimitOrder(ctx, sym, "DAILY_LIMIT_TIER2")
					}
					log.Printf("[AutoPool] watchlist updated (%d total): +%v -%v", len(selected), added, removed)
					notifier.Broadcast(ctx, fmt.Sprintf("🔄 [日K名单自动选币更新]\n当前共 %d 个标的\n新增: %v\n移除: %v", len(selected), added, removed))
				}
			}
		}
	}()

	wsMgr.Run(ctx, symbols)
	log.Printf("[FOMO] shutdown complete")
}

func mightTriggerIntrabar(ft market.FastTick, cfg config.Config) bool {
	if cfg.Trading.ETH.Enabled && ft.Symbol == "ETHUSDT" {
		return true
	}
	if cfg.Trading.Auxiliary.Near30mResistanceEnabled && hasSymbol(cfg.Trading.DailyWatchlist.Symbols, ft.Symbol) {
		return true
	}
	pinCfg := cfg.Trading.Pin
	if !pinCfg.Enabled || ft.Price <= 0 {
		return false
	}
	minAmp := pinCfg.MinAmp1KPct
	if pinCfg.MinAmp2KPct < minAmp {
		minAmp = pinCfg.MinAmp2KPct
	}
	if pinCfg.HighPriceThreshold > 0 && ft.Price > pinCfg.HighPriceThreshold && pinCfg.HighPriceMinAmpPct > 0 {
		minAmp = pinCfg.HighPriceMinAmpPct
	}
	if pinCfg.AllowShort {
		if indicator.Pin1KUpAmp(ft.Current1m) >= minAmp {
			return true
		}
		if ft.HasPrev1m && indicator.Pin2KUpAmp(ft.Prev1m, ft.Current1m) >= minAmp {
			return true
		}
	}
	if pinCfg.AllowLong {
		if indicator.Pin1KDownAmp(ft.Current1m) >= minAmp {
			return true
		}
		if ft.HasPrev1m && indicator.Pin2KDownAmp(ft.Prev1m, ft.Current1m) >= minAmp {
			return true
		}
	}
	return false
}

func hasSymbol(list []string, sym string) bool {
	for _, s := range list {
		if s == sym {
			return true
		}
	}
	return false
}

func loadConfigWithFallback(path string) (config.Config, error) {
	if _, err := os.Stat(path); os.IsNotExist(err) {
		log.Printf("[Config] %s not found, using defaults (copy configs/config.example.yaml to %s to customize)", path, path)
		return config.Load("")
	}
	return config.Load(path)
}

func discoverSymbols(ctx context.Context, client *binance.Client, hub *market.Hub, cfg config.Config) ([]string, error) {
	filters, err := client.GetUSDTPerpetuals(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetUSDTPerpetuals: %w", err)
	}
	hub.SetFilters(filters)

	tickers, err := client.Get24hTickers(ctx)
	if err != nil {
		return nil, fmt.Errorf("Get24hTickers: %w", err)
	}

	excluded := make(map[string]bool)
	for _, s := range cfg.Exchange.ExcludeSymbols {
		excluded[s] = true
	}
	forced := make(map[string]bool)
	for _, s := range cfg.Exchange.IncludeSymbols {
		forced[s] = true
	}
	for _, s := range cfg.Trading.DailyWatchlist.Symbols {
		forced[s] = true
	}
	for _, s := range cfg.Trading.Auxiliary.StepDownSymbols {
		forced[s] = true
	}
	forced["ETHUSDT"] = true

	selected := make(map[string]bool)
	for _, t := range tickers {
		if _, ok := filters[t.Symbol]; !ok || excluded[t.Symbol] {
			continue
		}
		if forced[t.Symbol] || t.QuoteVolume >= cfg.Exchange.Min24hQuoteVolume {
			selected[t.Symbol] = true
			hub.UpdateTicker(t)
		}
	}
	for s := range forced {
		if _, ok := filters[s]; ok && !excluded[s] {
			selected[s] = true
		}
	}

	out := make([]string, 0, len(selected))
	for s := range selected {
		out = append(out, s)
	}
	sort.Strings(out)
	return out, nil
}

func warmupHistory(ctx context.Context, client *binance.Client, hub *market.Hub, symbols []string, cfg config.Config) {
	start := time.Now()
	priority := make(map[string]bool)
	for _, s := range cfg.Trading.DailyWatchlist.Symbols {
		priority[s] = true
	}
	for _, s := range cfg.Trading.Auxiliary.StepDownSymbols {
		priority[s] = true
	}
	ordered := make([]string, 0, len(symbols))
	for _, s := range symbols {
		if priority[s] {
			ordered = append(ordered, s)
		}
	}
	for _, s := range symbols {
		if !priority[s] {
			ordered = append(ordered, s)
		}
	}

	ch := make(chan string, len(ordered))
	for _, s := range ordered {
		ch <- s
	}
	close(ch)

	workers := cfg.Exchange.WarmupConcurrency
	if workers <= 0 {
		workers = 6
	}
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sym := range ch {
				if ctx.Err() != nil {
					return
				}
				warmupSymbol(ctx, client, hub, sym, cfg)
				select {
				case <-ctx.Done():
					return
				case <-time.After(120 * time.Millisecond):
				}
			}
		}()
	}
	wg.Wait()
	if ctx.Err() == nil {
		log.Printf("[Warmup] completed %d symbols in %s (20d ready: %d)", len(ordered), time.Since(start).Round(time.Millisecond), hub.Ready20dCount())
	}
}

func warmupSymbol(ctx context.Context, client *binance.Client, hub *market.Hub, sym string, cfg config.Config) {
	fetchWithRetry := func(interval string, limit int) ([]market.Candle, error) {
		bars, err := client.GetKlines(ctx, sym, interval, limit)
		if err != nil && ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(1500 * time.Millisecond):
			}
			bars, err = client.GetKlines(ctx, sym, interval, limit)
		}
		return bars, err
	}
	if k1d, err := fetchWithRetry("1d", cfg.Exchange.Warmup1dLimit); err == nil {
		hub.Seed1d(sym, k1d)
	} else {
		log.Printf("[Warmup] 1d failed for %s: %v", sym, err)
	}
	if k30m, err := fetchWithRetry("30m", cfg.Exchange.Warmup30mLimit); err == nil {
		hub.Seed30m(sym, k30m)
	}
	if k1m, err := fetchWithRetry("1m", 500); err == nil {
		hub.Seed1m(sym, k1m)
	}
}
