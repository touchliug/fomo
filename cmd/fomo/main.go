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

	cfgMgr := config.NewManager(cfg, func(updated config.Config) {
		if err := st.SaveOverrides(updated); err != nil {
			log.Printf("[Config] save overrides failed: %v", err)
		}
	})

	if ov, err := st.LoadOverrides(); err != nil {
		log.Printf("[Config] load overrides warning: %v", err)
	} else if ov != nil {
		cfgMgr.ApplyOverrides(*ov)
		log.Printf("[Config] restored persisted runtime overrides")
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
	onPositionClosed := func(rec execution.CloseReceipt) {
		if notifier != nil {
			notifier.Broadcast(ctx, execution.FormatCloseReceipt(rec))
		}
	}
	onLimitFilled := func(pos execution.Position) {
		riskGate.RecordOrder(pos.Symbol, time.Now())
		if notifier != nil {
			notifier.Broadcast(ctx, execution.FormatLimitFilledReceipt(pos))
		}
	}
	onAlert := func(msg string) {
		if notifier != nil {
			notifier.Broadcast(ctx, msg)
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

	activeExec := func() execution.Executor {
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

	// Start HTTP REST API & embedded Vue dashboard
	if cfg.API.Enabled {
		apiSrv := api.NewServer(cfg.API.ListenAddr, cfgMgr, hub, paperExec, st, cmdRouter)
		apiSrv.SetExecutorProvider(activeExec)
		go func() {
			if err := apiSrv.Run(ctx); err != nil {
				log.Printf("[API] server error: %v", err)
			}
		}()
	}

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

	// Start background historical warmup
	go warmupHistory(ctx, restClient, hub, symbols, cfg)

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
				Cfg:             curCfg,
				OpenPositions:   exec.OpenCount(),
				HasOpenSymbol:   exec.HasOpen(sig.Symbol),
				DailyRealizedPL: dailyPnL,
				LastWSUpdate:    hub.LastWSUpdate(),
				Now:             time.Now(),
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
	}

	// Track last minute open per symbol for per-minute moving limit orders (Daily Tier2 +15% & ETH +25U)
	var limitMinMu sync.Mutex
	lastLimitMinute := make(map[string]time.Time)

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
		// Enforce WS delay, per-symbol cooldown, and daily max loss circuit breaker on moving limits.
		if curCfg.Risk.MaxWSDelaySeconds > 0 {
			if lastWS := hub.LastWSUpdate(); !lastWS.IsZero() && now.Sub(lastWS) > time.Duration(curCfg.Risk.MaxWSDelaySeconds)*time.Second {
				return
			}
		}
		if riskGate.IsCoolingDown(snap.Symbol, curCfg.Trading.Pin.CooldownSeconds, now) {
			return
		}
		if curCfg.Risk.DailyMaxLossUSDT > 0 {
			startOfDay := now.UTC().Truncate(24 * time.Hour)
			dailyPnL, _, _, _ := st.DailyRealizedPnL(startOfDay, string(curCfg.RunMode))
			if dailyPnL <= -curCfg.Risk.DailyMaxLossUSDT {
				return
			}
		}

		exec := activeExec()

		// 1. Daily Watchlist Tier2 moving limit SHORT (+AutoLimitRisePct% above current 1m open)
		if curCfg.Trading.DailyWatchlist.AutoLimitTier2Enabled && hasSymbol(curCfg.Trading.DailyWatchlist.Symbols, snap.Symbol) {
			if !exec.HasOpenSide(snap.Symbol, "SHORT") && exec.OpenCount() < curCfg.Risk.MaxOpenPositions {
				notional := curCfg.Trading.Pin.Tier2OrderUSDT
				if curCfg.Risk.MaxSingleOrderUSDT <= 0 || notional <= curCfg.Risk.MaxSingleOrderUSDT {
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
			if !exec.HasOpenSide("ETHUSDT", "SHORT") && exec.OpenCount() < curCfg.Risk.MaxOpenPositions {
				targetPx := snap.Current1m.Open + curCfg.Trading.ETH.ManualCloseRiseSpreadUSDT
				qty := curCfg.Trading.ETH.ManualCloseLimitQtyETH
				notional := qty * targetPx
				if curCfg.Risk.MaxSingleOrderUSDT <= 0 || notional <= curCfg.Risk.MaxSingleOrderUSDT {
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
			if !isMonitored(t.Symbol) && !paperExec.HasOpen(t.Symbol) {
				return
			}
			hub.UpdateTicker(t)
			paperExec.OnPriceTick(t.Symbol, t.LastPrice, cfgMgr.Get())
		},
		OnKline1m: func(symbol string, c market.Candle, eventTime time.Time) {
			snap := hub.UpdateKline1m(symbol, c, eventTime)
			curCfg := cfgMgr.Get()
			paperExec.OnPriceRange(symbol, snap.Price, c.High, c.Low, curCfg)

			syncMovingLimits(snap, curCfg)

			for _, sig := range pinEngine.Evaluate(snap, curCfg) {
				handleSignal(sig)
			}
			for _, sig := range volDropEngine.Evaluate(snap, curCfg, c.Closed) {
				handleSignal(sig)
			}
			for _, sig := range ethSpreadEngine.Evaluate(snap, curCfg) {
				handleSignal(sig)
			}
			for _, sig := range auxEngine.Evaluate(snap, curCfg, c.Closed) {
				handleSignal(sig)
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

	wsMgr.Run(ctx, symbols)
	log.Printf("[FOMO] shutdown complete")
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
	if k1d, err := client.GetKlines(ctx, sym, "1d", cfg.Exchange.Warmup1dLimit); err == nil {
		hub.Seed1d(sym, k1d)
	}
	if k30m, err := client.GetKlines(ctx, sym, "30m", cfg.Exchange.Warmup30mLimit); err == nil {
		hub.Seed30m(sym, k30m)
	}
	if k1m, err := client.GetKlines(ctx, sym, "1m", 300); err == nil {
		hub.Seed1m(sym, k1m)
	}
}
