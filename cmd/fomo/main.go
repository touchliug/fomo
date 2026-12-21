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
	riskGate := risk.NewGate()

	var notifier *notify.MultiNotifier
	paperExec, err := execution.NewPaperExecutor(st, func(rec execution.CloseReceipt) {
		if notifier != nil {
			notifier.Broadcast(ctx, execution.FormatCloseReceipt(rec))
		}
	})
	if err != nil {
		log.Fatalf("init paper executor failed: %v", err)
	}

	cmdRouter := notify.NewCommandRouter(cfgMgr, hub, paperExec, st)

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

	// Binance REST client
	restClient, err := binance.NewClient(cfg.Exchange.RESTBaseURL, cfg.Exchange.ProxyURL)
	if err != nil {
		log.Fatalf("init binance client failed: %v", err)
	}

	symbols, err := discoverSymbols(ctx, restClient, hub, cfg)
	if err != nil {
		log.Fatalf("discover binance symbols failed: %v", err)
	}
	log.Printf("[Market] discovered %d active USDT perpetuals to monitor", len(symbols))

	// Start HTTP REST API
	if cfg.API.Enabled {
		apiSrv := api.NewServer(cfg.API.ListenAddr, cfgMgr, hub, paperExec, st, cmdRouter)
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

	// Start background historical warmup (1d 20-day range, 30m resistance/support, 1m for 3m/10m)
	go warmupHistory(ctx, restClient, hub, symbols, cfg)

	notifier.Broadcast(ctx, fmt.Sprintf("🟢 FOMO 监控引擎已启动\n%s\n监控合约数: %d (历史K线后台预热中...)", cfg.SummaryLine(), len(symbols)))

	// Handle incoming WebSocket events
	handleSignal := func(sig strategy.Signal) {
		curCfg := cfgMgr.Get()
		action := "ALERT_ONLY"
		actionNote := ""

		if sig.Side == "BUY" || sig.Side == "SELL" {
			startOfDay := time.Now().UTC().Truncate(24 * time.Hour)
			dailyPnL, _, _, _ := st.DailyRealizedPnL(startOfDay, string(curCfg.RunMode))

			dec := riskGate.Check(sig, risk.Context{
				Cfg:             curCfg,
				OpenPositions:   paperExec.OpenCount(),
				HasOpenSymbol:   paperExec.HasOpen(sig.Symbol),
				DailyRealizedPL: dailyPnL,
				LastWSUpdate:    hub.LastWSUpdate(),
				Now:             time.Now(),
			})

			if dec.Allow {
				if curCfg.RunMode == config.ModePaper {
					pos, err := paperExec.OpenMarket(sig, dec.NotionalUSDT, curCfg)
					if err != nil {
						action = "PAUSED"
						actionNote = "模拟下单失败: " + err.Error()
					} else {
						riskGate.RecordOrder(sig.Symbol, time.Now())
						action = "ORDERED"
						actionNote = fmt.Sprintf("模拟盘已开仓 %s %.0fU (止损 %.1f%%)", pos.Side, pos.NotionalUSDT, curCfg.Trading.StopLossPct)
						notifier.Broadcast(ctx, execution.FormatOpenReceipt(pos))
					}
				} else if curCfg.RunMode == config.ModeLive {
					action = "PAUSED"
					actionNote = "LIVE 实盘执行将在第二阶段启用"
				}
			} else {
				action = "PAUSED"
				actionNote = dec.Reason
			}
		}

		detailRaw, _ := json.Marshal(sig)
		_, _ = st.InsertSignal(store.SignalRecord{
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
		})

		notifier.Broadcast(ctx, sig.FormatCard(actionNote))
	}

	wsMgr := binance.NewWSManager(cfg.Exchange.WSBaseURL, cfg.Exchange.ProxyURL, cfg.Exchange.MaxStreamsPerConn, binance.WSHandler{
		OnTicker: func(t market.Ticker24h) {
			hub.UpdateTicker(t)
			paperExec.OnPriceTick(t.Symbol, t.LastPrice, cfgMgr.Get())
		},
		OnKline1m: func(symbol string, c market.Candle, eventTime time.Time) {
			snap := hub.UpdateKline1m(symbol, c, eventTime)
			curCfg := cfgMgr.Get()
			paperExec.OnPriceTick(symbol, snap.Price, curCfg)

			for _, sig := range pinEngine.Evaluate(snap, curCfg) {
				handleSignal(sig)
			}
			for _, sig := range auxEngine.Evaluate(snap, curCfg, c.Closed) {
				handleSignal(sig)
			}
		},
	})

	wsMgr.Run(ctx, symbols)
	log.Printf("[FOMO] shutdown complete")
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
		hub.UpdateTicker(t)
		if forced[t.Symbol] || t.QuoteVolume >= cfg.Exchange.Min24hQuoteVolume {
			selected[t.Symbol] = true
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
	// Prioritize watchlist and major coins first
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
				if k1d, err := client.GetKlines(ctx, sym, "1d", cfg.Exchange.Warmup1dLimit); err == nil {
					hub.Seed1d(sym, k1d)
				}
				if k30m, err := client.GetKlines(ctx, sym, "30m", cfg.Exchange.Warmup30mLimit); err == nil {
					hub.Seed30m(sym, k30m)
				}
				if k1m, err := client.GetKlines(ctx, sym, "1m", 300); err == nil {
					hub.Seed1m(sym, k1m)
				}
				// Gentle pacing to stay well below Binance Futures IP weight limit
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
