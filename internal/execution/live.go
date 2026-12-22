package execution

import (
	"context"
	"fmt"
	"log"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fomo/internal/config"
	"fomo/internal/exchange/binance"
	"fomo/internal/market"
	"fomo/internal/store"
	"fomo/internal/strategy"
)

type orderFillAccum struct {
	realizedPnL float64
	commission  float64
	updatedAt   time.Time
}

// LiveExecutor executes real Binance USD-M Futures orders strictly in Hedge Mode (双向持仓).
type LiveExecutor struct {
	mu              sync.Mutex
	positions       map[string]*Position        // keyed by symbol:positionSide
	limitOrders     map[string]*LimitOrder      // keyed by symbol:strategy
	opening         map[string]bool            // in-flight open guard keyed by symbol:positionSide
	levApplied      map[string]int
	marginApplied   map[string]bool            // symbols already switched to ISOLATED margin
	protectedOrders map[string]bool            // idempotency guard by orderID/clientOrderID
	untrackedWarned map[string]bool            // reconcile alert dedup
	nakedStopWarned map[string]bool            // missing stop-loss alert dedup
	fillStats       map[string]*orderFillAccum // cumulative realized PnL & commission per orderID
	canceledAlgos   map[string]bool            // algoIDs intentionally canceled by us
	cfgProvider     func() config.Config
	client          *binance.TradeClient
	hub             *market.Hub
	store           *store.Store
	onClosed        func(CloseReceipt)
	onLimitFill     func(Position)
	onAlert         func(string)
	seq             atomic.Int64
}

func NewLiveExecutor(
	tc *binance.TradeClient,
	hub *market.Hub,
	st *store.Store,
	onClosed func(CloseReceipt),
	onLimitFill func(Position),
	onAlert func(string),
) (*LiveExecutor, error) {
	l := &LiveExecutor{
		positions:       make(map[string]*Position),
		limitOrders:     make(map[string]*LimitOrder),
		opening:         make(map[string]bool),
		levApplied:      make(map[string]int),
		marginApplied:   make(map[string]bool),
		protectedOrders: make(map[string]bool),
		untrackedWarned: make(map[string]bool),
		nakedStopWarned: make(map[string]bool),
		fillStats:       make(map[string]*orderFillAccum),
		canceledAlgos:   make(map[string]bool),
		client:          tc,
		hub:             hub,
		store:           st,
		onClosed:        onClosed,
		onLimitFill:     onLimitFill,
		onAlert:         onAlert,
	}
	if st != nil {
		open, err := st.OpenOrders("live")
		if err != nil {
			return nil, err
		}
		for _, o := range open {
			ps := o.PositionSide
			if ps == "" {
				ps = PositionSideForOrderSide(o.Side)
			}
			l.positions[posKey(o.Symbol, ps)] = &Position{
				OrderID:               o.OrderID,
				Mode:                  "live",
				Symbol:                o.Symbol,
				Strategy:              o.Strategy,
				Side:                  o.Side,
				PositionSide:          ps,
				StopOrderID:           o.StopOrderID,
				TPOrderID:             o.TPOrderID,
				TrailingOrderID:       o.TrailingOrderID,
				ManualClose:           o.ManualClose,
				EntryPrice:            o.EntryPrice,
				Quantity:              o.Quantity,
				NotionalUSDT:          o.NotionalUSDT,
				StopLoss:              o.StopLoss,
				TakeProfit:            o.TakeProfit,
				StopLossPct:           o.StopLossPct,
				TakeProfitPct:         o.TakeProfitPct,
				TrailingPct:           o.TrailingPct,
				TrailingActivationPct: o.TrailingActivationPct,
				BestPrice:             o.BestPrice,
				EntryFeeUSDT:          o.FeeUSDT,
				OpenedAt:              o.OpenedAt,
			}
		}
	}
	return l, nil
}

func (l *LiveExecutor) Mode() string { return "live" }

// SetConfigProvider injects a live runtime config getter so cancel/protection paths use current settings.
func (l *LiveExecutor) SetConfigProvider(fn func() config.Config) {
	l.mu.Lock()
	l.cfgProvider = fn
	l.mu.Unlock()
}

func (l *LiveExecutor) currentConfig() config.Config {
	l.mu.Lock()
	fn := l.cfgProvider
	l.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return config.DefaultConfig()
}

// SyncOnStartup aligns server clock, verifies Hedge Mode, recovers resting FOMO limit orders, and reconciles positions.
func (l *LiveExecutor) SyncOnStartup(ctx context.Context) error {
	if !l.IsConfigured() {
		return nil
	}
	if _, _, err := l.VerifyAccount(ctx); err != nil {
		return err
	}
	if orders, err := l.client.GetOpenOrders(ctx, ""); err == nil {
		recovered := 0
		l.mu.Lock()
		for _, o := range orders {
			if o.Type != "LIMIT" || !strings.HasPrefix(o.ClientOrderID, "FOMO-L-") {
				continue
			}
			strat := "DAILY_LIMIT_TIER2"
			manual := false
			if o.Symbol == "ETHUSDT" {
				strat = "ETH_MANUAL_LIMIT"
				manual = true
			}
			key := limitKey(o.Symbol, strat)
			if _, exists := l.limitOrders[key]; !exists {
				px := o.AvgPriceFloat()
				qty, _ := strconv.ParseFloat(o.OrigQty, 64)
				l.limitOrders[key] = &LimitOrder{
					ClientOrderID: o.ClientOrderID,
					OrderID:       strconv.FormatInt(o.OrderID, 10),
					Mode:          "live",
					Symbol:        o.Symbol,
					Strategy:      strat,
					Side:          o.Side,
					PositionSide:  o.PositionSide,
					Price:         px,
					Quantity:      qty,
					NotionalUSDT:  px * qty,
					ManualClose:   manual,
					UpdatedAt:     time.Now().UTC(),
				}
				recovered++
			}
		}
		l.mu.Unlock()
		if recovered > 0 {
			log.Printf("[Live Startup] recovered %d resting FOMO limit order(s) from Binance", recovered)
		}
	} else {
		log.Printf("[Live Startup] GetOpenOrders warning: %v", err)
	}
	return l.Reconcile(ctx)
}

func (l *LiveExecutor) IsConfigured() bool {
	return l != nil && l.client != nil && l.client.HasCredentials()
}

// VerifyAccount validates API credentials, syncs server clock, confirms Hedge Mode, and returns USDT balance.
func (l *LiveExecutor) VerifyAccount(ctx context.Context) (walletUSDT, availUSDT float64, err error) {
	if !l.IsConfigured() {
		return 0, 0, fmt.Errorf("未配置 Binance API Key / Secret (请在 config.yaml 或环境变量 BINANCE_API_KEY / BINANCE_API_SECRET 中设置)")
	}
	if err := l.client.SyncTime(ctx); err != nil {
		return 0, 0, fmt.Errorf("同步 Binance 服务器时间失败: %w", err)
	}
	dual, err := l.client.CheckHedgeMode(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("检查账户持仓模式失败: %w", err)
	}
	if !dual {
		return 0, 0, fmt.Errorf("账户当前为单向持仓，请先在 Binance 合约设置中切换为「双向持仓 (Hedge Mode)」")
	}
	return l.client.GetUSDTBalance(ctx)
}

func (l *LiveExecutor) OpenCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.positions)
}

func (l *LiveExecutor) CountBySide(posSide string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, p := range l.positions {
		if p.PositionSide == posSide {
			n++
		}
	}
	return n
}

func (l *LiveExecutor) HasOpen(symbol string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, longOK := l.positions[posKey(symbol, "LONG")]
	_, shortOK := l.positions[posKey(symbol, "SHORT")]
	return longOK || shortOK
}

func (l *LiveExecutor) HasOpenSide(symbol, posSide string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.positions[posKey(symbol, posSide)]
	return ok
}

func (l *LiveExecutor) HasLimit(symbol, strategyName string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.limitOrders[limitKey(symbol, strategyName)]
	return ok
}

func (l *LiveExecutor) Positions() []Position {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Position, 0, len(l.positions))
	for _, p := range l.positions {
		out = append(out, *p)
	}
	return out
}

func (l *LiveExecutor) OpenLimitOrders() []LimitOrder {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]LimitOrder, 0, len(l.limitOrders))
	for _, lo := range l.limitOrders {
		out = append(out, *lo)
	}
	return out
}

func (l *LiveExecutor) ensureLeverage(ctx context.Context, symbol string, leverage int) {
	// Always enforce ISOLATED margin first so a flash crash cannot liquidate the entire cross-margin wallet.
	l.mu.Lock()
	marginSet := l.marginApplied[symbol]
	applied := l.levApplied[symbol]
	l.mu.Unlock()

	if !marginSet {
		if err := l.client.SetMarginType(ctx, symbol, "ISOLATED"); err != nil {
			log.Printf("[Live] SetMarginType %s ISOLATED warning: %v", symbol, err)
		} else {
			l.mu.Lock()
			l.marginApplied[symbol] = true
			l.mu.Unlock()
		}
	}

	if leverage <= 0 || applied == leverage {
		return
	}
	if err := l.client.SetLeverage(ctx, symbol, leverage); err != nil {
		log.Printf("[Live] SetLeverage %s %dx warning: %v", symbol, leverage, err)
		return
	}
	l.mu.Lock()
	l.levApplied[symbol] = leverage
	l.mu.Unlock()
}

// OpenMarket places a Hedge Mode MARKET order and immediately attaches an atomic STOP_MARKET stop-loss.
// If stop-loss placement fails after 3 retries, it immediately closes the position at market to prevent naked exposure.
func (l *LiveExecutor) OpenMarket(ctx context.Context, sig strategy.Signal, notionalUSDT float64, cfg config.Config) (Position, error) {
	if !l.IsConfigured() {
		return Position{}, fmt.Errorf("binance live client not configured")
	}
	if sig.Price <= 0 || notionalUSDT <= 0 {
		return Position{}, fmt.Errorf("invalid price or notional")
	}
	flt, ok := l.hub.Filter(sig.Symbol)
	if !ok {
		return Position{}, fmt.Errorf("missing exchangeInfo filter for %s", sig.Symbol)
	}
	qty, qtyStr, err := binance.FormatQuantity(notionalUSDT, sig.Price, flt)
	if err != nil {
		return Position{}, fmt.Errorf("precision check failed: %w", err)
	}

	ps := PositionSideForOrderSide(sig.Side)
	key := posKey(sig.Symbol, ps)
	l.mu.Lock()
	if _, exists := l.positions[key]; exists || l.opening[key] {
		l.mu.Unlock()
		return Position{}, fmt.Errorf("live position already open or opening for %s (%s)", sig.Symbol, ps)
	}
	l.opening[key] = true
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		delete(l.opening, key)
		l.mu.Unlock()
	}()

	l.ensureLeverage(ctx, sig.Symbol, cfg.Trading.DefaultLeverage)

	clientID := fmt.Sprintf("FOMO-M-%d-%d", time.Now().UnixMilli(), l.seq.Add(1))
	resp, err := l.client.PlaceOrder(ctx, binance.OrderParams{
		Symbol:           sig.Symbol,
		Side:             sig.Side,
		PositionSide:     ps,
		Type:             "MARKET",
		Quantity:         qtyStr,
		NewClientOrderID: clientID,
		NewOrderRespType: "RESULT",
	})
	if err != nil {
		// On unknown/network error, query by clientOrderId once to ensure we don't leave an untracked fill.
		if qResp, qErr := l.client.QueryOrder(ctx, sig.Symbol, 0, clientID); qErr == nil && qResp.ExecutedQtyFloat() > 0 {
			resp = qResp
		} else {
			return Position{}, err
		}
	}

	fillPx := resp.AvgPriceFloat()
	if fillPx <= 0 {
		fillPx = sig.Price
	}
	fillQty := resp.ExecutedQtyFloat()
	if fillQty <= 0 {
		fillQty = qty
	}

	return l.registerFilledAndProtect(ctx, sig.Symbol, string(sig.Type), sig.Side, ps, strconv.FormatInt(resp.OrderID, 10), fillPx, fillQty, sig.ManualClose, false, cfg)
}

func (l *LiveExecutor) registerFilledAndProtect(
	ctx context.Context,
	symbol, strategyName, side, ps, orderID string,
	fillPx, fillQty float64,
	manualClose bool,
	isMaker bool,
	cfg config.Config,
) (Position, error) {
	key := posKey(symbol, ps)

	// Idempotency guard: prevent duplicate protection when both REST (-2011 QueryOrder) and UDS report the same fill.
	l.mu.Lock()
	if orderID != "" && l.protectedOrders[orderID] {
		if cur, ok := l.positions[key]; ok {
			cp := *cur
			l.mu.Unlock()
			return cp, nil
		}
		l.mu.Unlock()
		return Position{}, fmt.Errorf("order %s already processed", orderID)
	}
	if orderID != "" {
		if len(l.protectedOrders) > 2048 {
			l.protectedOrders = make(map[string]bool)
		}
		l.protectedOrders[orderID] = true
	}

	flt, _ := l.hub.Filter(symbol)
	slPct := cfg.Trading.StopLossPct / 100.0
	rawSL := fillPx * (1.0 + slPct)
	if ps == "LONG" {
		rawSL = fillPx * (1.0 - slPct)
	}
	slPx, slStr, err := binance.FormatPrice(rawSL, flt)
	if err != nil {
		slPx = rawSL
		slStr = fmt.Sprintf("%.6f", rawSL)
	}
	_, qtyStr, err := binance.FormatRawQuantity(fillQty, fillPx, flt)
	if err != nil {
		qtyStr = strconv.FormatFloat(fillQty, 'f', 4, 64)
	}

	tpPct := cfg.Trading.TakeProfitPct
	trailPct := cfg.Trading.TrailingStopPct
	trailActPct := cfg.Trading.TrailingActivationPct
	if manualClose {
		tpPct = 0
		trailPct = 0
		trailActPct = 0
	}
	var tpPx float64
	var tpStr string
	if tpPct > 0 {
		rawTP := fillPx * (1.0 - tpPct/100.0)
		if ps == "LONG" {
			rawTP = fillPx * (1.0 + tpPct/100.0)
		}
		if fPx, fStr, fErr := binance.FormatPrice(rawTP, flt); fErr == nil {
			tpPx = fPx
			tpStr = fStr
		}
	}

	notional := fillPx * fillQty
	feeRate := 0.0004
	if isMaker {
		feeRate = 0.0002
	}
	entryFee := notional * feeRate
	if orderID != "" {
		if acc, ok := l.fillStats[orderID]; ok && acc.commission > 0 {
			entryFee = acc.commission
		}
	}

	// Pre-register position BEFORE placing STOP_MARKET so an instantaneous UDS stop fill is never missed.
	now := time.Now().UTC()
	pos := &Position{
		OrderID:               orderID,
		Mode:                  "live",
		Symbol:                symbol,
		Strategy:              strategyName,
		Side:                  side,
		PositionSide:          ps,
		ManualClose:           manualClose,
		EntryPrice:            fillPx,
		Quantity:              fillQty,
		NotionalUSDT:          notional,
		StopLoss:              slPx,
		TakeProfit:            tpPx,
		StopLossPct:           cfg.Trading.StopLossPct,
		TakeProfitPct:         tpPct,
		TrailingPct:           trailPct,
		TrailingActivationPct: trailActPct,
		BestPrice:             fillPx,
		EntryFeeUSDT:          entryFee,
		OpenedAt:              now,
	}
	l.positions[key] = pos
	l.mu.Unlock()

	closeSide := CloseOrderSideForPosition(ps)
	var stopOrderID string
	var stopErr error
	backoff := []time.Duration{200 * time.Millisecond, 500 * time.Millisecond, 1000 * time.Millisecond}
	for attempt := 0; attempt < 3; attempt++ {
		stopCID := fmt.Sprintf("FOMO-SL-%d-%d", time.Now().UnixMilli(), l.seq.Add(1))
		sResp, err := l.client.PlaceAlgoOrder(ctx, binance.AlgoOrderParams{
			Symbol:       symbol,
			Side:         closeSide,
			PositionSide: ps,
			Type:         "STOP_MARKET",
			Quantity:     qtyStr,
			TriggerPrice: slStr,
			WorkingType:  "CONTRACT_PRICE",
			ClientAlgoID: stopCID,
		})
		if err == nil {
			stopOrderID = strconv.FormatInt(sResp.AlgoID, 10)
			stopErr = nil
			break
		}
		stopErr = err
		// -2021 ("Order would immediately trigger") means price ALREADY breached stop-loss:
		// abort retries immediately and emergency close with zero delay!
		if strings.Contains(err.Error(), "-2021") {
			break
		}
		time.Sleep(backoff[attempt])
	}

	if stopErr != nil {
		// Remove pre-registered position and immediately close at market (naked position protection).
		l.mu.Lock()
		if cur, ok := l.positions[key]; ok && cur.OrderID == orderID {
			delete(l.positions, key)
		}
		l.mu.Unlock()

		log.Printf("[Live] CRITICAL: stop-loss placement failed for %s (%s): %v -> emergency closing!", symbol, ps, stopErr)
		var closeResp binance.OrderResponse
		var closeErr error
		for emgTry := 0; emgTry < 2; emgTry++ {
			closeResp, closeErr = l.client.PlaceOrder(ctx, binance.OrderParams{
				Symbol:           symbol,
				Side:             closeSide,
				PositionSide:     ps,
				Type:             "MARKET",
				Quantity:         qtyStr,
				NewClientOrderID: fmt.Sprintf("FOMO-EMG-%d-%d", time.Now().UnixMilli(), l.seq.Add(1)),
				NewOrderRespType: "RESULT",
			})
			if closeErr == nil {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if closeErr == nil {
			// Record emergency close in SQLite and fire onClosed so DailyMaxLoss & consecutive-loss risk gates count it!
			closePx := closeResp.AvgPriceFloat()
			if closePx <= 0 {
				closePx = fillPx
			}
			gross := (closePx - pos.EntryPrice) * pos.Quantity
			if pos.PositionSide == "SHORT" {
				gross = (pos.EntryPrice - closePx) * pos.Quantity
			}
			exitFee := (closePx * pos.Quantity) * 0.0004
			totalFee := pos.EntryFeeUSDT + exitFee
			netPnL := gross - totalFee
			closedAt := time.Now().UTC()
			reason := "裸奔保护紧急强平"
			if l.store != nil {
				_ = l.store.InsertOrder(store.OrderRecord{
					OrderID:      pos.OrderID,
					Mode:         "live",
					Symbol:       pos.Symbol,
					Strategy:     pos.Strategy,
					Side:         pos.Side,
					PositionSide: pos.PositionSide,
					ManualClose:  pos.ManualClose,
					EntryPrice:   pos.EntryPrice,
					Quantity:     pos.Quantity,
					NotionalUSDT: pos.NotionalUSDT,
					StopLoss:     pos.StopLoss,
					StopLossPct:  pos.StopLossPct,
					BestPrice:    pos.BestPrice,
					Status:       "OPEN",
					FeeUSDT:      pos.EntryFeeUSDT,
					OpenedAt:     pos.OpenedAt,
				})
				_ = l.store.CloseOrder(pos.OrderID, closePx, reason, netPnL, totalFee, closedAt)
			}
			if l.onClosed != nil {
				l.onClosed(CloseReceipt{
					Position:    *pos,
					ClosePrice:  closePx,
					Reason:      reason,
					RealizedPnL: netPnL,
					TotalFee:    totalFee,
					ClosedAt:    closedAt,
				})
			}
		}
		if l.onAlert != nil {
			l.onAlert(fmt.Sprintf("🚨 [最高级别告警 · 裸奔保护]\n%s (%s) 挂止损单失败: %v\n已触发紧急市价强平 (err=%v)", symbol, ps, stopErr, closeErr))
		}
		return Position{}, fmt.Errorf("stop-loss failed (%v), emergency close triggered (err=%v)", stopErr, closeErr)
	}

	// Best-effort attach optional TAKE_PROFIT_MARKET and/or TRAILING_STOP_MARKET via Algo Order API.
	var tpOrderID string
	if !manualClose && tpStr != "" {
		tpCID := fmt.Sprintf("FOMO-TP-%d-%d", time.Now().UnixMilli(), l.seq.Add(1))
		if tpResp, err := l.client.PlaceAlgoOrder(ctx, binance.AlgoOrderParams{
			Symbol:       symbol,
			Side:         closeSide,
			PositionSide: ps,
			Type:         "TAKE_PROFIT_MARKET",
			Quantity:     qtyStr,
			TriggerPrice: tpStr,
			WorkingType:  "CONTRACT_PRICE",
			ClientAlgoID: tpCID,
		}); err == nil {
			tpOrderID = strconv.FormatInt(tpResp.AlgoID, 10)
		} else {
			log.Printf("[Live] optional TAKE_PROFIT_MARKET failed for %s (%s): %v", symbol, ps, err)
		}
	}

	var trailingOrderID string
	if !manualClose && trailPct > 0 {
		cbRate := math.Max(0.1, math.Min(10.0, trailPct))
		var actStr string
		if trailActPct > 0 {
			rawAct := fillPx * (1.0 - trailActPct/100.0)
			if ps == "LONG" {
				rawAct = fillPx * (1.0 + trailActPct/100.0)
			}
			if _, fStr, fErr := binance.FormatPrice(rawAct, flt); fErr == nil {
				actStr = fStr
			}
		}
		trCID := fmt.Sprintf("FOMO-TR-%d-%d", time.Now().UnixMilli(), l.seq.Add(1))
		if trResp, err := l.client.PlaceAlgoOrder(ctx, binance.AlgoOrderParams{
			Symbol:        symbol,
			Side:          closeSide,
			PositionSide:  ps,
			Type:          "TRAILING_STOP_MARKET",
			Quantity:      qtyStr,
			ActivatePrice: actStr,
			CallbackRate:  strconv.FormatFloat(cbRate, 'f', 1, 64),
			WorkingType:   "CONTRACT_PRICE",
			ClientAlgoID:  trCID,
		}); err == nil {
			trailingOrderID = strconv.FormatInt(trResp.AlgoID, 10)
		} else {
			log.Printf("[Live] optional TRAILING_STOP_MARKET failed for %s (%s): %v", symbol, ps, err)
		}
	}

	l.mu.Lock()
	if cur, ok := l.positions[key]; ok && cur.OrderID == orderID {
		cur.StopOrderID = stopOrderID
		cur.TPOrderID = tpOrderID
		cur.TrailingOrderID = trailingOrderID
	}
	pos.StopOrderID = stopOrderID
	pos.TPOrderID = tpOrderID
	pos.TrailingOrderID = trailingOrderID
	l.mu.Unlock()

	if l.store != nil {
		if err := l.store.InsertOrder(store.OrderRecord{
			OrderID:               pos.OrderID,
			Mode:                  "live",
			Symbol:                pos.Symbol,
			Strategy:              pos.Strategy,
			Side:                  pos.Side,
			PositionSide:          pos.PositionSide,
			StopOrderID:           pos.StopOrderID,
			TPOrderID:             pos.TPOrderID,
			TrailingOrderID:       pos.TrailingOrderID,
			ManualClose:           pos.ManualClose,
			EntryPrice:            pos.EntryPrice,
			Quantity:              pos.Quantity,
			NotionalUSDT:          pos.NotionalUSDT,
			StopLoss:              pos.StopLoss,
			TakeProfit:            pos.TakeProfit,
			StopLossPct:           pos.StopLossPct,
			TakeProfitPct:         pos.TakeProfitPct,
			TrailingPct:           pos.TrailingPct,
			TrailingActivationPct: pos.TrailingActivationPct,
			BestPrice:             pos.BestPrice,
			Status:                "OPEN",
			FeeUSDT:               pos.EntryFeeUSDT,
			OpenedAt:              pos.OpenedAt,
		}); err != nil {
			log.Printf("[Live] persist order warning (%s): %v", pos.OrderID, err)
		}
	}
	return *pos, nil
}

func (l *LiveExecutor) cancelProtectiveOrders(ctx context.Context, pos Position, skipID string) {
	ids := []string{pos.StopOrderID, pos.TPOrderID, pos.TrailingOrderID}
	for _, idStr := range ids {
		if idStr == "" || idStr == skipID {
			continue
		}
		l.mu.Lock()
		if len(l.canceledAlgos) > 2048 {
			l.canceledAlgos = make(map[string]bool)
		}
		l.canceledAlgos[idStr] = true
		l.mu.Unlock()
		if aid, err := strconv.ParseInt(idStr, 10, 64); err == nil && aid > 0 {
			if err := l.client.CancelAlgoOrder(ctx, pos.Symbol, aid, ""); err != nil && !strings.Contains(err.Error(), "-2011") {
				log.Printf("[Live] cancel algo order %s (%s) warning: %v", idStr, pos.Symbol, err)
			}
		}
	}
}

// UpsertLimitOrder places or refreshes a resting Hedge Mode LIMIT order (e.g. Daily +15% / ETH +25U).
func (l *LiveExecutor) UpsertLimitOrder(ctx context.Context, req LimitOrder, cfg config.Config) (LimitOrder, error) {
	if !l.IsConfigured() {
		return LimitOrder{}, fmt.Errorf("binance live client not configured")
	}
	flt, ok := l.hub.Filter(req.Symbol)
	if !ok {
		return LimitOrder{}, fmt.Errorf("missing filter for %s", req.Symbol)
	}
	px, pxStr, err := binance.FormatPrice(req.Price, flt)
	if err != nil {
		return LimitOrder{}, err
	}
	var qty float64
	var qtyStr string
	if req.Quantity > 0 {
		qty, qtyStr, err = binance.FormatRawQuantity(req.Quantity, px, flt)
	} else {
		qty, qtyStr, err = binance.FormatQuantity(req.NotionalUSDT, px, flt)
	}
	if err != nil {
		return LimitOrder{}, err
	}

	ps := req.PositionSide
	if ps == "" {
		ps = PositionSideForOrderSide(req.Side)
	}
	key := limitKey(req.Symbol, req.Strategy)

	l.mu.Lock()
	var existing *LimitOrder
	if cur, ok := l.limitOrders[key]; ok {
		cp := *cur
		existing = &cp
	}
	l.mu.Unlock()

	if existing != nil {
		if math.Abs(px-existing.Price)/existing.Price < 0.002 && math.Abs(qty-existing.Quantity)/existing.Quantity < 0.01 {
			return *existing, nil
		}
		oid, _ := strconv.ParseInt(existing.OrderID, 10, 64)
		cancelResp, cancelErr := l.client.CancelOrder(ctx, existing.Symbol, oid, existing.ClientOrderID)
		if cancelErr == nil && cancelResp.ExecutedQtyFloat() > 0 {
			// Critically handle partial fill on HTTP 200 cancel response (never leave partially filled position unprotected!).
			l.mu.Lock()
			delete(l.limitOrders, key)
			l.mu.Unlock()
			fillPx := cancelResp.AvgPriceFloat()
			if fillPx <= 0 {
				fillPx = existing.Price
			}
			fillID := strconv.FormatInt(cancelResp.OrderID, 10)
			if fillID == "0" {
				fillID = existing.OrderID
			}
			pos, protErr := l.registerFilledAndProtect(ctx, existing.Symbol, existing.Strategy, existing.Side, existing.PositionSide, fillID, fillPx, cancelResp.ExecutedQtyFloat(), existing.ManualClose, true, cfg)
			if protErr == nil && l.onLimitFill != nil {
				l.onLimitFill(pos)
			}
			return LimitOrder{}, fmt.Errorf("old limit order %s partially filled on cancel (protected)", fillID)
		}
		if cancelErr != nil {
			// Check whether the old order already filled before cancel (-2011 or race) -> protect immediately!
			qResp, qErr := l.client.QueryOrder(ctx, existing.Symbol, oid, existing.ClientOrderID)
			if qErr == nil && qResp.ExecutedQtyFloat() > 0 {
				l.mu.Lock()
				delete(l.limitOrders, key)
				l.mu.Unlock()
				fillPx := qResp.AvgPriceFloat()
				if fillPx <= 0 {
					fillPx = existing.Price
				}
				fillID := strconv.FormatInt(qResp.OrderID, 10)
				pos, protErr := l.registerFilledAndProtect(ctx, existing.Symbol, existing.Strategy, existing.Side, existing.PositionSide, fillID, fillPx, qResp.ExecutedQtyFloat(), existing.ManualClose, true, cfg)
				if protErr == nil && l.onLimitFill != nil {
					l.onLimitFill(pos)
				}
				return LimitOrder{}, fmt.Errorf("old limit order %s filled before cancel (protected)", fillID)
			}
			if !strings.Contains(cancelErr.Error(), "-2011") {
				return LimitOrder{}, fmt.Errorf("cancel old limit %s: %w", existing.OrderID, cancelErr)
			}
		}
		l.mu.Lock()
		delete(l.limitOrders, key)
		l.mu.Unlock()
	}

	l.ensureLeverage(ctx, req.Symbol, cfg.Trading.DefaultLeverage)
	cid := fmt.Sprintf("FOMO-L-%d-%d", time.Now().UnixMilli(), l.seq.Add(1))

	// Pre-register placeholder by ClientOrderID BEFORE PlaceOrder so an instant UDS fill is never missed.
	placeholder := &LimitOrder{
		ClientOrderID: cid,
		Mode:          "live",
		Symbol:        req.Symbol,
		Strategy:      req.Strategy,
		Side:          req.Side,
		PositionSide:  ps,
		Price:         px,
		Quantity:      qty,
		NotionalUSDT:  px * qty,
		ManualClose:   req.ManualClose,
		UpdatedAt:     time.Now().UTC(),
	}
	l.mu.Lock()
	l.limitOrders[key] = placeholder
	l.mu.Unlock()

	resp, err := l.client.PlaceOrder(ctx, binance.OrderParams{
		Symbol:           req.Symbol,
		Side:             req.Side,
		PositionSide:     ps,
		Type:             "LIMIT",
		TimeInForce:      "GTX",
		Price:            pxStr,
		Quantity:         qtyStr,
		NewClientOrderID: cid,
	})
	if err != nil {
		l.mu.Lock()
		if cur, ok := l.limitOrders[key]; ok && cur.ClientOrderID == cid {
			delete(l.limitOrders, key)
		}
		l.mu.Unlock()
		return LimitOrder{}, err
	}

	oidStr := strconv.FormatInt(resp.OrderID, 10)
	l.mu.Lock()
	if cur, ok := l.limitOrders[key]; ok && cur.ClientOrderID == cid {
		cur.OrderID = oidStr
		cur.UpdatedAt = time.Now().UTC()
		cp := *cur
		l.mu.Unlock()
		return cp, nil
	}
	l.mu.Unlock()
	placeholder.OrderID = oidStr
	return *placeholder, nil
}

func (l *LiveExecutor) CancelLimitOrder(ctx context.Context, symbol, strategyName string) error {
	l.mu.Lock()
	var targets []*LimitOrder
	for k, lo := range l.limitOrders {
		if lo.Symbol == symbol && (strategyName == "" || lo.Strategy == strategyName) {
			cp := *lo
			targets = append(targets, &cp)
			delete(l.limitOrders, k)
		}
	}
	l.mu.Unlock()

	var firstErr error
	for _, lo := range targets {
		oid, _ := strconv.ParseInt(lo.OrderID, 10, 64)
		if oid <= 0 && lo.ClientOrderID == "" {
			continue
		}
		cancelResp, err := l.client.CancelOrder(ctx, lo.Symbol, oid, lo.ClientOrderID)
		if err == nil && cancelResp.ExecutedQtyFloat() > 0 {
			fillPx := cancelResp.AvgPriceFloat()
			if fillPx <= 0 {
				fillPx = lo.Price
			}
			fillID := strconv.FormatInt(cancelResp.OrderID, 10)
			if fillID == "0" {
				fillID = lo.OrderID
			}
			if pos, protErr := l.registerFilledAndProtect(ctx, lo.Symbol, lo.Strategy, lo.Side, lo.PositionSide, fillID, fillPx, cancelResp.ExecutedQtyFloat(), lo.ManualClose, true, l.currentConfig()); protErr == nil && l.onLimitFill != nil {
				l.onLimitFill(pos)
			}
			continue
		}
		if err != nil && !strings.Contains(err.Error(), "-2011") {
			// Restore order to local map so it doesn't become an untracked orphan on Binance.
			l.mu.Lock()
			l.limitOrders[limitKey(lo.Symbol, lo.Strategy)] = lo
			l.mu.Unlock()
			log.Printf("[Live] CancelLimitOrder %s (%s) failed: %v", lo.Symbol, lo.OrderID, err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (l *LiveExecutor) CancelAllLimits(ctx context.Context) int {
	l.mu.Lock()
	targets := make([]*LimitOrder, 0, len(l.limitOrders))
	for k, lo := range l.limitOrders {
		cp := *lo
		targets = append(targets, &cp)
		delete(l.limitOrders, k)
	}
	l.mu.Unlock()

	canceled := 0
	for _, lo := range targets {
		oid, _ := strconv.ParseInt(lo.OrderID, 10, 64)
		if oid <= 0 && lo.ClientOrderID == "" {
			canceled++
			continue
		}
		cancelResp, err := l.client.CancelOrder(ctx, lo.Symbol, oid, lo.ClientOrderID)
		if err == nil && cancelResp.ExecutedQtyFloat() > 0 {
			fillPx := cancelResp.AvgPriceFloat()
			if fillPx <= 0 {
				fillPx = lo.Price
			}
			fillID := strconv.FormatInt(cancelResp.OrderID, 10)
			if fillID == "0" {
				fillID = lo.OrderID
			}
			if pos, protErr := l.registerFilledAndProtect(ctx, lo.Symbol, lo.Strategy, lo.Side, lo.PositionSide, fillID, fillPx, cancelResp.ExecutedQtyFloat(), lo.ManualClose, true, l.currentConfig()); protErr == nil && l.onLimitFill != nil {
				l.onLimitFill(pos)
			}
			canceled++
			continue
		}
		if err != nil && !strings.Contains(err.Error(), "-2011") {
			l.mu.Lock()
			l.limitOrders[limitKey(lo.Symbol, lo.Strategy)] = lo
			l.mu.Unlock()
			log.Printf("[Live] CancelAllLimits %s (%s) failed: %v", lo.Symbol, lo.OrderID, err)
			continue
		}
		canceled++
	}
	return canceled
}

func (l *LiveExecutor) CloseSymbol(ctx context.Context, symbol string, _ float64, reason string, _ config.Config) ([]CloseReceipt, error) {
	l.mu.Lock()
	var targets []Position
	for _, ps := range []string{"SHORT", "LONG"} {
		k := posKey(symbol, ps)
		if pos, ok := l.positions[k]; ok {
			targets = append(targets, *pos)
			delete(l.positions, k)
		}
	}
	l.mu.Unlock()
	if len(targets) == 0 {
		return nil, fmt.Errorf("未找到 %s 的实盘持仓", symbol)
	}
	var out []CloseReceipt
	for _, pos := range targets {
		rec, err := l.closePosition(ctx, pos, reason)
		if err != nil {
			// Put back in map if market close failed so it stays tracked.
			l.mu.Lock()
			l.positions[posKey(pos.Symbol, pos.PositionSide)] = &pos
			l.mu.Unlock()
			return out, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func (l *LiveExecutor) CloseAll(ctx context.Context, _ func(string) (float64, bool), reason string, _ config.Config) []CloseReceipt {
	l.mu.Lock()
	var targets []Position
	for k, pos := range l.positions {
		targets = append(targets, *pos)
		delete(l.positions, k)
	}
	l.mu.Unlock()

	var out []CloseReceipt
	for _, pos := range targets {
		rec, err := l.closePosition(ctx, pos, reason)
		if err != nil {
			log.Printf("[Live] CloseAll failed for %s (%s): %v", pos.Symbol, pos.PositionSide, err)
			l.mu.Lock()
			l.positions[posKey(pos.Symbol, pos.PositionSide)] = &pos
			l.mu.Unlock()
			continue
		}
		out = append(out, rec)
	}
	return out
}

func (l *LiveExecutor) closePosition(ctx context.Context, pos Position, reason string) (CloseReceipt, error) {
	flt, _ := l.hub.Filter(pos.Symbol)
	_, qtyStr, err := binance.FormatRawQuantity(pos.Quantity, pos.EntryPrice, flt)
	if err != nil {
		qtyStr = strconv.FormatFloat(pos.Quantity, 'f', 4, 64)
	}
	closeSide := CloseOrderSideForPosition(pos.PositionSide)
	resp, err := l.client.PlaceOrder(ctx, binance.OrderParams{
		Symbol:           pos.Symbol,
		Side:             closeSide,
		PositionSide:     pos.PositionSide,
		Type:             "MARKET",
		Quantity:         qtyStr,
		NewClientOrderID: fmt.Sprintf("FOMO-CL-%d-%d", time.Now().UnixMilli(), l.seq.Add(1)),
		NewOrderRespType: "RESULT",
	})
	if err != nil {
		return CloseReceipt{}, err
	}
	l.cancelProtectiveOrders(ctx, pos, "")
	closePx := resp.AvgPriceFloat()
	if closePx <= 0 {
		closePx = pos.EntryPrice
	}
	gross := (closePx - pos.EntryPrice) * pos.Quantity
	if pos.PositionSide == "SHORT" {
		gross = (pos.EntryPrice - closePx) * pos.Quantity
	}
	exitFee := (closePx * pos.Quantity) * 0.0004
	totalFee := pos.EntryFeeUSDT + exitFee
	netPnL := gross - totalFee
	now := time.Now().UTC()
	if l.store != nil {
		if err := l.store.CloseOrder(pos.OrderID, closePx, reason, netPnL, totalFee, now); err != nil {
			log.Printf("[Live] close persist error (%s): %v", pos.OrderID, err)
		}
	}
	return CloseReceipt{
		Position:    pos,
		ClosePrice:  closePx,
		Reason:      reason,
		RealizedPnL: netPnL,
		TotalFee:    totalFee,
		ClosedAt:    now,
	}, nil
}

// HandleOrderTradeUpdate processes Binance User Data Stream ORDER_TRADE_UPDATE and ALGO_UPDATE events in real time.
func (l *LiveExecutor) HandleOrderTradeUpdate(ctx context.Context, ev binance.OrderTradeEvent, cfg config.Config) {
	// Handle ALGO_UPDATE events for protective STOP_MARKET / TP / TRAILING orders.
	if ev.EventType == "ALGO_UPDATE" {
		aidStr := strconv.FormatInt(ev.AlgoID, 10)
		if ev.OrderStatus == "CANCELED" || ev.OrderStatus == "REJECTED" || ev.OrderStatus == "EXPIRED" {
			l.mu.Lock()
			intentional := l.canceledAlgos[aidStr]
			delete(l.canceledAlgos, aidStr)
			pos, exists := l.positions[posKey(ev.Symbol, ev.PositionSide)]
			isStop := exists && pos.StopOrderID == aidStr
			l.mu.Unlock()
			if !intentional && isStop {
				log.Printf("[Live UDS] WARNING: protective stop algo %s for %s (%s) ended with status=%s!", aidStr, ev.Symbol, ev.PositionSide, ev.OrderStatus)
				if l.onAlert != nil {
					l.onAlert(fmt.Sprintf("🚨 [止损单异常提醒]\n%s (%s) 的硬止损条件单 (algoId=%s) 状态变为 %s，请立即检查交易所持仓止损！", ev.Symbol, ev.PositionSide, aidStr, ev.OrderStatus))
				}
			}
		}
		return
	}

	oidStr := strconv.FormatInt(ev.OrderID, 10)

	// Accumulate per-fill realized PnL & commission across partial fills so multi-fill trades sum accurately.
	if ev.OrderID > 0 && (ev.ExecType == "TRADE" || ev.OrderStatus == "PARTIALLY_FILLED" || ev.OrderStatus == "FILLED") {
		l.mu.Lock()
		if len(l.fillStats) > 1024 {
			cutoff := time.Now().Add(-time.Hour)
			for k, v := range l.fillStats {
				if v.updatedAt.Before(cutoff) {
					delete(l.fillStats, k)
				}
			}
		}
		acc := l.fillStats[oidStr]
		if acc == nil {
			acc = &orderFillAccum{}
			l.fillStats[oidStr] = acc
		}
		acc.realizedPnL += ev.RealizedPnL
		acc.commission += ev.Commission
		acc.updatedAt = time.Now()
		// Update entry fee if this is an already-registered opening order receiving its trade event.
		if pos, ok := l.positions[posKey(ev.Symbol, ev.PositionSide)]; ok && pos.OrderID == oidStr && acc.commission > 0 {
			pos.EntryFeeUSDT = acc.commission
		}
		l.mu.Unlock()
	}

	// Handle terminal CANCELED / EXPIRED limit orders — critically protect any partial fill (CumFilledQty > 0)!
	if ev.OrderStatus == "CANCELED" || ev.OrderStatus == "EXPIRED" {
		var matched *LimitOrder
		l.mu.Lock()
		for k, lo := range l.limitOrders {
			if (lo.OrderID != "" && lo.OrderID == oidStr) || (ev.ClientOrderID != "" && lo.ClientOrderID == ev.ClientOrderID) {
				cp := *lo
				matched = &cp
				delete(l.limitOrders, k)
				break
			}
		}
		l.mu.Unlock()

		if matched != nil && ev.CumFilledQty > 0 {
			fillPx := ev.AvgPrice
			if fillPx <= 0 {
				fillPx = ev.LastPrice
			}
			if fillPx <= 0 {
				fillPx = matched.Price
			}
			pos, err := l.registerFilledAndProtect(ctx, matched.Symbol, matched.Strategy, matched.Side, matched.PositionSide, oidStr, fillPx, ev.CumFilledQty, matched.ManualClose, true, cfg)
			if err != nil {
				log.Printf("[Live UDS] protect partially-filled canceled limit failed (%s): %v", matched.Symbol, err)
				return
			}
			if l.onLimitFill != nil {
				l.onLimitFill(pos)
			}
		}
		return
	}

	if ev.OrderStatus != "FILLED" {
		return
	}

	// 1. Check if a resting moving LIMIT order filled -> attach atomic stop-loss!
	var matchedLimit *LimitOrder
	l.mu.Lock()
	for k, lo := range l.limitOrders {
		if (lo.OrderID != "" && lo.OrderID == oidStr) || (ev.ClientOrderID != "" && lo.ClientOrderID == ev.ClientOrderID) {
			cp := *lo
			matchedLimit = &cp
			delete(l.limitOrders, k)
			break
		}
	}
	l.mu.Unlock()

	if matchedLimit != nil {
		fillPx := ev.AvgPrice
		if fillPx <= 0 {
			fillPx = ev.LastPrice
		}
		fillQty := ev.CumFilledQty
		if fillQty <= 0 {
			fillQty = matchedLimit.Quantity
		}
		pos, err := l.registerFilledAndProtect(ctx, matchedLimit.Symbol, matchedLimit.Strategy, matchedLimit.Side, matchedLimit.PositionSide, oidStr, fillPx, fillQty, matchedLimit.ManualClose, true, cfg)
		if err != nil {
			log.Printf("[Live UDS] protect filled limit failed (%s): %v", matchedLimit.Symbol, err)
			return
		}
		if l.onLimitFill != nil {
			l.onLimitFill(pos)
		}
		return
	}

	// 2. Check if an open position was closed by STOP_MARKET / TP / TRAILING or manually on Binance App.
	key := posKey(ev.Symbol, ev.PositionSide)
	l.mu.Lock()
	pos, exists := l.positions[key]
	if !exists {
		l.mu.Unlock()
		return
	}
	expectedCloseSide := CloseOrderSideForPosition(pos.PositionSide)
	if ev.Side != expectedCloseSide {
		l.mu.Unlock()
		return
	}
	cp := *pos
	delete(l.positions, key)
	var cumRP, cumComm float64
	if acc, ok := l.fillStats[oidStr]; ok {
		cumRP = acc.realizedPnL
		cumComm = acc.commission
		delete(l.fillStats, oidStr)
	} else {
		cumRP = ev.RealizedPnL
		cumComm = ev.Commission
	}
	l.mu.Unlock()

	// Cancel residual protective algo orders (SL/TP/Trailing) on Binance.
	l.cancelProtectiveOrders(ctx, cp, oidStr)

	orderKind := ev.OrigOrderType
	if orderKind == "" || orderKind == "MARKET" {
		orderKind = ev.OrderType
	}
	reason := "交易所同步平仓"
	switch orderKind {
	case "STOP_MARKET":
		reason = fmt.Sprintf("交易所触发 %.1f%% 止损单", cp.StopLossPct)
	case "TAKE_PROFIT_MARKET":
		reason = fmt.Sprintf("交易所触发 %.1f%% 止盈单", cp.TakeProfitPct)
	case "TRAILING_STOP_MARKET":
		reason = fmt.Sprintf("交易所触发 %.1f%% 移动止盈单", cp.TrailingPct)
	default:
		if !strings.HasPrefix(ev.ClientOrderID, "FOMO-") {
			reason = "交易所 App 手动平仓"
		}
	}
	closePx := ev.AvgPrice
	if closePx <= 0 {
		closePx = ev.LastPrice
	}
	totalFee := cp.EntryFeeUSDT + cumComm
	pnl := cumRP - totalFee
	now := ev.EventTime
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if l.store != nil {
		_ = l.store.CloseOrder(cp.OrderID, closePx, reason, pnl, totalFee, now)
	}
	if l.onClosed != nil {
		l.onClosed(CloseReceipt{
			Position:    cp,
			ClosePrice:  closePx,
			Reason:      reason,
			RealizedPnL: pnl,
			TotalFee:    totalFee,
			ClosedAt:    now,
		})
	}
}

// Reconcile syncs local tracked live positions with Binance /fapi/v2/positionRisk.
func (l *LiveExecutor) Reconcile(ctx context.Context) error {
	if !l.IsConfigured() {
		return nil
	}
	risks, err := l.client.GetPositionRisk(ctx)
	if err != nil {
		return err
	}
	activeOnExchange := make(map[string]binance.PositionRisk)
	for _, r := range risks {
		if math.Abs(r.AmtFloat()) > 0 {
			activeOnExchange[posKey(r.Symbol, r.PositionSide)] = r
		}
	}

	var stale []Position
	var untracked []binance.PositionRisk
	l.mu.Lock()
	for k, pos := range l.positions {
		if _, ok := activeOnExchange[k]; !ok {
			stale = append(stale, *pos)
			delete(l.positions, k)
		}
	}
	for k, r := range activeOnExchange {
		if _, tracked := l.positions[k]; !tracked && !l.untrackedWarned[k] {
			l.untrackedWarned[k] = true
			untracked = append(untracked, r)
		}
	}
	for k := range l.untrackedWarned {
		if _, ok := activeOnExchange[k]; !ok {
			delete(l.untrackedWarned, k)
		}
	}
	l.mu.Unlock()

	for _, pos := range stale {
		l.cancelProtectiveOrders(ctx, pos, "")
		if l.store != nil {
			_ = l.store.CloseOrder(pos.OrderID, pos.EntryPrice, "对账同步：交易所已无该仓位", 0, pos.EntryFeeUSDT, time.Now().UTC())
		}
		log.Printf("[Live Reconcile] cleared closed position %s (%s)", pos.Symbol, pos.PositionSide)
	}
	for _, r := range untracked {
		log.Printf("[Live Reconcile] WARNING: untracked exchange position %s (%s) amt=%s entry=%s", r.Symbol, r.PositionSide, r.PositionAmt, r.EntryPrice)
		if l.onAlert != nil {
			l.onAlert(fmt.Sprintf("⚠️ [实盘对账提醒]\n检测到交易所存在未在本系统登记的持仓：\n%s (%s) 数量=%s 均价=%s\n请确认是否手动在交易所管理止损。", r.Symbol, r.PositionSide, r.PositionAmt, r.EntryPrice))
		}
	}

	// Verify every tracked live position still has an active STOP_MARKET algo order on Binance.
	openPositions := l.Positions()
	if len(openPositions) > 0 {
		if algos, err := l.client.GetOpenAlgoOrders(ctx, ""); err == nil {
			activeAlgoIDs := make(map[string]bool, len(algos))
			for _, a := range algos {
				activeAlgoIDs[strconv.FormatInt(a.AlgoID, 10)] = true
			}
			var naked []Position
			l.mu.Lock()
			for _, p := range openPositions {
				k := posKey(p.Symbol, p.PositionSide)
				if p.StopOrderID == "" || !activeAlgoIDs[p.StopOrderID] {
					if !l.nakedStopWarned[k] {
						l.nakedStopWarned[k] = true
						naked = append(naked, p)
					}
				} else {
					delete(l.nakedStopWarned, k)
				}
			}
			l.mu.Unlock()
			for _, p := range naked {
				log.Printf("[Live Reconcile] CRITICAL: open position %s (%s) has no active stop algo %s on Binance!", p.Symbol, p.PositionSide, p.StopOrderID)
				if l.onAlert != nil {
					l.onAlert(fmt.Sprintf("🚨 [止损缺失告警]\n对账发现实盘持仓 %s (%s) 在交易所找不到活跃止损单 (stopId=%s)！\n请立即在 Binance 检查或手动补挂止损。", p.Symbol, p.PositionSide, p.StopOrderID))
				}
			}
		}
	}
	return nil
}
