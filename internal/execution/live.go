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

// LiveExecutor executes real Binance USD-M Futures orders strictly in Hedge Mode (双向持仓).
type LiveExecutor struct {
	mu              sync.Mutex
	positions       map[string]*Position   // keyed by symbol:positionSide
	limitOrders     map[string]*LimitOrder // keyed by symbol:strategy
	levApplied      map[string]int
	protectedOrders map[string]bool // idempotency guard by orderID/clientOrderID
	untrackedWarned map[string]bool // reconcile alert dedup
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
		levApplied:      make(map[string]int),
		protectedOrders: make(map[string]bool),
		untrackedWarned: make(map[string]bool),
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
				OrderID:       o.OrderID,
				Mode:          "live",
				Symbol:        o.Symbol,
				Strategy:      o.Strategy,
				Side:          o.Side,
				PositionSide:  ps,
				StopOrderID:   o.StopOrderID,
				ManualClose:   o.ManualClose,
				EntryPrice:    o.EntryPrice,
				Quantity:      o.Quantity,
				NotionalUSDT:  o.NotionalUSDT,
				StopLoss:      o.StopLoss,
				TakeProfit:    o.TakeProfit,
				StopLossPct:   o.StopLossPct,
				TakeProfitPct: o.TakeProfitPct,
				TrailingPct:   o.TrailingPct,
				BestPrice:     o.BestPrice,
				EntryFeeUSDT:  o.FeeUSDT,
				OpenedAt:      o.OpenedAt,
			}
		}
	}
	return l, nil
}

func (l *LiveExecutor) Mode() string { return "live" }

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
	if leverage <= 0 {
		return
	}
	l.mu.Lock()
	applied := l.levApplied[symbol]
	l.mu.Unlock()
	if applied == leverage {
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
	if _, exists := l.positions[key]; exists {
		l.mu.Unlock()
		return Position{}, fmt.Errorf("live position already open for %s (%s)", sig.Symbol, ps)
	}
	l.mu.Unlock()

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

	return l.registerFilledAndProtect(ctx, sig.Symbol, string(sig.Type), sig.Side, ps, strconv.FormatInt(resp.OrderID, 10), fillPx, fillQty, sig.ManualClose, cfg)
}

func (l *LiveExecutor) registerFilledAndProtect(
	ctx context.Context,
	symbol, strategyName, side, ps, orderID string,
	fillPx, fillQty float64,
	manualClose bool,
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

	// Pre-register position BEFORE placing STOP_MARKET so an instantaneous UDS stop fill is never missed.
	now := time.Now().UTC()
	pos := &Position{
		OrderID:      orderID,
		Mode:         "live",
		Symbol:       symbol,
		Strategy:     strategyName,
		Side:         side,
		PositionSide: ps,
		ManualClose:  manualClose,
		EntryPrice:   fillPx,
		Quantity:     fillQty,
		NotionalUSDT: fillPx * fillQty,
		StopLoss:     slPx,
		StopLossPct:  cfg.Trading.StopLossPct,
		BestPrice:    fillPx,
		OpenedAt:     now,
	}
	l.positions[key] = pos
	l.mu.Unlock()

	closeSide := CloseOrderSideForPosition(ps)
	var stopOrderID string
	var stopErr error
	backoff := []time.Duration{200 * time.Millisecond, 500 * time.Millisecond, 1000 * time.Millisecond}
	for attempt := 0; attempt < 3; attempt++ {
		stopCID := fmt.Sprintf("FOMO-SL-%d-%d", time.Now().UnixMilli(), l.seq.Add(1))
		sResp, err := l.client.PlaceOrder(ctx, binance.OrderParams{
			Symbol:           symbol,
			Side:             closeSide,
			PositionSide:     ps,
			Type:             "STOP_MARKET",
			Quantity:         qtyStr,
			StopPrice:        slStr,
			WorkingType:      "CONTRACT_PRICE",
			NewClientOrderID: stopCID,
		})
		if err == nil {
			stopOrderID = strconv.FormatInt(sResp.OrderID, 10)
			stopErr = nil
			break
		}
		stopErr = err
		time.Sleep(backoff[attempt])
	}

	if stopErr != nil {
		// Remove pre-registered position and immediately close at market (naked position protection).
		l.mu.Lock()
		if cur, ok := l.positions[key]; ok && cur.OrderID == orderID {
			delete(l.positions, key)
		}
		l.mu.Unlock()

		log.Printf("[Live] CRITICAL: stop-loss placement failed 3x for %s (%s): %v -> emergency closing!", symbol, ps, stopErr)
		_, closeErr := l.client.PlaceOrder(ctx, binance.OrderParams{
			Symbol:           symbol,
			Side:             closeSide,
			PositionSide:     ps,
			Type:             "MARKET",
			Quantity:         qtyStr,
			NewClientOrderID: fmt.Sprintf("FOMO-EMG-%d", time.Now().UnixMilli()),
		})
		if l.onAlert != nil {
			l.onAlert(fmt.Sprintf("🚨 [最高级别告警 · 裸奔保护]\n%s (%s) 挂止损单连续 3 次失败: %v\n已触发紧急市价强平 (err=%v)", symbol, ps, stopErr, closeErr))
		}
		return Position{}, fmt.Errorf("stop-loss failed (%v), emergency close triggered (err=%v)", stopErr, closeErr)
	}

	l.mu.Lock()
	if cur, ok := l.positions[key]; ok && cur.OrderID == orderID {
		cur.StopOrderID = stopOrderID
	}
	pos.StopOrderID = stopOrderID
	l.mu.Unlock()

	if l.store != nil {
		if err := l.store.InsertOrder(store.OrderRecord{
			OrderID:       pos.OrderID,
			Mode:          "live",
			Symbol:        pos.Symbol,
			Strategy:      pos.Strategy,
			Side:          pos.Side,
			PositionSide:  pos.PositionSide,
			StopOrderID:   pos.StopOrderID,
			ManualClose:   pos.ManualClose,
			EntryPrice:    pos.EntryPrice,
			Quantity:      pos.Quantity,
			NotionalUSDT:  pos.NotionalUSDT,
			StopLoss:      pos.StopLoss,
			StopLossPct:   pos.StopLossPct,
			BestPrice:     pos.BestPrice,
			Status:        "OPEN",
			OpenedAt:      pos.OpenedAt,
		}); err != nil {
			log.Printf("[Live] persist order warning (%s): %v", pos.OrderID, err)
		}
	}
	return *pos, nil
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
		if cancelErr := l.client.CancelOrder(ctx, existing.Symbol, oid, existing.ClientOrderID); cancelErr != nil {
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
				pos, protErr := l.registerFilledAndProtect(ctx, existing.Symbol, existing.Strategy, existing.Side, existing.PositionSide, fillID, fillPx, qResp.ExecutedQtyFloat(), existing.ManualClose, cfg)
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
			targets = append(targets, lo)
			delete(l.limitOrders, k)
		}
	}
	l.mu.Unlock()
	for _, lo := range targets {
		if oid, err := strconv.ParseInt(lo.OrderID, 10, 64); err == nil {
			_ = l.client.CancelOrder(ctx, lo.Symbol, oid, "")
		}
	}
	return nil
}

func (l *LiveExecutor) CancelAllLimits(ctx context.Context) int {
	l.mu.Lock()
	targets := make([]*LimitOrder, 0, len(l.limitOrders))
	for k, lo := range l.limitOrders {
		targets = append(targets, lo)
		delete(l.limitOrders, k)
	}
	l.mu.Unlock()
	for _, lo := range targets {
		if oid, err := strconv.ParseInt(lo.OrderID, 10, 64); err == nil {
			_ = l.client.CancelOrder(ctx, lo.Symbol, oid, "")
		}
	}
	return len(targets)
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
	if pos.StopOrderID != "" {
		if sid, err := strconv.ParseInt(pos.StopOrderID, 10, 64); err == nil {
			_ = l.client.CancelOrder(ctx, pos.Symbol, sid, "")
		}
	}
	closePx := resp.AvgPriceFloat()
	if closePx <= 0 {
		closePx = pos.EntryPrice
	}
	gross := (closePx - pos.EntryPrice) * pos.Quantity
	if pos.PositionSide == "SHORT" {
		gross = (pos.EntryPrice - closePx) * pos.Quantity
	}
	now := time.Now().UTC()
	if l.store != nil {
		if err := l.store.CloseOrder(pos.OrderID, closePx, reason, gross, pos.EntryFeeUSDT, now); err != nil {
			log.Printf("[Live] close persist error (%s): %v", pos.OrderID, err)
		}
	}
	return CloseReceipt{
		Position:    pos,
		ClosePrice:  closePx,
		Reason:      reason,
		RealizedPnL: gross,
		TotalFee:    pos.EntryFeeUSDT,
		ClosedAt:    now,
	}, nil
}

// HandleOrderTradeUpdate processes Binance User Data Stream ORDER_TRADE_UPDATE events in real time.
func (l *LiveExecutor) HandleOrderTradeUpdate(ctx context.Context, ev binance.OrderTradeEvent, cfg config.Config) {
	oidStr := strconv.FormatInt(ev.OrderID, 10)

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
			pos, err := l.registerFilledAndProtect(ctx, matched.Symbol, matched.Strategy, matched.Side, matched.PositionSide, oidStr, fillPx, ev.CumFilledQty, matched.ManualClose, cfg)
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
		pos, err := l.registerFilledAndProtect(ctx, matchedLimit.Symbol, matchedLimit.Strategy, matchedLimit.Side, matchedLimit.PositionSide, oidStr, fillPx, fillQty, matchedLimit.ManualClose, cfg)
		if err != nil {
			log.Printf("[Live UDS] protect filled limit failed (%s): %v", matchedLimit.Symbol, err)
			return
		}
		if l.onLimitFill != nil {
			l.onLimitFill(pos)
		}
		return
	}

	// 2. Check if an open position was closed by STOP_MARKET or manually on Binance App.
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
	l.mu.Unlock()

	// Cancel residual stop order if user closed manually on Binance App.
	if cp.StopOrderID != "" && cp.StopOrderID != oidStr {
		if sid, err := strconv.ParseInt(cp.StopOrderID, 10, 64); err == nil {
			_ = l.client.CancelOrder(ctx, cp.Symbol, sid, "")
		}
	}
	reason := "交易所同步平仓"
	if ev.OrderType == "STOP_MARKET" {
		reason = fmt.Sprintf("交易所触发 %.1f%% 止损单", cp.StopLossPct)
	} else if !strings.HasPrefix(ev.ClientOrderID, "FOMO-") {
		reason = "交易所 App 手动平仓"
	}
	closePx := ev.AvgPrice
	if closePx <= 0 {
		closePx = ev.LastPrice
	}
	pnl := ev.RealizedPnL - ev.Commission
	now := ev.EventTime
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if l.store != nil {
		_ = l.store.CloseOrder(cp.OrderID, closePx, reason, pnl, cp.EntryFeeUSDT+ev.Commission, now)
	}
	if l.onClosed != nil {
		l.onClosed(CloseReceipt{
			Position:    cp,
			ClosePrice:  closePx,
			Reason:      reason,
			RealizedPnL: pnl,
			TotalFee:    cp.EntryFeeUSDT + ev.Commission,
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
		if pos.StopOrderID != "" {
			if sid, err := strconv.ParseInt(pos.StopOrderID, 10, 64); err == nil {
				_ = l.client.CancelOrder(ctx, pos.Symbol, sid, "")
			}
		}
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
	return nil
}
