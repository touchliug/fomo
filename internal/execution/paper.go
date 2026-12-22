package execution

import (
	"context"
	"fmt"
	"log"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"fomo/internal/config"
	"fomo/internal/store"
	"fomo/internal/strategy"
)

type Position struct {
	OrderID               string    `json:"order_id"`
	Mode                  string    `json:"mode"`
	Symbol                string    `json:"symbol"`
	Strategy              string    `json:"strategy"`
	Side                  string    `json:"side"`          // BUY | SELL
	PositionSide          string    `json:"position_side"` // LONG | SHORT
	StopOrderID           string    `json:"stop_order_id,omitempty"`
	TPOrderID             string    `json:"tp_order_id,omitempty"`
	TrailingOrderID       string    `json:"trailing_order_id,omitempty"`
	ManualClose           bool      `json:"manual_close,omitempty"`
	EntryPrice            float64   `json:"entry_price"`
	Quantity              float64   `json:"quantity"`
	NotionalUSDT          float64   `json:"notional_usdt"`
	StopLoss              float64   `json:"stop_loss"`
	TakeProfit            float64   `json:"take_profit"`
	StopLossPct           float64   `json:"stop_loss_pct"`
	TakeProfitPct         float64   `json:"take_profit_pct"`
	TrailingPct           float64   `json:"trailing_pct"`
	TrailingActivationPct float64   `json:"trailing_activation_pct"`
	BestPrice             float64   `json:"best_price"`
	EntryFeeUSDT          float64   `json:"entry_fee_usdt"`
	OpenedAt              time.Time `json:"opened_at"`
	lastSavedBestPx       float64
}

type CloseReceipt struct {
	Position    Position  `json:"position"`
	ClosePrice  float64   `json:"close_price"`
	Reason      string    `json:"reason"`
	RealizedPnL float64   `json:"realized_pnl"`
	TotalFee    float64   `json:"total_fee"`
	ClosedAt    time.Time `json:"closed_at"`
}

type PaperExecutor struct {
	mu           sync.Mutex
	positions    map[string]*Position   // keyed by symbol:positionSide
	limitOrders  map[string]*LimitOrder // keyed by symbol:strategy
	store        *store.Store
	onClosed     func(CloseReceipt)
	onLimitFill  func(Position)
	seq          atomic.Int64
}

func NewPaperExecutor(st *store.Store, onClosed func(CloseReceipt)) (*PaperExecutor, error) {
	p := &PaperExecutor{
		positions:   make(map[string]*Position),
		limitOrders: make(map[string]*LimitOrder),
		store:       st,
		onClosed:    onClosed,
	}
	if st != nil {
		open, err := st.OpenOrders("paper")
		if err != nil {
			return nil, err
		}
		for _, o := range open {
			bestPx := o.BestPrice
			if bestPx <= 0 {
				bestPx = o.EntryPrice
			}
			ps := o.PositionSide
			if ps == "" {
				ps = PositionSideForOrderSide(o.Side)
			}
			p.positions[posKey(o.Symbol, ps)] = &Position{
				OrderID:               o.OrderID,
				Mode:                  o.Mode,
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
				BestPrice:             bestPx,
				EntryFeeUSDT:          o.FeeUSDT,
				OpenedAt:              o.OpenedAt,
				lastSavedBestPx:       bestPx,
			}
		}
	}
	return p, nil
}

func (p *PaperExecutor) SetOnLimitFilled(fn func(Position)) {
	p.mu.Lock()
	p.onLimitFill = fn
	p.mu.Unlock()
}

func (p *PaperExecutor) Mode() string { return "paper" }

func (p *PaperExecutor) OpenCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.positions)
}

func (p *PaperExecutor) CountBySide(posSide string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, pos := range p.positions {
		if pos.PositionSide == posSide {
			n++
		}
	}
	return n
}

func (p *PaperExecutor) HasOpen(symbol string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, longOK := p.positions[posKey(symbol, "LONG")]
	_, shortOK := p.positions[posKey(symbol, "SHORT")]
	return longOK || shortOK
}

func (p *PaperExecutor) HasOpenSide(symbol, posSide string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.positions[posKey(symbol, posSide)]
	return ok
}

func (p *PaperExecutor) HasLimit(symbol, strategyName string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.limitOrders[limitKey(symbol, strategyName)]
	return ok
}

func (p *PaperExecutor) Positions() []Position {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Position, 0, len(p.positions))
	for _, pos := range p.positions {
		out = append(out, *pos)
	}
	return out
}

func (p *PaperExecutor) OpenLimitOrders() []LimitOrder {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]LimitOrder, 0, len(p.limitOrders))
	for _, lo := range p.limitOrders {
		out = append(out, *lo)
	}
	return out
}

func (p *PaperExecutor) OpenMarket(_ context.Context, sig strategy.Signal, notionalUSDT float64, cfg config.Config) (Position, error) {
	if sig.Price <= 0 || notionalUSDT <= 0 {
		return Position{}, fmt.Errorf("invalid price or notional")
	}

	slip := cfg.Risk.PaperSlippageBps / 10000.0
	fillPx := sig.Price
	if sig.Side == "BUY" {
		fillPx = sig.Price * (1.0 + slip)
	} else {
		fillPx = sig.Price * (1.0 - slip)
	}
	return p.openFilledPosition(sig.Symbol, string(sig.Type), sig.Side, fillPx, notionalUSDT, cfg.Risk.PaperFeeBps, sig.ManualClose, cfg)
}

func (p *PaperExecutor) openFilledPosition(symbol, strategyName, side string, fillPx, notionalUSDT, feeBps float64, manualClose bool, cfg config.Config) (Position, error) {
	qty := notionalUSDT / fillPx
	entryFee := notionalUSDT * (feeBps / 10000.0)
	ps := PositionSideForOrderSide(side)

	slPct := cfg.Trading.StopLossPct / 100.0
	tpPct := cfg.Trading.TakeProfitPct / 100.0
	trailPct := cfg.Trading.TrailingStopPct
	trailActPct := cfg.Trading.TrailingActivationPct
	if manualClose {
		tpPct = 0
		trailPct = 0
		trailActPct = 0
	}

	var sl, tp float64
	if side == "SELL" {
		sl = fillPx * (1.0 + slPct)
		if tpPct > 0 {
			tp = fillPx * (1.0 - tpPct)
		}
	} else {
		sl = fillPx * (1.0 - slPct)
		if tpPct > 0 {
			tp = fillPx * (1.0 + tpPct)
		}
	}

	now := time.Now().UTC()
	id := fmt.Sprintf("PAPER-%d-%d", now.UnixMilli(), p.seq.Add(1))
	pos := &Position{
		OrderID:               id,
		Mode:                  "paper",
		Symbol:                symbol,
		Strategy:              strategyName,
		Side:                  side,
		PositionSide:          ps,
		ManualClose:           manualClose,
		EntryPrice:            fillPx,
		Quantity:              qty,
		NotionalUSDT:          notionalUSDT,
		StopLoss:              sl,
		TakeProfit:            tp,
		StopLossPct:           cfg.Trading.StopLossPct,
		TakeProfitPct:         tpPct * 100.0,
		TrailingPct:           trailPct,
		TrailingActivationPct: trailActPct,
		BestPrice:             fillPx,
		EntryFeeUSDT:          entryFee,
		OpenedAt:              now,
		lastSavedBestPx:       fillPx,
	}

	key := posKey(symbol, ps)
	p.mu.Lock()
	if _, exists := p.positions[key]; exists {
		p.mu.Unlock()
		return Position{}, fmt.Errorf("position already open for %s (%s)", symbol, ps)
	}
	p.positions[key] = pos
	p.mu.Unlock()

	if p.store != nil {
		if err := p.store.InsertOrder(store.OrderRecord{
			OrderID:               pos.OrderID,
			Mode:                  pos.Mode,
			Symbol:                pos.Symbol,
			Strategy:              pos.Strategy,
			Side:                  pos.Side,
			PositionSide:          pos.PositionSide,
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
			p.mu.Lock()
			if cur, ok := p.positions[key]; ok && cur.OrderID == pos.OrderID {
				delete(p.positions, key)
			}
			p.mu.Unlock()
			return Position{}, err
		}
	}
	return *pos, nil
}

// UpsertLimitOrder creates or updates a resting simulated limit order (canceling old if price shifted >= 0.2%).
func (p *PaperExecutor) UpsertLimitOrder(_ context.Context, req LimitOrder, _ config.Config) (LimitOrder, error) {
	if req.Symbol == "" || req.Price <= 0 || req.NotionalUSDT <= 0 {
		return LimitOrder{}, fmt.Errorf("invalid limit order params")
	}
	if req.PositionSide == "" {
		req.PositionSide = PositionSideForOrderSide(req.Side)
	}
	if req.Quantity <= 0 {
		req.Quantity = req.NotionalUSDT / req.Price
	}
	key := limitKey(req.Symbol, req.Strategy)

	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.limitOrders[key]; ok {
		if math.Abs(req.Price-cur.Price)/cur.Price < 0.002 && math.Abs(req.NotionalUSDT-cur.NotionalUSDT) < 1.0 {
			return *cur, nil
		}
	}
	now := time.Now().UTC()
	id := fmt.Sprintf("PLIM-%d-%d", now.UnixMilli(), p.seq.Add(1))
	lo := &LimitOrder{
		ClientOrderID: id,
		OrderID:       id,
		Mode:          "paper",
		Symbol:        req.Symbol,
		Strategy:      req.Strategy,
		Side:          req.Side,
		PositionSide:  req.PositionSide,
		Price:         req.Price,
		Quantity:      req.Quantity,
		NotionalUSDT:  req.NotionalUSDT,
		ManualClose:   req.ManualClose,
		UpdatedAt:     now,
	}
	p.limitOrders[key] = lo
	return *lo, nil
}

func (p *PaperExecutor) CancelLimitOrder(_ context.Context, symbol, strategyName string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if strategyName == "" {
		for k, lo := range p.limitOrders {
			if lo.Symbol == symbol {
				delete(p.limitOrders, k)
			}
		}
		return nil
	}
	delete(p.limitOrders, limitKey(symbol, strategyName))
	return nil
}

func (p *PaperExecutor) CancelAllLimits(_ context.Context) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.limitOrders)
	p.limitOrders = make(map[string]*LimitOrder)
	return n
}

// OnPriceTick checks resting limit fills, hard stop-loss, optional take-profit, and optional trailing stop.
func (p *PaperExecutor) OnPriceTick(symbol string, price float64, cfg config.Config) {
	p.OnPriceRangeAt(symbol, price, price, price, time.Time{}, cfg)
}

// OnPriceRange evaluates resting limit fills and stop/take-profit against [barLow, barHigh].
func (p *PaperExecutor) OnPriceRange(symbol string, price, barHigh, barLow float64, cfg config.Config) {
	p.OnPriceRangeAt(symbol, price, barHigh, barLow, time.Time{}, cfg)
}

// OnPriceRangeAt evaluates resting limit fills and intrabar stops while avoiding look-ahead fills
// for limit orders placed/updated after barOpenTime (or positions opened during the current bar).
func (p *PaperExecutor) OnPriceRangeAt(symbol string, price, barHigh, barLow float64, barOpenTime time.Time, cfg config.Config) {
	if price <= 0 {
		return
	}
	if barHigh <= 0 || barHigh < price {
		barHigh = price
	}
	if barLow <= 0 || barLow > price {
		barLow = price
	}

	// 1. Check resting simulated limit orders for fills.
	var filledLimits []LimitOrder
	p.mu.Lock()
	for k, lo := range p.limitOrders {
		if lo.Symbol != symbol {
			continue
		}
		checkHi, checkLo := barHigh, barLow
		// Avoid phantom look-ahead fill from intrabar extremes that happened before the limit order existed.
		if !barOpenTime.IsZero() && lo.UpdatedAt.After(barOpenTime.Add(500*time.Millisecond)) {
			checkHi, checkLo = price, price
		}
		triggered := (lo.Side == "SELL" && checkHi >= lo.Price) || (lo.Side == "BUY" && checkLo <= lo.Price)
		if triggered {
			filledLimits = append(filledLimits, *lo)
			delete(p.limitOrders, k)
		}
	}
	onLimitFill := p.onLimitFill
	p.mu.Unlock()

	justFilled := make(map[string]bool)
	for _, lo := range filledLimits {
		pos, err := p.openFilledPosition(lo.Symbol, lo.Strategy, lo.Side, lo.Price, lo.NotionalUSDT, cfg.Risk.PaperMakerFeeBps, lo.ManualClose, cfg)
		if err != nil {
			log.Printf("[Paper] resting limit fill skipped (%s): %v", lo.Symbol, err)
			continue
		}
		justFilled[posKey(pos.Symbol, pos.PositionSide)] = true
		if onLimitFill != nil {
			onLimitFill(pos)
		}
	}

	// 2. Evaluate open positions (both LONG and SHORT keys for symbol).
	for _, ps := range []string{"SHORT", "LONG"} {
		k := posKey(symbol, ps)
		hi, lo := barHigh, barLow
		if justFilled[k] {
			hi, lo = price, price
		}
		p.checkPositionStop(k, price, hi, lo, barOpenTime, cfg)
	}
}

func (p *PaperExecutor) checkPositionStop(key string, price, barHigh, barLow float64, barOpenTime time.Time, cfg config.Config) {
	p.mu.Lock()
	pos, ok := p.positions[key]
	if !ok {
		p.mu.Unlock()
		return
	}

	// Only use intrabar high/low extremes for positions that already existed before this bar opened.
	checkHi, checkLo := price, price
	if barOpenTime.IsZero() || !pos.OpenedAt.After(barOpenTime.Add(500*time.Millisecond)) {
		checkHi, checkLo = barHigh, barLow
	}

	slLabelPct := pos.StopLossPct
	if slLabelPct <= 0 {
		slLabelPct = cfg.Trading.StopLossPct
	}
	tpLabelPct := pos.TakeProfitPct
	if tpLabelPct <= 0 {
		tpLabelPct = cfg.Trading.TakeProfitPct
	}

	var saveBestOrderID string
	var saveBestPx float64
	reason := ""
	execPrice := price

	if pos.Side == "SELL" {
		// Conservative order: check hard stop-loss first against intrabar high so paper doesn't escape wick stop-outs.
		if pos.StopLoss > 0 && checkHi >= pos.StopLoss {
			reason = fmt.Sprintf("触发 %.1f%% 硬止损", slLabelPct)
			execPrice = pos.StopLoss
			if price > execPrice {
				execPrice = price
			}
		} else {
			if checkLo < pos.BestPrice {
				pos.BestPrice = checkLo
				if pos.TrailingPct > 0 && pos.lastSavedBestPx > 0 && (pos.lastSavedBestPx-checkLo)/pos.lastSavedBestPx >= 0.001 {
					pos.lastSavedBestPx = checkLo
					saveBestOrderID = pos.OrderID
					saveBestPx = checkLo
				}
			}
			if !pos.ManualClose && pos.TakeProfit > 0 && checkLo <= pos.TakeProfit {
				reason = fmt.Sprintf("触发 %.1f%% 固定止盈", tpLabelPct)
				execPrice = pos.TakeProfit
			} else if !pos.ManualClose && pos.TrailingPct > 0 {
				activated := pos.BestPrice < pos.EntryPrice
				if pos.TrailingActivationPct > 0 {
					activated = pos.BestPrice <= pos.EntryPrice*(1.0-pos.TrailingActivationPct/100.0)
				}
				if activated {
					trailStop := pos.BestPrice * (1.0 + pos.TrailingPct/100.0)
					if price >= trailStop {
						reason = fmt.Sprintf("触发 %.1f%% 移动止盈", pos.TrailingPct)
						execPrice = price
					}
				}
			}
		}
	} else {
		if pos.StopLoss > 0 && checkLo <= pos.StopLoss {
			reason = fmt.Sprintf("触发 %.1f%% 硬止损", slLabelPct)
			execPrice = pos.StopLoss
			if price < execPrice {
				execPrice = price
			}
		} else {
			if checkHi > pos.BestPrice {
				pos.BestPrice = checkHi
				if pos.TrailingPct > 0 && pos.lastSavedBestPx > 0 && (checkHi-pos.lastSavedBestPx)/pos.lastSavedBestPx >= 0.001 {
					pos.lastSavedBestPx = checkHi
					saveBestOrderID = pos.OrderID
					saveBestPx = checkHi
				}
			}
			if !pos.ManualClose && pos.TakeProfit > 0 && checkHi >= pos.TakeProfit {
				reason = fmt.Sprintf("触发 %.1f%% 固定止盈", tpLabelPct)
				execPrice = pos.TakeProfit
			} else if !pos.ManualClose && pos.TrailingPct > 0 {
				activated := pos.BestPrice > pos.EntryPrice
				if pos.TrailingActivationPct > 0 {
					activated = pos.BestPrice >= pos.EntryPrice*(1.0+pos.TrailingActivationPct/100.0)
				}
				if activated {
					trailStop := pos.BestPrice * (1.0 - pos.TrailingPct/100.0)
					if price <= trailStop {
						reason = fmt.Sprintf("触发 %.1f%% 移动止盈", pos.TrailingPct)
						execPrice = price
					}
				}
			}
		}
	}

	if reason == "" {
		p.mu.Unlock()
		if saveBestOrderID != "" && p.store != nil {
			if err := p.store.UpdateOrderBestPrice(saveBestOrderID, saveBestPx); err != nil {
				log.Printf("[Paper] update best_price failed (%s): %v", saveBestOrderID, err)
			}
		}
		return
	}
	delete(p.positions, key)
	p.mu.Unlock()

	rec := p.finalizeClose(*pos, execPrice, reason, cfg)
	if p.onClosed != nil {
		p.onClosed(rec)
	}
}

func (p *PaperExecutor) CloseSymbol(_ context.Context, symbol string, markPrice float64, reason string, cfg config.Config) ([]CloseReceipt, error) {
	p.mu.Lock()
	var list []Position
	for _, ps := range []string{"SHORT", "LONG"} {
		k := posKey(symbol, ps)
		if pos, ok := p.positions[k]; ok {
			list = append(list, *pos)
			delete(p.positions, k)
		}
	}
	p.mu.Unlock()

	if len(list) == 0 {
		return nil, fmt.Errorf("未找到 %s 的持仓", symbol)
	}
	out := make([]CloseReceipt, 0, len(list))
	for _, pos := range list {
		px := markPrice
		if px <= 0 {
			px = pos.EntryPrice
		}
		out = append(out, p.finalizeClose(pos, px, reason, cfg))
	}
	return out, nil
}

func (p *PaperExecutor) CloseAll(_ context.Context, priceLookup func(string) (float64, bool), reason string, cfg config.Config) []CloseReceipt {
	p.mu.Lock()
	list := make([]Position, 0, len(p.positions))
	for k, pos := range p.positions {
		list = append(list, *pos)
		delete(p.positions, k)
	}
	p.mu.Unlock()

	out := make([]CloseReceipt, 0, len(list))
	for _, pos := range list {
		px := pos.EntryPrice
		if priceLookup != nil {
			if livePx, ok := priceLookup(pos.Symbol); ok && livePx > 0 {
				px = livePx
			}
		}
		out = append(out, p.finalizeClose(pos, px, reason, cfg))
	}
	return out
}

func (p *PaperExecutor) finalizeClose(pos Position, rawPrice float64, reason string, cfg config.Config) CloseReceipt {
	slip := cfg.Risk.PaperSlippageBps / 10000.0
	closePx := rawPrice
	if pos.Side == "SELL" {
		closePx = rawPrice * (1.0 + slip) // buying back short
	} else {
		closePx = rawPrice * (1.0 - slip) // selling long
	}

	var grossPnL float64
	if pos.Side == "SELL" {
		grossPnL = (pos.EntryPrice - closePx) * pos.Quantity
	} else {
		grossPnL = (closePx - pos.EntryPrice) * pos.Quantity
	}
	exitFee := (closePx * pos.Quantity) * (cfg.Risk.PaperFeeBps / 10000.0)
	totalFee := pos.EntryFeeUSDT + exitFee
	netPnL := grossPnL - totalFee
	now := time.Now().UTC()

	if p.store != nil {
		if err := p.store.CloseOrder(pos.OrderID, closePx, reason, netPnL, totalFee, now); err != nil {
			log.Printf("[Paper] close order persist failed (%s): %v", pos.OrderID, err)
		}
	}

	return CloseReceipt{
		Position:    pos,
		ClosePrice:  closePx,
		Reason:      reason,
		RealizedPnL: netPnL,
		TotalFee:    totalFee,
		ClosedAt:    now,
	}
}

func FormatOpenReceipt(pos Position) string {
	tpTxt := "手动平仓"
	if !pos.ManualClose && pos.TakeProfit > 0 {
		tpTxt = fmtPrice(pos.TakeProfit)
	}
	stopNote := fmtPrice(pos.StopLoss)
	if pos.StopOrderID != "" {
		stopNote += fmt.Sprintf(" (stopId=%s)", pos.StopOrderID)
	}
	return fmt.Sprintf(
		"✅ [自动下单回执 · %s]\n币种: %s | 方向: %s (%s)\n价格: %s | 下单: %.2fU / %.4f\n止损: %s | 止盈: %s\n回执: FILLED orderId=%s",
		pos.Mode, pos.Symbol, pos.Side, pos.PositionSide, fmtPrice(pos.EntryPrice), pos.NotionalUSDT, pos.Quantity,
		stopNote, tpTxt, pos.OrderID,
	)
}

func FormatCloseReceipt(rec CloseReceipt) string {
	icon := "💰"
	if rec.RealizedPnL < 0 {
		icon = "🛑"
	}
	pnlPct := 0.0
	if rec.Position.NotionalUSDT > 0 {
		pnlPct = rec.RealizedPnL / rec.Position.NotionalUSDT * 100.0
	}
	return fmt.Sprintf(
		"%s [平仓回执 · %s]\n币种: %s | 方向: %s (%s) | 原因: %s\n开仓: %s -> 平仓: %s\n净盈亏: %+.2f USDT (%+.2f%%) | 手续费: %.2fU\n订单号: %s",
		icon, rec.Position.Mode, rec.Position.Symbol, rec.Position.Side, rec.Position.PositionSide, rec.Reason,
		fmtPrice(rec.Position.EntryPrice), fmtPrice(rec.ClosePrice),
		rec.RealizedPnL, pnlPct, rec.TotalFee, rec.Position.OrderID,
	)
}

func UnrealizedPnL(pos Position, markPrice float64) (float64, float64) {
	if markPrice <= 0 || pos.NotionalUSDT <= 0 {
		return 0, 0
	}
	var pnl float64
	if pos.Side == "SELL" {
		pnl = (pos.EntryPrice - markPrice) * pos.Quantity
	} else {
		pnl = (markPrice - pos.EntryPrice) * pos.Quantity
	}
	pct := pnl / pos.NotionalUSDT * 100.0
	if math.IsNaN(pct) {
		pct = 0
	}
	return pnl, pct
}

func fmtPrice(p float64) string {
	switch {
	case p >= 1000:
		return fmt.Sprintf("%.2f", p)
	case p >= 10:
		return fmt.Sprintf("%.4f", p)
	case p >= 1:
		return fmt.Sprintf("%.5f", p)
	default:
		return fmt.Sprintf("%.7f", p)
	}
}
