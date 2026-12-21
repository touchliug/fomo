package execution

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"fomo/internal/config"
	"fomo/internal/store"
	"fomo/internal/strategy"
)

type Position struct {
	OrderID      string    `json:"order_id"`
	Mode         string    `json:"mode"`
	Symbol       string    `json:"symbol"`
	Strategy     string    `json:"strategy"`
	Side         string    `json:"side"` // BUY | SELL
	EntryPrice   float64   `json:"entry_price"`
	Quantity     float64   `json:"quantity"`
	NotionalUSDT float64   `json:"notional_usdt"`
	StopLoss     float64   `json:"stop_loss"`
	TakeProfit   float64   `json:"take_profit"`
	TrailingPct  float64   `json:"trailing_pct"`
	BestPrice    float64   `json:"best_price"`
	EntryFeeUSDT float64   `json:"entry_fee_usdt"`
	OpenedAt     time.Time `json:"opened_at"`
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
	mu        sync.Mutex
	positions map[string]*Position
	store     *store.Store
	onClosed  func(CloseReceipt)
	seq       atomic.Int64
}

func NewPaperExecutor(st *store.Store, onClosed func(CloseReceipt)) (*PaperExecutor, error) {
	p := &PaperExecutor{
		positions: make(map[string]*Position),
		store:     st,
		onClosed:  onClosed,
	}
	if st != nil {
		open, err := st.OpenOrders("paper")
		if err != nil {
			return nil, err
		}
		for _, o := range open {
			p.positions[o.Symbol] = &Position{
				OrderID:      o.OrderID,
				Mode:         o.Mode,
				Symbol:       o.Symbol,
				Strategy:     o.Strategy,
				Side:         o.Side,
				EntryPrice:   o.EntryPrice,
				Quantity:     o.Quantity,
				NotionalUSDT: o.NotionalUSDT,
				StopLoss:     o.StopLoss,
				TakeProfit:   o.TakeProfit,
				BestPrice:    o.EntryPrice,
				EntryFeeUSDT: o.FeeUSDT,
				OpenedAt:     o.OpenedAt,
			}
		}
	}
	return p, nil
}

func (p *PaperExecutor) OpenCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.positions)
}

func (p *PaperExecutor) HasOpen(symbol string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.positions[symbol]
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

func (p *PaperExecutor) OpenMarket(sig strategy.Signal, notionalUSDT float64, cfg config.Config) (Position, error) {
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
	qty := notionalUSDT / fillPx
	entryFee := notionalUSDT * (cfg.Risk.PaperFeeBps / 10000.0)

	slPct := cfg.Trading.StopLossPct / 100.0
	tpPct := cfg.Trading.TakeProfitPct / 100.0

	var sl, tp float64
	if sig.Side == "SELL" {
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
		OrderID:      id,
		Mode:         "paper",
		Symbol:       sig.Symbol,
		Strategy:     string(sig.Type),
		Side:         sig.Side,
		EntryPrice:   fillPx,
		Quantity:     qty,
		NotionalUSDT: notionalUSDT,
		StopLoss:     sl,
		TakeProfit:   tp,
		TrailingPct:  cfg.Trading.TrailingStopPct,
		BestPrice:    fillPx,
		EntryFeeUSDT: entryFee,
		OpenedAt:     now,
	}

	p.mu.Lock()
	if _, exists := p.positions[sig.Symbol]; exists {
		p.mu.Unlock()
		return Position{}, fmt.Errorf("position already open for %s", sig.Symbol)
	}
	p.positions[sig.Symbol] = pos
	p.mu.Unlock()

	if p.store != nil {
		if err := p.store.InsertOrder(store.OrderRecord{
			OrderID:      pos.OrderID,
			Mode:         pos.Mode,
			Symbol:       pos.Symbol,
			Strategy:     pos.Strategy,
			Side:         pos.Side,
			EntryPrice:   pos.EntryPrice,
			Quantity:     pos.Quantity,
			NotionalUSDT: pos.NotionalUSDT,
			StopLoss:     pos.StopLoss,
			TakeProfit:   pos.TakeProfit,
			Status:       "OPEN",
			FeeUSDT:      pos.EntryFeeUSDT,
			OpenedAt:     pos.OpenedAt,
		}); err != nil {
			return *pos, err
		}
	}
	return *pos, nil
}

// OnPriceTick checks hard stop-loss, optional take-profit, and optional trailing stop.
func (p *PaperExecutor) OnPriceTick(symbol string, price float64, cfg config.Config) {
	if price <= 0 {
		return
	}
	p.mu.Lock()
	pos, ok := p.positions[symbol]
	if !ok {
		p.mu.Unlock()
		return
	}

	reason := ""
	if pos.Side == "SELL" {
		if price < pos.BestPrice {
			pos.BestPrice = price
		}
		if pos.StopLoss > 0 && price >= pos.StopLoss {
			reason = fmt.Sprintf("触发 %.1f%% 硬止损", cfg.Trading.StopLossPct)
		} else if pos.TakeProfit > 0 && price <= pos.TakeProfit {
			reason = fmt.Sprintf("触发 %.1f%% 固定止盈", cfg.Trading.TakeProfitPct)
		} else if pos.TrailingPct > 0 && pos.BestPrice < pos.EntryPrice {
			trailStop := pos.BestPrice * (1.0 + pos.TrailingPct/100.0)
			if price >= trailStop {
				reason = fmt.Sprintf("触发 %.1f%% 移动止盈", pos.TrailingPct)
			}
		}
	} else {
		if price > pos.BestPrice {
			pos.BestPrice = price
		}
		if pos.StopLoss > 0 && price <= pos.StopLoss {
			reason = fmt.Sprintf("触发 %.1f%% 硬止损", cfg.Trading.StopLossPct)
		} else if pos.TakeProfit > 0 && price >= pos.TakeProfit {
			reason = fmt.Sprintf("触发 %.1f%% 固定止盈", cfg.Trading.TakeProfitPct)
		} else if pos.TrailingPct > 0 && pos.BestPrice > pos.EntryPrice {
			trailStop := pos.BestPrice * (1.0 - pos.TrailingPct/100.0)
			if price <= trailStop {
				reason = fmt.Sprintf("触发 %.1f%% 移动止盈", pos.TrailingPct)
			}
		}
	}

	if reason == "" {
		p.mu.Unlock()
		return
	}
	delete(p.positions, symbol)
	p.mu.Unlock()

	rec := p.finalizeClose(*pos, price, reason, cfg)
	if p.onClosed != nil {
		p.onClosed(rec)
	}
}

func (p *PaperExecutor) CloseSymbol(symbol string, markPrice float64, reason string, cfg config.Config) (*CloseReceipt, error) {
	p.mu.Lock()
	pos, ok := p.positions[symbol]
	if !ok {
		p.mu.Unlock()
		return nil, fmt.Errorf("未找到 %s 的持仓", symbol)
	}
	delete(p.positions, symbol)
	p.mu.Unlock()

	if markPrice <= 0 {
		markPrice = pos.EntryPrice
	}
	rec := p.finalizeClose(*pos, markPrice, reason, cfg)
	return &rec, nil
}

func (p *PaperExecutor) CloseAll(priceLookup func(string) (float64, bool), reason string, cfg config.Config) []CloseReceipt {
	p.mu.Lock()
	list := make([]Position, 0, len(p.positions))
	for sym, pos := range p.positions {
		list = append(list, *pos)
		delete(p.positions, sym)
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
		_ = p.store.CloseOrder(pos.OrderID, closePx, reason, netPnL, totalFee, now)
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
	if pos.TakeProfit > 0 {
		tpTxt = fmtPrice(pos.TakeProfit)
	}
	return fmt.Sprintf(
		"✅ [自动下单回执 · %s]\n币种: %s | 方向: %s\n价格: %s | 下单: %.2fU / %.4f\n止损: %s | 止盈: %s\n回执: FILLED orderId=%s",
		pos.Mode, pos.Symbol, pos.Side, fmtPrice(pos.EntryPrice), pos.NotionalUSDT, pos.Quantity,
		fmtPrice(pos.StopLoss), tpTxt, pos.OrderID,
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
		"%s [平仓回执 · %s]\n币种: %s | 方向: %s | 原因: %s\n开仓: %s -> 平仓: %s\n净盈亏: %+.2f USDT (%+.2f%%) | 手续费: %.2fU\n订单号: %s",
		icon, rec.Position.Mode, rec.Position.Symbol, rec.Position.Side, rec.Reason,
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
