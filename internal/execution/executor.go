package execution

import (
	"context"
	"fmt"
	"time"

	"fomo/internal/config"
	"fomo/internal/strategy"
)

// LimitOrder represents a resting moving limit order (e.g., Daily Watchlist Tier2 +15% or ETH +25U).
type LimitOrder struct {
	ClientOrderID string    `json:"client_order_id"`
	OrderID       string    `json:"order_id"`
	Mode          string    `json:"mode"`
	Symbol        string    `json:"symbol"`
	Strategy      string    `json:"strategy"`
	Side          string    `json:"side"`          // BUY | SELL
	PositionSide  string    `json:"position_side"` // LONG | SHORT
	Price         float64   `json:"price"`
	Quantity      float64   `json:"quantity"`
	NotionalUSDT  float64   `json:"notional_usdt"`
	ManualClose   bool      `json:"manual_close"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// Executor is the unified trading backend implemented by PaperExecutor and LiveExecutor.
type Executor interface {
	Mode() string
	OpenCount() int
	CountBySide(posSide string) int
	HasOpen(symbol string) bool
	HasOpenSide(symbol, posSide string) bool
	HasLimit(symbol, strategyName string) bool
	Positions() []Position
	OpenLimitOrders() []LimitOrder

	OpenMarket(ctx context.Context, sig strategy.Signal, notionalUSDT float64, cfg config.Config) (Position, error)
	UpsertLimitOrder(ctx context.Context, req LimitOrder, cfg config.Config) (LimitOrder, error)
	CancelLimitOrder(ctx context.Context, symbol, strategyName string) error
	CancelAllLimits(ctx context.Context) int

	CloseSymbol(ctx context.Context, symbol string, markPrice float64, reason string, cfg config.Config) ([]CloseReceipt, error)
	CloseAll(ctx context.Context, priceLookup func(string) (float64, bool), reason string, cfg config.Config) []CloseReceipt
}

// PositionSideForOrderSide maps BUY -> LONG and SELL -> SHORT for Binance Hedge Mode opening orders.
func PositionSideForOrderSide(side string) string {
	if side == "BUY" {
		return "LONG"
	}
	return "SHORT"
}

// CloseOrderSideForPosition maps LONG -> SELL and SHORT -> BUY for Hedge Mode closing orders.
func CloseOrderSideForPosition(posSide string) string {
	if posSide == "LONG" {
		return "SELL"
	}
	return "BUY"
}

func posKey(symbol, posSide string) string {
	if posSide == "" {
		posSide = "SHORT"
	}
	return symbol + ":" + posSide
}

func limitKey(symbol, strategyName string) string {
	return symbol + ":" + strategyName
}

func FormatLimitFilledReceipt(pos Position) string {
	note := ""
	if pos.ManualClose {
		note = "\n⚠️ 手动平仓模式：仅挂硬止损，请人工或指令择机止盈"
	}
	return fmt.Sprintf(
		"🎯 [移动挂单成交 · %s]\n币种: %s | 方向: %s (%s) | 策略: %s\n成交价: %s | 金额: %.2fU / %.4f\n止损价: %s | 单号: %s%s",
		pos.Mode, pos.Symbol, pos.Side, pos.PositionSide, pos.Strategy,
		fmtPrice(pos.EntryPrice), pos.NotionalUSDT, pos.Quantity,
		fmtPrice(pos.StopLoss), pos.OrderID, note,
	)
}
