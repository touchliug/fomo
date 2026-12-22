package store

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

// StrategyStats summarizes closed-order performance for a single strategy key.
type StrategyStats struct {
	Strategy     string  `json:"strategy"`
	Trades       int     `json:"trades"`
	Wins         int     `json:"wins"`
	Losses       int     `json:"losses"`
	WinRate      float64 `json:"win_rate"`
	NetPnL       float64 `json:"net_pnl"`
	TotalFee     float64 `json:"total_fee"`
	AvgPnL       float64 `json:"avg_pnl"`
	ProfitFactor float64 `json:"profit_factor"`
	grossWin     float64
	grossLoss    float64
}

// SymbolStats summarizes closed-order performance for a single trading pair.
type SymbolStats struct {
	Symbol  string  `json:"symbol"`
	Trades  int     `json:"trades"`
	Wins    int     `json:"wins"`
	WinRate float64 `json:"win_rate"`
	NetPnL  float64 `json:"net_pnl"`
}

// EquityPoint represents one step in the cumulative realized PnL curve.
type EquityPoint struct {
	Time     time.Time `json:"time"`
	OrderID  string    `json:"order_id"`
	Symbol   string    `json:"symbol"`
	Strategy string    `json:"strategy"`
	PnL      float64   `json:"pnl"`
	CumPnL   float64   `json:"cum_pnl"`
	Drawdown float64   `json:"drawdown"`
}

// AnalyticsReport contains full strategy attribution, symbol leaderboard, and equity curve data.
type AnalyticsReport struct {
	Mode         string          `json:"mode"`
	Since        time.Time       `json:"since"`
	GeneratedAt  time.Time       `json:"generated_at"`
	TotalTrades  int             `json:"total_trades"`
	Wins         int             `json:"wins"`
	Losses       int             `json:"losses"`
	WinRate      float64         `json:"win_rate"`
	NetPnL       float64         `json:"net_pnl"`
	TotalFee     float64         `json:"total_fee"`
	AvgWin       float64         `json:"avg_win"`
	AvgLoss      float64         `json:"avg_loss"`
	Expectancy   float64         `json:"expectancy"`
	ProfitFactor float64         `json:"profit_factor"`
	MaxDrawdown  float64         `json:"max_drawdown"`
	BestTrade    float64         `json:"best_trade"`
	WorstTrade   float64         `json:"worst_trade"`
	ByStrategy   []StrategyStats `json:"by_strategy"`
	BySymbol     []SymbolStats   `json:"by_symbol"`
	EquityCurve  []EquityPoint   `json:"equity_curve"`
}

// ClosedOrdersSince returns closed orders ordered chronologically by closed_at ASC.
func (s *Store) ClosedOrdersSince(since time.Time, mode string) ([]OrderRecord, error) {
	rows, err := s.db.Query(
		`SELECT id, order_id, mode, symbol, strategy, side, position_side, stop_order_id, tp_order_id, trailing_order_id, manual_close, entry_price, quantity, notional_usdt, stop_loss, take_profit, stop_loss_pct, take_profit_pct, trailing_pct, trailing_activation_pct, best_price, status, close_price, close_reason, realized_pnl, fee_usdt, opened_at, closed_at
		 FROM orders WHERE status='CLOSED' AND closed_at >= ? AND (?='' OR mode=?) ORDER BY closed_at ASC`,
		since.UTC(), mode, mode,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOrders(rows)
}

// BuildAnalytics computes overall metrics, per-strategy attribution, symbol leaderboard, and equity curve.
func (s *Store) BuildAnalytics(since time.Time, mode string) (AnalyticsReport, error) {
	orders, err := s.ClosedOrdersSince(since, mode)
	if err != nil {
		return AnalyticsReport{}, err
	}
	return ComputeAnalytics(orders, since, mode), nil
}

// ComputeAnalytics aggregates a chronologically ordered list of closed orders.
func ComputeAnalytics(orders []OrderRecord, since time.Time, mode string) AnalyticsReport {
	rep := AnalyticsReport{
		Mode:        mode,
		Since:       since.UTC(),
		GeneratedAt: time.Now().UTC(),
		ByStrategy:  []StrategyStats{},
		BySymbol:    []SymbolStats{},
		EquityCurve: make([]EquityPoint, 0, len(orders)),
	}
	if len(orders) == 0 {
		return rep
	}

	stratMap := make(map[string]*StrategyStats)
	symMap := make(map[string]*SymbolStats)
	var grossWin, grossLoss float64
	var cum, peak, maxDD float64

	for i, o := range orders {
		pnl := o.RealizedPnL
		rep.TotalTrades++
		rep.NetPnL += pnl
		rep.TotalFee += o.FeeUSDT
		if i == 0 || pnl > rep.BestTrade {
			rep.BestTrade = pnl
		}
		if i == 0 || pnl < rep.WorstTrade {
			rep.WorstTrade = pnl
		}
		if pnl > 0 {
			rep.Wins++
			grossWin += pnl
		} else if pnl < 0 {
			rep.Losses++
			grossLoss += math.Abs(pnl)
		}

		cum += pnl
		if cum > peak {
			peak = cum
		}
		dd := peak - cum
		if dd > maxDD {
			maxDD = dd
		}
		closedAt := o.OpenedAt
		if o.ClosedAt != nil {
			closedAt = *o.ClosedAt
		}
		rep.EquityCurve = append(rep.EquityCurve, EquityPoint{
			Time:     closedAt,
			OrderID:  o.OrderID,
			Symbol:   o.Symbol,
			Strategy: o.Strategy,
			PnL:      round2(pnl),
			CumPnL:   round2(cum),
			Drawdown: round2(dd),
		})

		ss := stratMap[o.Strategy]
		if ss == nil {
			ss = &StrategyStats{Strategy: o.Strategy}
			stratMap[o.Strategy] = ss
		}
		ss.Trades++
		ss.NetPnL += pnl
		ss.TotalFee += o.FeeUSDT
		if pnl > 0 {
			ss.Wins++
			ss.grossWin += pnl
		} else if pnl < 0 {
			ss.Losses++
			ss.grossLoss += math.Abs(pnl)
		}

		sy := symMap[o.Symbol]
		if sy == nil {
			sy = &SymbolStats{Symbol: o.Symbol}
			symMap[o.Symbol] = sy
		}
		sy.Trades++
		sy.NetPnL += pnl
		if pnl > 0 {
			sy.Wins++
		}
	}

	rep.WinRate = float64(rep.Wins) / float64(rep.TotalTrades) * 100.0
	rep.Expectancy = rep.NetPnL / float64(rep.TotalTrades)
	rep.MaxDrawdown = maxDD
	if rep.Wins > 0 {
		rep.AvgWin = grossWin / float64(rep.Wins)
	}
	if rep.Losses > 0 {
		rep.AvgLoss = -grossLoss / float64(rep.Losses)
	}
	if grossLoss > 0 {
		rep.ProfitFactor = grossWin / grossLoss
	} else if grossWin > 0 {
		rep.ProfitFactor = 99.99
	}

	for _, ss := range stratMap {
		ss.WinRate = float64(ss.Wins) / float64(ss.Trades) * 100.0
		ss.AvgPnL = ss.NetPnL / float64(ss.Trades)
		if ss.grossLoss > 0 {
			ss.ProfitFactor = ss.grossWin / ss.grossLoss
		} else if ss.grossWin > 0 {
			ss.ProfitFactor = 99.99
		}
		rep.ByStrategy = append(rep.ByStrategy, *ss)
	}
	sort.Slice(rep.ByStrategy, func(i, j int) bool {
		return rep.ByStrategy[i].NetPnL > rep.ByStrategy[j].NetPnL
	})

	for _, sy := range symMap {
		sy.WinRate = float64(sy.Wins) / float64(sy.Trades) * 100.0
		rep.BySymbol = append(rep.BySymbol, *sy)
	}
	sort.Slice(rep.BySymbol, func(i, j int) bool {
		return rep.BySymbol[i].NetPnL > rep.BySymbol[j].NetPnL
	})
	return rep
}

// FormatReportText formats an AnalyticsReport into a clean push notification summary.
func FormatReportText(title string, r AnalyticsReport) string {
	var b strings.Builder
	modeLabel := strings.ToUpper(r.Mode)
	if modeLabel == "" {
		modeLabel = "ALL"
	}
	fmt.Fprintf(&b, "📈 [%s · %s]\n", title, modeLabel)
	if r.TotalTrades == 0 {
		b.WriteString("本周期无已平仓订单。")
		return b.String()
	}
	fmt.Fprintf(&b, "总笔数: %d (胜 %d / 负 %d · 胜率 %.1f%%)\n", r.TotalTrades, r.Wins, r.Losses, r.WinRate)
	fmt.Fprintf(&b, "净盈亏: %+.2f USDT | 手续费: %.2f U\n", r.NetPnL, r.TotalFee)
	fmt.Fprintf(&b, "盈亏比(PF): %.2f | 单笔期望: %+.2f U | 最大回撤: %.2f U\n", r.ProfitFactor, r.Expectancy, r.MaxDrawdown)
	fmt.Fprintf(&b, "均盈: %+.2f U | 均亏: %+.2f U | 最佳/最差: %+.2f / %+.2f U", r.AvgWin, r.AvgLoss, r.BestTrade, r.WorstTrade)

	if len(r.ByStrategy) > 0 {
		b.WriteString("\n\n分策略归因:")
		for _, ss := range r.ByStrategy {
			fmt.Fprintf(&b, "\n• %s: %d笔 胜率%.0f%% 净利%+.2fU (PF %.2f)", ss.Strategy, ss.Trades, ss.WinRate, ss.NetPnL, ss.ProfitFactor)
		}
	}
	if len(r.BySymbol) > 0 {
		b.WriteString("\n\n币种盈亏 TOP:")
		limit := len(r.BySymbol)
		if limit > 5 {
			limit = 5
		}
		for i := 0; i < limit; i++ {
			sy := r.BySymbol[i]
			fmt.Fprintf(&b, "\n• %s: %d笔 %+.2fU", sy.Symbol, sy.Trades, sy.NetPnL)
		}
	}
	return b.String()
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
