package strategy

import (
	"fmt"
	"strings"
	"time"

	"fomo/internal/indicator"
)

type SignalType string

const (
	SignalPin1KUp           SignalType = "PIN_1K_UP"
	SignalPin2KUp           SignalType = "PIN_2K_UP"
	SignalPin1KDown         SignalType = "PIN_1K_DOWN"
	SignalPin2KDown         SignalType = "PIN_2K_DOWN"
	SignalBoll10mPierceUp   SignalType = "BOLL_10M_PIERCE_UP"
	SignalBoll10mPierceDown SignalType = "BOLL_10M_PIERCE_DOWN"
	SignalDailyVolDropShort SignalType = "DAILY_VOL_DROP_SHORT"
	SignalETHSpreadUp       SignalType = "ETH_SPREAD_UP"
	SignalETHSpreadDown     SignalType = "ETH_SPREAD_DOWN"
	SignalStepUp3m          SignalType = "STEP_UP_3M"
	SignalStepDown3m        SignalType = "STEP_DOWN_3M"
	SignalNear30mResist     SignalType = "NEAR_30M_RESIST"
	SignalNear30mSupport    SignalType = "NEAR_30M_SUPPORT"
)

// Signal represents a strategy event with full diagnostic metrics and star breakdown.
type Signal struct {
	Timestamp time.Time  `json:"timestamp"`
	Symbol    string     `json:"symbol"`
	Type      SignalType `json:"type"`
	Title     string     `json:"title"`
	Side      string     `json:"side"` // SELL (short) | BUY (long) | WATCH (info only)

	Price         float64 `json:"price"`
	AmplitudePct  float64 `json:"amplitude_pct"`
	Change24hPct  float64 `json:"change_24h_pct"`
	TodayChangePc float64 `json:"today_change_pct"`
	Cur1mBodyPct  float64 `json:"cur_1m_body_pct"`
	Is2KComposite bool    `json:"is_2k_composite"`

	PosStars    int      `json:"pos_stars"`
	NegStars    int      `json:"neg_stars"`
	Reasons     []string `json:"reasons"`
	Hints       []string `json:"hints"`
	PauseReason string   `json:"pause_reason,omitempty"`

	PinTipPos    float64 `json:"pin_tip_pos"`
	VolCenterPct float64 `json:"vol_center_pct"`

	PrevMin24hHigh float64 `json:"prev_min_24h_high"`
	PrevMin24hLow  float64 `json:"prev_min_24h_low"`
	High20d        float64 `json:"high_20d"`
	Low20d         float64 `json:"low_20d"`
	Has20dHistory  bool    `json:"has_20d_history"`

	Support30m    *indicator.LevelCluster `json:"support_30m,omitempty"`
	Resistance30m *indicator.LevelCluster `json:"resistance_30m,omitempty"`

	BarOpen float64 `json:"bar_open"`
	BarHigh float64 `json:"bar_high"`
	BarLow  float64 `json:"bar_low"`

	SuggestedOrderUSDT float64 `json:"suggested_order_usdt"`
	ManualClose        bool    `json:"manual_close,omitempty"`
	OrderEligible      bool    `json:"order_eligible"`
}

var beijingLoc = time.FixedZone("CST", 8*3600)

// FormatCard renders a screenshot-style diagnostic alert message for Telegram/Feishu/Console.
func (s Signal) FormatCard(actionNote string) string {
	ts := s.Timestamp.In(beijingLoc).Format("01-02 15:04:05")
	var b strings.Builder

	switch s.Type {
	case SignalPin1KUp, SignalPin2KUp, SignalPin1KDown, SignalPin2KDown, SignalBoll10mPierceUp, SignalBoll10mPierceDown:
		fmt.Fprintf(&b, "[%s] 🚨 %s %s | %.2f%%\n", ts, s.Symbol, s.Title, s.AmplitudePct)
		fmt.Fprintf(&b, "价: %s | 24h: %+.2f%% | 今日: %+.2f%%\n", fmtPx(s.Price), s.Change24hPct, s.TodayChangePc)
		fmt.Fprintf(&b, "观察星级: +%d / %d (不抵消)\n", s.PosStars, s.NegStars)
		if s.PauseReason != "" {
			fmt.Fprintf(&b, "暂停下单: %s\n", s.PauseReason)
		}
		if actionNote != "" {
			fmt.Fprintf(&b, "执行状态: %s\n", actionNote)
		}
		for _, r := range s.Reasons {
			fmt.Fprintf(&b, "%s\n", r)
		}
		for _, h := range s.Hints {
			fmt.Fprintf(&b, "%s\n", h)
		}
		if s.PrevMin24hHigh > 0 {
			fmt.Fprintf(&b, "本分钟开盘前24h高/低: %s / %s\n", fmtPx(s.PrevMin24hHigh), fmtPx(s.PrevMin24hLow))
		}
		if s.Is2KComposite {
			fmt.Fprintf(&b, "2K合成 · 当前1m实体 %.2f%%\n", s.Cur1mBodyPct)
		}
		fmt.Fprintf(&b, "针尖位置: %.3f | 成交重心: %.1f%%\n", s.PinTipPos, s.VolCenterPct)
		if s.Has20dHistory {
			fmt.Fprintf(&b, "20日高: %s | 低: %s\n", fmtPx(s.High20d), fmtPx(s.Low20d))
		} else {
			fmt.Fprintf(&b, "20日高/低: 历史数据预热中\n")
		}
		supTxt := "暂无"
		if s.Support30m != nil {
			supTxt = fmt.Sprintf("%s (%d次确认)", fmtPx(s.Support30m.Price), s.Support30m.Confirmations)
		}
		resTxt := "暂无"
		if s.Resistance30m != nil {
			resTxt = fmt.Sprintf("%s (%d次确认)", fmtPx(s.Resistance30m.Price), s.Resistance30m.Confirmations)
		}
		fmt.Fprintf(&b, "30m支撑: %s | 压力: %s\n", supTxt, resTxt)
		fmt.Fprintf(&b, "开:%s 高:%s 低:%s", fmtPx(s.BarOpen), fmtPx(s.BarHigh), fmtPx(s.BarLow))
	default:
		fmt.Fprintf(&b, "[%s] %s %s\n", ts, s.Symbol, s.Title)
		fmt.Fprintf(&b, "现价: %s | 24h: %+.2f%%\n", fmtPx(s.Price), s.Change24hPct)
		if actionNote != "" {
			fmt.Fprintf(&b, "执行状态: %s\n", actionNote)
		}
		for _, r := range s.Reasons {
			fmt.Fprintf(&b, "%s\n", r)
		}
	}
	return b.String()
}

func fmtPx(p float64) string {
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
