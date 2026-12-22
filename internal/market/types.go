package market

import "time"

// Candle represents an OHLCV candlestick bar.
type Candle struct {
	OpenTime    time.Time `json:"open_time"`
	CloseTime   time.Time `json:"close_time"`
	Open        float64   `json:"open"`
	High        float64   `json:"high"`
	Low         float64   `json:"low"`
	Close       float64   `json:"close"`
	Volume      float64   `json:"volume"`
	QuoteVolume float64   `json:"quote_volume"`
	Closed      bool      `json:"closed"`
}

func (c Candle) VWAP() float64 {
	if c.Volume <= 0 {
		return (c.High + c.Low + c.Close) / 3.0
	}
	return c.QuoteVolume / c.Volume
}

// Ticker24h holds Binance 24h mini-ticker statistics.
type Ticker24h struct {
	Symbol        string    `json:"symbol"`
	LastPrice     float64   `json:"last_price"`
	OpenPrice     float64   `json:"open_price"`
	HighPrice     float64   `json:"high_price"`
	LowPrice      float64   `json:"low_price"`
	Volume        float64   `json:"volume"`
	QuoteVolume   float64   `json:"quote_volume"`
	PriceChangePc float64   `json:"price_change_pct"`
	EventTime     time.Time `json:"event_time"`
}

// SymbolFilter holds Binance Futures exchange precision constraints.
type SymbolFilter struct {
	Symbol      string  `json:"symbol"`
	TickSize    float64 `json:"tick_size"`
	StepSize    float64 `json:"step_size"`
	MinQty      float64 `json:"min_qty"`
	MinNotional float64 `json:"min_notional"`
}

// Snapshot is an immutable point-in-time view of a symbol's market state for strategy evaluation.
type Snapshot struct {
	Symbol           string
	Price            float64
	EventTime        time.Time
	Ticker24h        Ticker24h
	PrevMin24hHigh   float64
	PrevMin24hLow    float64
	HasPrevMin24h    bool
	TodayOpen        float64
	FundingRate      float64
	HasFundingRate   bool
	High20d          float64
	Low20d           float64
	History20dReady  bool
	History30mReady  bool
	Current1m        Candle
	HasCurrent1m     bool
	Closed1m         []Candle
	Closed3m         []Candle
	Closed5m         []Candle
	Closed10m        []Candle
	Closed30m        []Candle
	Closed30mVersion uint64
	Closed1d         []Candle
	Current1d        Candle
	HasCurrent1d     bool
}

// FastTick is a zero-allocation summary returned on every 1m kline WS update so the hot path
// avoids deep-copying 1,000+ historical candles unless a strategy threshold or bar close fires.
type FastTick struct {
	Symbol          string
	Price           float64
	EventTime       time.Time
	Current1m       Candle
	Prev1m          Candle
	HasPrev1m       bool
	IsNewMinute     bool
	History20dReady bool
}

// RingBuffer stores fixed-capacity chronologically ordered candles.
type RingBuffer struct {
	data []Candle
	cap  int
}

func NewRingBuffer(capacity int) *RingBuffer {
	if capacity <= 0 {
		capacity = 64
	}
	return &RingBuffer{
		data: make([]Candle, 0, capacity),
		cap:  capacity,
	}
}

func (r *RingBuffer) Push(c Candle) {
	if len(r.data) > 0 {
		last := r.data[len(r.data)-1]
		if c.OpenTime.Equal(last.OpenTime) {
			r.data[len(r.data)-1] = c
			return
		}
		if c.OpenTime.Before(last.OpenTime) {
			return
		}
	}
	if len(r.data) < r.cap {
		r.data = append(r.data, c)
		return
	}
	copy(r.data, r.data[1:])
	r.data[r.cap-1] = c
}

func (r *RingBuffer) Len() int {
	return len(r.data)
}

func (r *RingBuffer) Slice() []Candle {
	out := make([]Candle, len(r.data))
	copy(out, r.data)
	return out
}

func (r *RingBuffer) Last() (Candle, bool) {
	if len(r.data) == 0 {
		return Candle{}, false
	}
	return r.data[len(r.data)-1], true
}

func (r *RingBuffer) ReplaceAll(items []Candle) {
	r.data = r.data[:0]
	start := 0
	if len(items) > r.cap {
		start = len(items) - r.cap
	}
	r.data = append(r.data, items[start:]...)
}
