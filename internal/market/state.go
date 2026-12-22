package market

import (
	"math"
	"sync"
	"time"
)

type aggBuilder struct {
	period      time.Duration
	active      bool
	current     Candle
	barCount    int
	lastBarOpen time.Time
}

func (a *aggBuilder) Add1m(c Candle) (Candle, bool) {
	openUTC := c.OpenTime.UTC()
	// Ignore duplicate or out-of-order 1m candles so replayed/retried bars never double-count volume.
	if !a.lastBarOpen.IsZero() && !openUTC.After(a.lastBarOpen) {
		return Candle{}, false
	}
	a.lastBarOpen = openUTC

	expectedBars := int(a.period / time.Minute)
	if expectedBars <= 0 {
		expectedBars = 1
	}

	bucket := openUTC.Truncate(a.period)
	bucketEnd := bucket.Add(a.period).Add(-time.Millisecond)

	var completed Candle
	var hasCompleted bool

	if a.active && !a.current.OpenTime.Equal(bucket) {
		// Only emit the previous bucket if it received all expected 1m candles (avoid gap-corrupted bars).
		if a.barCount == expectedBars {
			completed = a.current
			completed.Closed = true
			hasCompleted = true
		}
		a.active = false
		a.barCount = 0
	}

	if !a.active {
		a.current = Candle{
			OpenTime:    bucket,
			CloseTime:   bucketEnd,
			Open:        c.Open,
			High:        c.High,
			Low:         c.Low,
			Close:       c.Close,
			Volume:      c.Volume,
			QuoteVolume: c.QuoteVolume,
			Closed:      false,
		}
		a.active = true
		a.barCount = 1
	} else {
		if c.High > a.current.High {
			a.current.High = c.High
		}
		if c.Low < a.current.Low {
			a.current.Low = c.Low
		}
		a.current.Close = c.Close
		a.current.Volume += c.Volume
		a.current.QuoteVolume += c.QuoteVolume
		a.barCount++
	}

	// If this 1m candle finishes the period bucket AND all constituent bars were present, close immediately.
	nextMin := openUTC.Add(time.Minute)
	if !nextMin.Before(bucket.Add(a.period)) {
		if a.barCount == expectedBars {
			completed = a.current
			completed.Closed = true
			hasCompleted = true
		}
		a.active = false
		a.barCount = 0
	}
	return completed, hasCompleted
}

type symbolState struct {
	mu              sync.RWMutex
	symbol          string
	lastPrice       float64
	lastEventTime   time.Time
	ticker24h       Ticker24h
	prevMin24hHigh  float64
	prevMin24hLow   float64
	hasPrevMin24h   bool
	lastMinOpenTime time.Time

	todayOpen       float64
	fundingRate     float64
	hasFundingRate  bool
	high20d         float64
	low20d          float64
	history20dReady bool
	history30mReady bool

	current1m    Candle
	hasCurrent1m bool
	closed1m         *RingBuffer
	closed3m         *RingBuffer
	closed5m         *RingBuffer
	closed10m        *RingBuffer
	closed30m        *RingBuffer
	closed30mVersion uint64
	closed1d         *RingBuffer
	current1d        Candle
	hasCurrent1d     bool

	agg3m  aggBuilder
	agg5m  aggBuilder
	agg10m aggBuilder
	agg30m aggBuilder
}

func newSymbolState(symbol string) *symbolState {
	return &symbolState{
		symbol:    symbol,
		closed1m:  NewRingBuffer(360),
		closed3m:  NewRingBuffer(120),
		closed5m:  NewRingBuffer(120),
		closed10m: NewRingBuffer(120),
		closed30m: NewRingBuffer(260),
		closed1d:  NewRingBuffer(35),
		agg3m:     aggBuilder{period: 3 * time.Minute},
		agg5m:     aggBuilder{period: 5 * time.Minute},
		agg10m:    aggBuilder{period: 10 * time.Minute},
		agg30m:    aggBuilder{period: 30 * time.Minute},
	}
}

func (s *symbolState) recompute20dLocked() {
	bars := s.closed1d.Slice()
	// Need at least 20 closed daily candles (or 19 closed + current open = 20 days).
	total := len(bars)
	if s.hasCurrent1d {
		total++
	}
	if total < 20 {
		s.history20dReady = false
		return
	}
	high := 0.0
	low := math.MaxFloat64
	count := 0
	if s.hasCurrent1d {
		high = s.current1d.High
		low = s.current1d.Low
		count++
	}
	for i := len(bars) - 1; i >= 0 && count < 20; i-- {
		if bars[i].High > high {
			high = bars[i].High
		}
		if bars[i].Low > 0 && bars[i].Low < low {
			low = bars[i].Low
		}
		count++
	}
	if count >= 20 && high > 0 && low < math.MaxFloat64 {
		s.high20d = high
		s.low20d = low
		s.history20dReady = true
	}
}

func (s *symbolState) snapshotLocked() Snapshot {
	return Snapshot{
		Symbol:          s.symbol,
		Price:           s.lastPrice,
		EventTime:       s.lastEventTime,
		Ticker24h:       s.ticker24h,
		PrevMin24hHigh:  s.prevMin24hHigh,
		PrevMin24hLow:   s.prevMin24hLow,
		HasPrevMin24h:   s.hasPrevMin24h,
		TodayOpen:        s.todayOpen,
		FundingRate:      s.fundingRate,
		HasFundingRate:   s.hasFundingRate,
		High20d:          s.high20d,
		Low20d:          s.low20d,
		History20dReady: s.history20dReady,
		History30mReady: s.history30mReady,
		Current1m:       s.current1m,
		HasCurrent1m:    s.hasCurrent1m,
		Closed1m:         s.closed1m.Slice(),
		Closed3m:         s.closed3m.Slice(),
		Closed5m:         s.closed5m.Slice(),
		Closed10m:        s.closed10m.Slice(),
		Closed30m:        s.closed30m.Slice(),
		Closed30mVersion: s.closed30mVersion,
		Closed1d:         s.closed1d.Slice(),
		Current1d:       s.current1d,
		HasCurrent1d:    s.hasCurrent1d,
	}
}

// Hub maintains in-memory market state for all tracked Binance Futures symbols.
type Hub struct {
	mu           sync.RWMutex
	states       map[string]*symbolState
	filters      map[string]SymbolFilter
	lastWSUpdate time.Time
}

func NewHub() *Hub {
	return &Hub{
		states:  make(map[string]*symbolState),
		filters: make(map[string]SymbolFilter),
	}
}

func (h *Hub) getOrCreate(symbol string) *symbolState {
	h.mu.RLock()
	st, ok := h.states[symbol]
	h.mu.RUnlock()
	if ok {
		return st
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if st, ok = h.states[symbol]; ok {
		return st
	}
	st = newSymbolState(symbol)
	h.states[symbol] = st
	return st
}

func (h *Hub) SetFilters(filters map[string]SymbolFilter) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, v := range filters {
		h.filters[k] = v
	}
}

func (h *Hub) Filter(symbol string) (SymbolFilter, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	f, ok := h.filters[symbol]
	return f, ok
}

func (h *Hub) LastWSUpdate() time.Time {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.lastWSUpdate
}

func (h *Hub) TrackedCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.states)
}

func (h *Hub) Ready20dCount() int {
	h.mu.RLock()
	states := make([]*symbolState, 0, len(h.states))
	for _, st := range h.states {
		states = append(states, st)
	}
	h.mu.RUnlock()

	ready := 0
	for _, st := range states {
		st.mu.RLock()
		if st.history20dReady {
			ready++
		}
		st.mu.RUnlock()
	}
	return ready
}

// UpdateTicker updates 24h mini-ticker data for a symbol.
func (h *Hub) UpdateTicker(t Ticker24h) {
	now := time.Now()
	h.mu.Lock()
	if now.After(h.lastWSUpdate) {
		h.lastWSUpdate = now
	}
	h.mu.Unlock()

	st := h.getOrCreate(t.Symbol)
	st.mu.Lock()
	defer st.mu.Unlock()
	st.ticker24h = t
	if t.LastPrice > 0 {
		st.lastPrice = t.LastPrice
	}
	if !t.EventTime.IsZero() {
		st.lastEventTime = t.EventTime
	} else {
		st.lastEventTime = now
	}
	if !st.hasPrevMin24h && t.HighPrice > 0 && t.LowPrice > 0 {
		st.prevMin24hHigh = t.HighPrice
		st.prevMin24hLow = t.LowPrice
		st.hasPrevMin24h = true
	}
}

// UpdateFundingRates stores latest perpetual funding rates from /fapi/v1/premiumIndex.
func (h *Hub) UpdateFundingRates(rates map[string]float64) {
	for sym, rate := range rates {
		h.mu.RLock()
		st, ok := h.states[sym]
		h.mu.RUnlock()
		if !ok {
			continue
		}
		st.mu.Lock()
		st.fundingRate = rate
		st.hasFundingRate = true
		st.mu.Unlock()
	}
}

// UpdateKline1mFast ingests a 1m kline and returns a zero-allocation FastTick summary.
// Call Hub.Snapshot(symbol) only when a strategy trigger or bar close needs full history.
func (h *Hub) UpdateKline1mFast(symbol string, c Candle, eventTime time.Time) FastTick {
	now := time.Now()
	h.mu.Lock()
	if now.After(h.lastWSUpdate) {
		h.lastWSUpdate = now
	}
	h.mu.Unlock()

	st := h.getOrCreate(symbol)
	st.mu.Lock()
	defer st.mu.Unlock()
	isNewMin := st.ingestKline1mLocked(c, eventTime, now)
	prev1m, hasPrev := st.closed1m.Last()
	return FastTick{
		Symbol:          st.symbol,
		Price:           st.lastPrice,
		EventTime:       st.lastEventTime,
		Current1m:       st.current1m,
		Prev1m:          prev1m,
		HasPrev1m:       hasPrev,
		IsNewMinute:     isNewMin,
		History20dReady: st.history20dReady,
	}
}

// UpdateKline1m ingests a live or closed 1m kline and returns a full updated Snapshot.
func (h *Hub) UpdateKline1m(symbol string, c Candle, eventTime time.Time) Snapshot {
	now := time.Now()
	h.mu.Lock()
	if now.After(h.lastWSUpdate) {
		h.lastWSUpdate = now
	}
	h.mu.Unlock()

	st := h.getOrCreate(symbol)
	st.mu.Lock()
	defer st.mu.Unlock()
	st.ingestKline1mLocked(c, eventTime, now)
	return st.snapshotLocked()
}

func (st *symbolState) ingestKline1mLocked(c Candle, eventTime, now time.Time) bool {
	isNewMinute := false
	// When a new 1m candle opens, snapshot the pre-minute 24h High/Low.
	if !st.lastMinOpenTime.Equal(c.OpenTime) {
		isNewMinute = true
		if st.ticker24h.HighPrice > 0 && st.ticker24h.LowPrice > 0 {
			st.prevMin24hHigh = st.ticker24h.HighPrice
			st.prevMin24hLow = st.ticker24h.LowPrice
			st.hasPrevMin24h = true
		}
		st.lastMinOpenTime = c.OpenTime
	}

	st.current1m = c
	st.hasCurrent1m = true
	if c.Close > 0 {
		st.lastPrice = c.Close
	}
	if !eventTime.IsZero() {
		st.lastEventTime = eventTime
	} else {
		st.lastEventTime = now
	}

	// Update running daily candle high/low if present.
	if st.hasCurrent1d {
		dayBucket := c.OpenTime.UTC().Truncate(24 * time.Hour)
		if dayBucket.After(st.current1d.OpenTime) {
			finished := st.current1d
			finished.Closed = true
			st.closed1d.Push(finished)
			st.current1d = Candle{
				OpenTime:    dayBucket,
				CloseTime:   dayBucket.Add(24*time.Hour - time.Millisecond),
				Open:        c.Open,
				High:        c.High,
				Low:         c.Low,
				Close:       c.Close,
				Volume:      c.Volume,
				QuoteVolume: c.QuoteVolume,
			}
			st.todayOpen = c.Open
			st.recompute20dLocked()
		} else {
			if c.High > st.current1d.High {
				st.current1d.High = c.High
				if st.history20dReady && c.High > st.high20d {
					st.high20d = c.High
				}
			}
			if c.Low > 0 && (st.current1d.Low == 0 || c.Low < st.current1d.Low) {
				st.current1d.Low = c.Low
				if st.history20dReady && c.Low < st.low20d {
					st.low20d = c.Low
				}
			}
			st.current1d.Close = c.Close
		}
	}

	if c.Closed {
		st.closed1m.Push(c)
		if b3, ok := st.agg3m.Add1m(c); ok {
			st.closed3m.Push(b3)
		}
		if b5, ok := st.agg5m.Add1m(c); ok {
			st.closed5m.Push(b5)
		}
		if b10, ok := st.agg10m.Add1m(c); ok {
			st.closed10m.Push(b10)
		}
		if b30, ok := st.agg30m.Add1m(c); ok {
			st.closed30m.Push(b30)
			st.closed30mVersion++
		}
	}
	return isNewMinute
}

// Seed1d loads historical daily klines (including the current open daily candle at the end).
func (h *Hub) Seed1d(symbol string, candles []Candle) {
	if len(candles) == 0 {
		return
	}
	st := h.getOrCreate(symbol)
	st.mu.Lock()
	defer st.mu.Unlock()

	now := time.Now().UTC()
	var closed []Candle
	for i, c := range candles {
		if i == len(candles)-1 && c.CloseTime.After(now) {
			c.Closed = false
			st.current1d = c
			st.hasCurrent1d = true
			st.todayOpen = c.Open
		} else {
			c.Closed = true
			closed = append(closed, c)
		}
	}
	if !st.hasCurrent1d && len(closed) > 0 {
		st.todayOpen = closed[len(closed)-1].Open
	}
	st.closed1d.ReplaceAll(closed)
	st.recompute20dLocked()
}

// Seed30m loads historical 30m klines.
func (h *Hub) Seed30m(symbol string, candles []Candle) {
	if len(candles) == 0 {
		return
	}
	st := h.getOrCreate(symbol)
	st.mu.Lock()
	defer st.mu.Unlock()

	now := time.Now().UTC()
	var closed []Candle
	for i, c := range candles {
		if i == len(candles)-1 && c.CloseTime.After(now) {
			continue
		}
		c.Closed = true
		closed = append(closed, c)
	}
	st.closed30m.ReplaceAll(closed)
	st.closed30mVersion++
	st.history30mReady = len(closed) >= 20
}

// Seed1m loads historical 1m klines, merges any newer live WS bars already closed,
// and immediately aggregates closed 3m, 10m, and pending 30m bars.
func (h *Hub) Seed1m(symbol string, candles []Candle) {
	if len(candles) == 0 {
		return
	}
	st := h.getOrCreate(symbol)
	st.mu.Lock()
	defer st.mu.Unlock()

	now := time.Now().UTC()
	existingClosed := st.closed1m.Slice()
	var merged []Candle
	var lastSeedOpen time.Time

	for i, c := range candles {
		if i == len(candles)-1 && c.CloseTime.After(now) {
			if !st.hasCurrent1m || c.OpenTime.After(st.current1m.OpenTime) {
				c.Closed = false
				st.current1m = c
				st.hasCurrent1m = true
				if st.lastPrice == 0 {
					st.lastPrice = c.Close
				}
			}
			continue
		}
		c.Closed = true
		merged = append(merged, c)
		lastSeedOpen = c.OpenTime
	}

	// Preserve any newer closed 1m candles that arrived from WS during warmup.
	for _, ex := range existingClosed {
		if lastSeedOpen.IsZero() || ex.OpenTime.After(lastSeedOpen) {
			merged = append(merged, ex)
		}
	}

	var last30mOpen time.Time
	if last30, ok := st.closed30m.Last(); ok {
		last30mOpen = last30.OpenTime
	}

	st.agg3m = aggBuilder{period: 3 * time.Minute}
	st.agg5m = aggBuilder{period: 5 * time.Minute}
	st.agg10m = aggBuilder{period: 10 * time.Minute}
	st.agg30m = aggBuilder{period: 30 * time.Minute}

	var closed3m []Candle
	var closed5m []Candle
	var closed10m []Candle
	for _, c := range merged {
		if b3, ok := st.agg3m.Add1m(c); ok {
			closed3m = append(closed3m, b3)
		}
		if b5, ok := st.agg5m.Add1m(c); ok {
			closed5m = append(closed5m, b5)
		}
		if b10, ok := st.agg10m.Add1m(c); ok {
			closed10m = append(closed10m, b10)
		}
		if last30mOpen.IsZero() || c.OpenTime.After(last30mOpen.Add(30*time.Minute-time.Millisecond)) {
			if b30, ok := st.agg30m.Add1m(c); ok {
				st.closed30m.Push(b30)
				st.closed30mVersion++
			}
		}
	}

	st.closed1m.ReplaceAll(merged)
	st.closed3m.ReplaceAll(closed3m)
	st.closed5m.ReplaceAll(closed5m)
	st.closed10m.ReplaceAll(closed10m)
}

func (h *Hub) Snapshot(symbol string) (Snapshot, bool) {
	h.mu.RLock()
	st, ok := h.states[symbol]
	h.mu.RUnlock()
	if !ok {
		return Snapshot{}, false
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	return st.snapshotLocked(), true
}

func (h *Hub) LastPrice(symbol string) (float64, bool) {
	h.mu.RLock()
	st, ok := h.states[symbol]
	h.mu.RUnlock()
	if !ok {
		return 0, false
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.lastPrice <= 0 {
		return 0, false
	}
	return st.lastPrice, true
}
