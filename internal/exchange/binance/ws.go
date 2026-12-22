package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"fomo/internal/market"
)

type WSHandler struct {
	OnTicker  func(market.Ticker24h)
	OnKline1m func(symbol string, candle market.Candle, eventTime time.Time)
}

type wsShard struct {
	name    string
	mu      sync.Mutex
	streams []string
	subCh   chan []string
}

func (s *wsShard) snapshotStreams() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.streams))
	copy(out, s.streams)
	return out
}

func (s *wsShard) tryAdd(newStreams []string, maxCap int) bool {
	s.mu.Lock()
	if len(s.streams)+len(newStreams) > maxCap {
		s.mu.Unlock()
		return false
	}
	s.streams = append(s.streams, newStreams...)
	s.mu.Unlock()
	select {
	case s.subCh <- newStreams:
	default:
	}
	return true
}

type WSManager struct {
	wsBaseURL         string
	proxyURL          string
	maxStreamsPerConn int
	handler           WSHandler

	mu         sync.Mutex
	runCtx     context.Context
	stopping   bool
	subscribed map[string]bool
	shards     []*wsShard
	wg         sync.WaitGroup
	reqID      atomic.Int64
}

func NewWSManager(wsBaseURL, proxyURL string, maxStreamsPerConn int, handler WSHandler) *WSManager {
	if maxStreamsPerConn <= 0 {
		maxStreamsPerConn = 150
	}
	return &WSManager{
		wsBaseURL:         strings.TrimRight(wsBaseURL, "/"),
		proxyURL:          strings.TrimSpace(proxyURL),
		maxStreamsPerConn: maxStreamsPerConn,
		handler:           handler,
		subscribed:        make(map[string]bool),
	}
}

// Run starts the global !miniTicker@arr stream plus sharded <symbol>@kline_1m streams until ctx is canceled.
func (m *WSManager) Run(ctx context.Context, symbols []string) {
	m.mu.Lock()
	m.runCtx = ctx
	m.stopping = false
	m.mu.Unlock()

	go func() {
		<-ctx.Done()
		m.mu.Lock()
		m.stopping = true
		m.mu.Unlock()
	}()

	// 1. All-market miniTicker stream
	miniShard := &wsShard{
		name:    "miniTicker",
		streams: []string{"!miniTicker@arr"},
		subCh:   make(chan []string, 8),
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.runShardLoop(ctx, miniShard)
	}()

	// 2. Sharded 1m kline streams
	m.SubscribeSymbols(symbols...)

	m.wg.Wait()
}

// SubscribeSymbols dynamically subscribes additional symbols to <symbol>@kline_1m without restarting WSManager.
func (m *WSManager) SubscribeSymbols(symbols ...string) {
	m.mu.Lock()
	if m.stopping || (m.runCtx != nil && m.runCtx.Err() != nil) {
		m.mu.Unlock()
		return
	}
	var toAdd []string
	for _, s := range symbols {
		sym := strings.ToUpper(strings.TrimSpace(s))
		if sym == "" || m.subscribed[sym] {
			continue
		}
		m.subscribed[sym] = true
		toAdd = append(toAdd, strings.ToLower(sym)+"@kline_1m")
	}
	if len(toAdd) == 0 {
		m.mu.Unlock()
		return
	}

	ctx := m.runCtx
	if ctx == nil {
		ctx = context.Background()
	}

	// Try placing into existing shard if capacity allows; otherwise spawn new shard(s).
	if len(toAdd) <= m.maxStreamsPerConn {
		for _, sh := range m.shards {
			if sh.tryAdd(toAdd, m.maxStreamsPerConn) {
				m.mu.Unlock()
				log.Printf("[WS %s] dynamically subscribed %d stream(s)", sh.name, len(toAdd))
				return
			}
		}
	}

	var spawned []*wsShard
	for i := 0; i < len(toAdd); i += m.maxStreamsPerConn {
		end := i + m.maxStreamsPerConn
		if end > len(toAdd) {
			end = len(toAdd)
		}
		chunk := append([]string(nil), toAdd[i:end]...)
		shardIdx := len(m.shards) + 1
		sh := &wsShard{
			name:    fmt.Sprintf("kline1m-shard-%d(%d)", shardIdx, len(chunk)),
			streams: chunk,
			subCh:   make(chan []string, 16),
		}
		m.shards = append(m.shards, sh)
		spawned = append(spawned, sh)
	}
	for _, sh := range spawned {
		m.wg.Add(1)
		go func(shard *wsShard) {
			defer m.wg.Done()
			m.runShardLoop(ctx, shard)
		}(sh)
	}
	m.mu.Unlock()
}

func (m *WSManager) dialer() *websocket.Dialer {
	d := &websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		Proxy:            http.ProxyFromEnvironment,
	}
	if m.proxyURL != "" {
		if u, err := url.Parse(m.proxyURL); err == nil {
			d.Proxy = http.ProxyURL(u)
		}
	}
	return d
}

// encodeStreamName percent-encodes non-ASCII or space bytes while preserving Binance stream characters (!, @, _).
func encodeStreamName(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x80 || c <= 0x20 || c == '#' || c == '?' || c == '&' || c == '%' {
			fmt.Fprintf(&b, "%%%02X", c)
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func (m *WSManager) buildCombinedEndpoint(streams []string) string {
	encoded := make([]string, len(streams))
	for i, s := range streams {
		encoded[i] = encodeStreamName(s)
	}
	return fmt.Sprintf("%s/stream?streams=%s", m.wsBaseURL, strings.Join(encoded, "/"))
}

func (m *WSManager) runShardLoop(ctx context.Context, shard *wsShard) {
	name := shard.name
	backoff := time.Second

	for {
		if ctx.Err() != nil {
			return
		}
		curStreams := shard.snapshotStreams()
		endpoint := m.buildCombinedEndpoint(curStreams)
		conn, _, err := m.dialer().DialContext(ctx, endpoint, nil)
		if err != nil {
			log.Printf("[WS %s] connect failed: %v (retry in %s)", name, err, backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
				if backoff < 30*time.Second {
					backoff *= 2
				}
				continue
			}
		}

		log.Printf("[WS %s] connected (%d streams)", name, len(curStreams))
		backoff = time.Second

		_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		conn.SetPongHandler(func(string) error {
			return conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		})
		conn.SetPingHandler(func(appData string) error {
			_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
			return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(5*time.Second))
		})

		done := make(chan struct{})
		go func() {
			ticker := time.NewTicker(20 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-done:
					return
				case <-ctx.Done():
					_ = conn.Close()
					return
				case <-ticker.C:
					_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
				case extra := <-shard.subCh:
					if len(extra) == 0 {
						continue
					}
					req := map[string]any{
						"method": "SUBSCRIBE",
						"params": extra,
						"id":     m.reqID.Add(1),
					}
					_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
					if err := conn.WriteJSON(req); err != nil {
						log.Printf("[WS %s] dynamic SUBSCRIBE failed: %v", name, err)
					}
				}
			}
		}()

		msgCount := 0
		for {
			_, payload, err := conn.ReadMessage()
			if err != nil {
				if ctx.Err() == nil {
					log.Printf("[WS %s] read error: %v (reconnecting)", name, err)
				}
				break
			}
			msgCount++
			if msgCount == 1 {
				preview := string(payload)
				if len(preview) > 160 {
					preview = preview[:160] + "..."
				}
				log.Printf("[WS %s] first frame (%d bytes): %s", name, len(payload), preview)
			}
			_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
			m.dispatch(name, payload)
		}

		close(done)
		_ = conn.Close()

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
}

type combinedEnvelope struct {
	Stream string          `json:"stream"`
	Data   json.RawMessage `json:"data"`
}

type wsMiniTicker struct {
	EventType   string `json:"e"`
	EventTime   int64  `json:"E"`
	Symbol      string `json:"s"`
	Close       string `json:"c"`
	Open        string `json:"o"`
	High        string `json:"h"`
	Low         string `json:"l"`
	Volume      string `json:"v"`
	QuoteVolume string `json:"q"`
}

type wsKlineEvent struct {
	EventType string `json:"e"`
	EventTime int64  `json:"E"`
	Symbol    string `json:"s"`
	Kline     struct {
		StartTime        int64  `json:"t"`
		CloseTime        int64  `json:"T"`
		Symbol           string `json:"s"`
		Interval         string `json:"i"`
		FirstTradeID     int64  `json:"f"`
		LastTradeID      int64  `json:"L"`
		Open             string `json:"o"`
		Close            string `json:"c"`
		High             string `json:"h"`
		Low              string `json:"l"`
		Volume           string `json:"v"`
		TradeCount       int64  `json:"n"`
		IsClosed         bool   `json:"x"`
		QuoteVolume      string `json:"q"`
		TakerBuyVol      string `json:"V"`
		TakerBuyQuoteVol string `json:"Q"`
	} `json:"k"`
}

func (m *WSManager) dispatch(name string, raw []byte) {
	var env combinedEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		log.Printf("[WS %s] envelope decode err=%v", name, err)
		return
	}
	if len(env.Data) == 0 {
		// Control ack frame from dynamic SUBSCRIBE (e.g. {"result":null,"id":1})
		return
	}
	if env.Stream == "!miniTicker@arr" {
		if m.handler.OnTicker == nil {
			return
		}
		var arr []wsMiniTicker
		if err := json.Unmarshal(env.Data, &arr); err != nil {
			log.Printf("[WS %s] miniTicker decode err=%v", name, err)
			return
		}
		for _, item := range arr {
			open := parseFloat(item.Open)
			closePx := parseFloat(item.Close)
			chg := 0.0
			if open > 0 {
				chg = (closePx - open) / open * 100.0
			}
			m.handler.OnTicker(market.Ticker24h{
				Symbol:        item.Symbol,
				LastPrice:     closePx,
				OpenPrice:     open,
				HighPrice:     parseFloat(item.High),
				LowPrice:      parseFloat(item.Low),
				Volume:        parseFloat(item.Volume),
				QuoteVolume:   parseFloat(item.QuoteVolume),
				PriceChangePc: chg,
				EventTime:     time.UnixMilli(item.EventTime).UTC(),
			})
		}
		return
	}

	if strings.HasSuffix(env.Stream, "@kline_1m") {
		if m.handler.OnKline1m == nil {
			return
		}
		var ev wsKlineEvent
		if err := json.Unmarshal(env.Data, &ev); err != nil {
			log.Printf("[WS %s] kline decode err=%v", name, err)
			return
		}
		k := ev.Kline
		sym := ev.Symbol
		if sym == "" {
			sym = k.Symbol
		}
		c := market.Candle{
			OpenTime:    time.UnixMilli(k.StartTime).UTC(),
			CloseTime:   time.UnixMilli(k.CloseTime).UTC(),
			Open:        parseFloat(k.Open),
			High:        parseFloat(k.High),
			Low:         parseFloat(k.Low),
			Close:       parseFloat(k.Close),
			Volume:      parseFloat(k.Volume),
			QuoteVolume: parseFloat(k.QuoteVolume),
			Closed:      k.IsClosed,
		}
		m.handler.OnKline1m(sym, c, time.UnixMilli(ev.EventTime).UTC())
	}
}
