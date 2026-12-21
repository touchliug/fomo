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
	"time"

	"github.com/gorilla/websocket"

	"fomo/internal/market"
)

type WSHandler struct {
	OnTicker  func(market.Ticker24h)
	OnKline1m func(symbol string, candle market.Candle, eventTime time.Time)
}

type WSManager struct {
	wsBaseURL         string
	proxyURL          string
	maxStreamsPerConn int
	handler           WSHandler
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
	}
}

// Run starts the global !miniTicker@arr stream plus sharded <symbol>@kline_1m streams until ctx is canceled.
func (m *WSManager) Run(ctx context.Context, symbols []string) {
	var wg sync.WaitGroup

	// 1. All-market miniTicker stream
	wg.Add(1)
	go func() {
		defer wg.Done()
		m.runStreamLoop(ctx, "miniTicker", []string{"!miniTicker@arr"})
	}()

	// 2. Sharded 1m kline streams
	streams := make([]string, 0, len(symbols))
	for _, s := range symbols {
		streams = append(streams, strings.ToLower(s)+"@kline_1m")
	}
	shardIdx := 0
	for i := 0; i < len(streams); i += m.maxStreamsPerConn {
		end := i + m.maxStreamsPerConn
		if end > len(streams) {
			end = len(streams)
		}
		shard := streams[i:end]
		shardIdx++
		name := fmt.Sprintf("kline1m-shard-%d(%d)", shardIdx, len(shard))
		wg.Add(1)
		go func(shardName string, chunk []string) {
			defer wg.Done()
			m.runStreamLoop(ctx, shardName, chunk)
		}(name, shard)
	}

	wg.Wait()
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

func (m *WSManager) runStreamLoop(ctx context.Context, name string, streams []string) {
	endpoint := fmt.Sprintf("%s/stream?streams=%s", m.wsBaseURL, strings.Join(streams, "/"))
	backoff := time.Second

	for {
		if ctx.Err() != nil {
			return
		}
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

		log.Printf("[WS %s] connected (%d streams)", name, len(streams))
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
	if err := json.Unmarshal(raw, &env); err != nil || len(env.Data) == 0 {
		log.Printf("[WS %s] envelope decode err=%v dataLen=%d", name, err, len(env.Data))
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
