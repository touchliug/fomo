package binance

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// OrderTradeEvent is the normalized Binance Futures ORDER_TRADE_UPDATE / ALGO_UPDATE payload.
type OrderTradeEvent struct {
	EventType     string // ORDER_TRADE_UPDATE | ALGO_UPDATE
	EventTime     time.Time
	Symbol        string
	ClientOrderID string
	OrderID       int64
	AlgoID        int64
	Side          string // BUY | SELL
	PositionSide  string // LONG | SHORT
	OrderType     string // MARKET | LIMIT | STOP_MARKET | TAKE_PROFIT_MARKET | TRAILING_STOP_MARKET
	OrigOrderType string // Original order type (o.ot), preserves STOP_MARKET/TP when triggered into MARKET
	ExecType      string // NEW | TRADE | CANCELED | EXPIRED
	OrderStatus   string // NEW | PARTIALLY_FILLED | FILLED | CANCELED | EXPIRED | TRIGGERED | FINISHED
	AvgPrice      float64
	LastPrice     float64
	OrigQty       float64
	LastFilledQty float64
	CumFilledQty  float64
	RealizedPnL   float64
	Commission    float64
}

// UserDataStream maintains the Binance Futures authenticated WebSocket for real-time fills and stops.
type UserDataStream struct {
	tradeClient *TradeClient
	wsBaseURL   string
	proxyURL    string
	onOrder     func(OrderTradeEvent)
}

func NewUserDataStream(tc *TradeClient, wsBaseURL, proxyURL string, onOrder func(OrderTradeEvent)) *UserDataStream {
	// Normalize wsBaseURL: strip trailing /market if present so we connect to wss://fstream.binance.com/ws/<key>
	base := strings.TrimRight(strings.TrimSpace(wsBaseURL), "/")
	base = strings.TrimSuffix(base, "/market")
	return &UserDataStream{
		tradeClient: tc,
		wsBaseURL:   base,
		proxyURL:    strings.TrimSpace(proxyURL),
		onOrder:     onOrder,
	}
}

func (u *UserDataStream) dialer() *websocket.Dialer {
	d := &websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		Proxy:            http.ProxyFromEnvironment,
	}
	if u.proxyURL != "" {
		if pu, err := url.Parse(u.proxyURL); err == nil {
			d.Proxy = http.ProxyURL(pu)
		}
	}
	return d
}

// Run blocks until ctx is canceled, maintaining listenKey keepalive and auto-reconnecting on drop.
func (u *UserDataStream) Run(ctx context.Context) {
	if u.tradeClient == nil || !u.tradeClient.HasCredentials() {
		return
	}
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		key, err := u.tradeClient.CreateListenKey(ctx)
		if err != nil {
			log.Printf("[UDS] create listenKey failed: %v (retry in %s)", err, backoff)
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

		endpoint := u.wsBaseURL + "/ws/" + key
		conn, _, err := u.dialer().DialContext(ctx, endpoint, nil)
		if err != nil {
			log.Printf("[UDS] connect failed: %v (retry in %s)", err, backoff)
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

		log.Printf("[UDS] connected to Binance User Data Stream")
		backoff = time.Second

		_ = conn.SetReadDeadline(time.Now().Add(90 * time.Second))
		conn.SetPongHandler(func(string) error {
			return conn.SetReadDeadline(time.Now().Add(90 * time.Second))
		})
		conn.SetPingHandler(func(appData string) error {
			_ = conn.SetReadDeadline(time.Now().Add(90 * time.Second))
			return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(5*time.Second))
		})

		done := make(chan struct{})
		go func() {
			pingTicker := time.NewTicker(25 * time.Second)
			keepTicker := time.NewTicker(25 * time.Minute)
			defer pingTicker.Stop()
			defer keepTicker.Stop()
			for {
				select {
				case <-done:
					return
				case <-ctx.Done():
					_ = conn.Close()
					return
				case <-pingTicker.C:
					_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
				case <-keepTicker.C:
					if err := u.tradeClient.KeepAliveListenKey(ctx); err != nil {
						log.Printf("[UDS] keepalive failed: %v (forcing reconnect)", err)
						_ = conn.Close()
						return
					}
				}
			}
		}()

		for {
			_, payload, err := conn.ReadMessage()
			if err != nil {
				if ctx.Err() == nil {
					log.Printf("[UDS] read error: %v (reconnecting)", err)
				}
				break
			}
			_ = conn.SetReadDeadline(time.Now().Add(90 * time.Second))
			if u.dispatch(payload) {
				log.Printf("[UDS] listenKeyExpired received, reconnecting with fresh listenKey")
				break
			}
		}

		close(done)
		_ = conn.Close()
	}
}

// dispatch handles a User Data Stream message and returns true if listenKeyExpired requires reconnect.
func (u *UserDataStream) dispatch(raw []byte) bool {
	var head struct {
		EventType string `json:"e"`
		EventTime int64  `json:"E"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		log.Printf("[UDS] decode error: %v", err)
		return false
	}
	if head.EventType == "listenKeyExpired" {
		return true
	}
	if u.onOrder == nil {
		return false
	}

	switch head.EventType {
	case "ORDER_TRADE_UPDATE":
		var msg struct {
			EventType string `json:"e"`
			EventTime int64  `json:"E"`
			Order     struct {
				Symbol        string `json:"s"`
				ClientID      string `json:"c"`
				Side          string `json:"S"`
				OrderType     string `json:"o"`
				OrigOrderType string `json:"ot"`
				ExecType      string `json:"x"`
				OrderStatus   string `json:"X"`
				OrderID       int64  `json:"i"`
				OrigQty       string `json:"q"`
				LastFilledQty string `json:"l"`
				LastPrice     string `json:"L"`
				AvgPrice      string `json:"ap"`
				CumFilledQty  string `json:"z"`
				Commission    string `json:"n"`
				RealizedPnL   string `json:"rp"`
				PositionSide  string `json:"ps"`
			} `json:"o"`
		}
		if err := json.Unmarshal(raw, &msg); err != nil {
			log.Printf("[UDS] ORDER_TRADE_UPDATE decode error: %v", err)
			return false
		}
		o := msg.Order
		u.onOrder(OrderTradeEvent{
			EventType:     "ORDER_TRADE_UPDATE",
			EventTime:     time.UnixMilli(msg.EventTime).UTC(),
			Symbol:        o.Symbol,
			ClientOrderID: o.ClientID,
			OrderID:       o.OrderID,
			Side:          o.Side,
			PositionSide:  o.PositionSide,
			OrderType:     o.OrderType,
			OrigOrderType: o.OrigOrderType,
			ExecType:      o.ExecType,
			OrderStatus:   o.OrderStatus,
			AvgPrice:      parseFloat(o.AvgPrice),
			LastPrice:     parseFloat(o.LastPrice),
			OrigQty:       parseFloat(o.OrigQty),
			LastFilledQty: parseFloat(o.LastFilledQty),
			CumFilledQty:  parseFloat(o.CumFilledQty),
			RealizedPnL:   parseFloat(o.RealizedPnL),
			Commission:    parseFloat(o.Commission),
		})
	case "ALGO_UPDATE":
		var msg struct {
			EventType string `json:"e"`
			EventTime int64  `json:"E"`
			Order     struct {
				ClientAlgoID string `json:"caid"`
				AlgoID       int64  `json:"aid"`
				Symbol       string `json:"s"`
				Side         string `json:"S"`
				PositionSide string `json:"ps"`
				OrderType    string `json:"o"`
				AlgoStatus   string `json:"X"`
				ActualOrder  string `json:"ai"`
				ActualPrice  string `json:"ap"`
				ActualQty    string `json:"aq"`
				Quantity     string `json:"q"`
			} `json:"o"`
		}
		if err := json.Unmarshal(raw, &msg); err != nil {
			log.Printf("[UDS] ALGO_UPDATE decode error: %v", err)
			return false
		}
		o := msg.Order
		u.onOrder(OrderTradeEvent{
			EventType:     "ALGO_UPDATE",
			EventTime:     time.UnixMilli(msg.EventTime).UTC(),
			Symbol:        o.Symbol,
			ClientOrderID: o.ClientAlgoID,
			AlgoID:        o.AlgoID,
			Side:          o.Side,
			PositionSide:  o.PositionSide,
			OrderType:     o.OrderType,
			OrderStatus:   o.AlgoStatus,
			AvgPrice:      parseFloat(o.ActualPrice),
			OrigQty:       parseFloat(o.Quantity),
			CumFilledQty:  parseFloat(o.ActualQty),
		})
	}
	return false
}
