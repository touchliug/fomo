package execution

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"

	"fomo/internal/config"
	"fomo/internal/exchange/binance"
	"fomo/internal/market"
	"fomo/internal/store"
	"fomo/internal/strategy"
)

func TestLiveExecutorHedgeModeOpenStopAndUDSSync(t *testing.T) {
	var orderTypes []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v1/leverage":
			_, _ = w.Write([]byte(`{"leverage":5}`))
		case "/fapi/v1/order":
			if r.Method == http.MethodDelete {
				_, _ = w.Write([]byte(`{"status":"CANCELED"}`))
				return
			}
			typ := r.URL.Query().Get("type")
			orderTypes = append(orderTypes, typ)
			if typ == "MARKET" {
				_, _ = w.Write([]byte(`{"orderId":1001,"clientOrderId":"FOMO-M","symbol":"AGTUSDT","side":"SELL","positionSide":"SHORT","type":"MARKET","status":"FILLED","avgPrice":"1.0000","executedQty":"200"}`))
				return
			}
			if typ == "STOP_MARKET" {
				_, _ = w.Write([]byte(`{"orderId":2002,"clientOrderId":"FOMO-SL","symbol":"AGTUSDT","side":"BUY","positionSide":"SHORT","type":"STOP_MARKET","status":"NEW","stopPrice":"1.0250"}`))
				return
			}
		}
	}))
	defer srv.Close()

	st, err := store.Open(filepath.Join(t.TempDir(), "live.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	hub := market.NewHub()
	hub.SetFilters(map[string]market.SymbolFilter{
		"AGTUSDT": {Symbol: "AGTUSDT", TickSize: 0.0001, StepSize: 1.0, MinQty: 1.0, MinNotional: 5.0},
	})
	tc, _ := binance.NewTradeClient(srv.URL, "k", "s", "")

	var closed *CloseReceipt
	live, err := NewLiveExecutor(tc, hub, st, func(rec CloseReceipt) {
		cp := rec
		closed = &cp
	}, nil, nil)
	if err != nil {
		t.Fatalf("new live: %v", err)
	}

	cfg := config.DefaultConfig()
	pos, err := live.OpenMarket(context.Background(), strategy.Signal{
		Symbol: "AGTUSDT",
		Type:   strategy.SignalPin1KUp,
		Side:   "SELL",
		Price:  1.0,
	}, 200.0, cfg)
	if err != nil {
		t.Fatalf("open market: %v", err)
	}
	if pos.StopOrderID != "2002" || pos.PositionSide != "SHORT" || len(orderTypes) != 2 || orderTypes[1] != "STOP_MARKET" {
		t.Fatalf("expected MARKET + atomic STOP_MARKET, pos=%+v types=%+v", pos, orderTypes)
	}

	// Simulate User Data Stream reporting STOP_MARKET filled
	live.HandleOrderTradeUpdate(context.Background(), binance.OrderTradeEvent{
		Symbol:       "AGTUSDT",
		OrderID:      2002,
		Side:         "BUY",
		PositionSide: "SHORT",
		OrderType:    "STOP_MARKET",
		OrderStatus:  "FILLED",
		AvgPrice:     1.025,
		CumFilledQty: 200,
		RealizedPnL:  -5.0,
		Commission:   0.08,
	}, cfg)

	if live.OpenCount() != 0 || closed == nil || closed.RealizedPnL >= 0 {
		t.Fatalf("expected UDS stop fill to close position, open=%d closed=%+v", live.OpenCount(), closed)
	}
}

func TestLiveExecutorEmergencyCloseWhenStopLossFails(t *testing.T) {
	var emergencyCloseCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v1/leverage":
			_, _ = w.Write([]byte(`{"leverage":5}`))
		case "/fapi/v1/order":
			typ := r.URL.Query().Get("type")
			side := r.URL.Query().Get("side")
			if typ == "MARKET" && side == "SELL" {
				_, _ = w.Write([]byte(`{"orderId":1001,"symbol":"AGTUSDT","side":"SELL","positionSide":"SHORT","type":"MARKET","status":"FILLED","avgPrice":"1.0000","executedQty":"200"}`))
				return
			}
			if typ == "STOP_MARKET" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"code":-2021,"msg":"Order would immediately trigger"}`))
				return
			}
			if typ == "MARKET" && side == "BUY" {
				emergencyCloseCalls.Add(1)
				_, _ = w.Write([]byte(`{"orderId":3003,"symbol":"AGTUSDT","side":"BUY","positionSide":"SHORT","type":"MARKET","status":"FILLED","avgPrice":"1.0100","executedQty":"200"}`))
				return
			}
		}
	}))
	defer srv.Close()

	hub := market.NewHub()
	hub.SetFilters(map[string]market.SymbolFilter{
		"AGTUSDT": {Symbol: "AGTUSDT", TickSize: 0.0001, StepSize: 1.0, MinQty: 1.0, MinNotional: 5.0},
	})
	tc, _ := binance.NewTradeClient(srv.URL, "k", "s", "")

	var alertMsg string
	live, _ := NewLiveExecutor(tc, hub, nil, nil, nil, func(msg string) { alertMsg = msg })
	_, err := live.OpenMarket(context.Background(), strategy.Signal{
		Symbol: "AGTUSDT",
		Type:   strategy.SignalPin1KUp,
		Side:   "SELL",
		Price:  1.0,
	}, 200.0, config.DefaultConfig())
	if err == nil {
		t.Fatalf("expected error when stop-loss placement fails 3x")
	}
	if emergencyCloseCalls.Load() != 1 || alertMsg == "" || live.OpenCount() != 0 {
		t.Fatalf("expected emergency close + alert, calls=%d open=%d alert=%q", emergencyCloseCalls.Load(), live.OpenCount(), alertMsg)
	}
}

func TestLiveExecutorPartialFillCancelAnd2011RaceProtection(t *testing.T) {
	var stopOrders atomic.Int32
	var limitOrdersPlaced atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v1/leverage":
			_, _ = w.Write([]byte(`{"leverage":5}`))
		case "/fapi/v1/order":
			if r.Method == http.MethodDelete {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"code":-2011,"msg":"Unknown order sent."}`))
				return
			}
			if r.Method == http.MethodGet {
				// Simulate old limit order filled right before cancel!
				_, _ = w.Write([]byte(`{"orderId":5001,"symbol":"AGTUSDT","side":"SELL","positionSide":"SHORT","type":"LIMIT","status":"FILLED","avgPrice":"1.1500","executedQty":"347"}`))
				return
			}
			typ := r.URL.Query().Get("type")
			if typ == "LIMIT" {
				limitOrdersPlaced.Add(1)
				_, _ = w.Write([]byte(`{"orderId":5001,"symbol":"AGTUSDT","side":"SELL","positionSide":"SHORT","type":"LIMIT","status":"NEW"}`))
				return
			}
			if typ == "STOP_MARKET" {
				stopOrders.Add(1)
				_, _ = w.Write([]byte(`{"orderId":6001,"symbol":"AGTUSDT","side":"BUY","positionSide":"SHORT","type":"STOP_MARKET","status":"NEW"}`))
				return
			}
		case "/fapi/v2/positionRisk":
			_, _ = w.Write([]byte(`[{"symbol":"BTCUSDT","positionSide":"LONG","positionAmt":"0.1","entryPrice":"50000"}]`))
		}
	}))
	defer srv.Close()

	hub := market.NewHub()
	hub.SetFilters(map[string]market.SymbolFilter{
		"AGTUSDT": {Symbol: "AGTUSDT", TickSize: 0.0001, StepSize: 1.0, MinQty: 1.0, MinNotional: 5.0},
	})
	tc, _ := binance.NewTradeClient(srv.URL, "k", "s", "")

	var alerts []string
	var filledPos *Position
	live, _ := NewLiveExecutor(tc, hub, nil, nil, func(p Position) {
		cp := p
		filledPos = &cp
	}, func(msg string) {
		alerts = append(alerts, msg)
	})
	cfg := config.DefaultConfig()

	// 1. Place initial moving limit order
	lo, err := live.UpsertLimitOrder(context.Background(), LimitOrder{
		Symbol:       "AGTUSDT",
		Strategy:     "DAILY_LIMIT_TIER2",
		Side:         "SELL",
		PositionSide: "SHORT",
		Price:        1.15,
		NotionalUSDT: 400,
	}, cfg)
	if err != nil || lo.OrderID != "5001" {
		t.Fatalf("initial limit failed: %+v err=%v", lo, err)
	}

	// 2. Try updating price -> Cancel returns -2011 -> QueryOrder sees FILLED -> must protect & NOT place duplicate LIMIT!
	_, err = live.UpsertLimitOrder(context.Background(), LimitOrder{
		Symbol:       "AGTUSDT",
		Strategy:     "DAILY_LIMIT_TIER2",
		Side:         "SELL",
		PositionSide: "SHORT",
		Price:        1.20,
		NotionalUSDT: 400,
	}, cfg)
	if err == nil {
		t.Fatalf("expected UpsertLimitOrder to abort re-place after old order filled")
	}
	if limitOrdersPlaced.Load() != 1 || stopOrders.Load() != 1 || live.OpenCount() != 1 || filledPos == nil {
		t.Fatalf("expected 1 limit placed, 1 stop placed, 1 open position; limits=%d stops=%d open=%d", limitOrdersPlaced.Load(), stopOrders.Load(), live.OpenCount())
	}

	// 3. Test partial fill + CANCELED on a separate limit order via UDS
	live.mu.Lock()
	live.limitOrders[limitKey("AGTUSDT", "PARTIAL")] = &LimitOrder{
		ClientOrderID: "CID-P",
		OrderID:       "7001",
		Symbol:        "AGTUSDT",
		Strategy:      "PARTIAL",
		Side:          "BUY",
		PositionSide:  "LONG",
		Price:         0.90,
		Quantity:      200,
	}
	live.mu.Unlock()

	live.HandleOrderTradeUpdate(context.Background(), binance.OrderTradeEvent{
		Symbol:        "AGTUSDT",
		ClientOrderID: "CID-P",
		OrderID:       7001,
		Side:          "BUY",
		PositionSide:  "LONG",
		OrderType:     "LIMIT",
		OrderStatus:   "CANCELED",
		AvgPrice:      0.90,
		CumFilledQty:  80, // partial fill before cancel!
	}, cfg)
	if stopOrders.Load() != 2 || !live.HasOpenSide("AGTUSDT", "LONG") {
		t.Fatalf("expected partially-filled canceled limit to be protected with STOP_MARKET; stops=%d", stopOrders.Load())
	}

	// 4. Test Reconcile warns on untracked exchange position (BTCUSDT LONG)
	if err := live.Reconcile(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(alerts) == 0 {
		t.Fatalf("expected reconcile alert for untracked BTCUSDT LONG position")
	}
}
