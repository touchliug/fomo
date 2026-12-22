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
	var algoTypes []string
	var canceledAlgos atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v1/marginType":
			_, _ = w.Write([]byte(`{"code":200,"msg":"success"}`))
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
		case "/fapi/v1/algoOrder":
			if r.Method == http.MethodDelete {
				canceledAlgos.Add(1)
				_, _ = w.Write([]byte(`{"algoId":2002,"algoStatus":"CANCELED"}`))
				return
			}
			typ := r.URL.Query().Get("type")
			algoTypes = append(algoTypes, typ)
			switch typ {
			case "STOP_MARKET":
				_, _ = w.Write([]byte(`{"algoId":2002,"clientAlgoId":"FOMO-SL","symbol":"AGTUSDT","side":"BUY","positionSide":"SHORT","orderType":"STOP_MARKET","algoStatus":"NEW","triggerPrice":"1.0250"}`))
			case "TAKE_PROFIT_MARKET":
				_, _ = w.Write([]byte(`{"algoId":2003,"clientAlgoId":"FOMO-TP","symbol":"AGTUSDT","side":"BUY","positionSide":"SHORT","orderType":"TAKE_PROFIT_MARKET","algoStatus":"NEW","triggerPrice":"0.9500"}`))
			case "TRAILING_STOP_MARKET":
				_, _ = w.Write([]byte(`{"algoId":2004,"clientAlgoId":"FOMO-TR","symbol":"AGTUSDT","side":"BUY","positionSide":"SHORT","orderType":"TRAILING_STOP_MARKET","algoStatus":"NEW"}`))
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
	cfg.Trading.TakeProfitPct = 5.0
	pos, err := live.OpenMarket(context.Background(), strategy.Signal{
		Symbol: "AGTUSDT",
		Type:   strategy.SignalPin1KUp,
		Side:   "SELL",
		Price:  1.0,
	}, 200.0, cfg)
	if err != nil {
		t.Fatalf("open market: %v", err)
	}
	if pos.StopOrderID != "2002" || pos.TPOrderID != "2003" || pos.TrailingOrderID != "2004" || pos.PositionSide != "SHORT" || len(orderTypes) != 1 || len(algoTypes) != 3 {
		t.Fatalf("expected MARKET + Algo(SL,TP,TRAILING), pos=%+v orders=%+v algos=%+v", pos, orderTypes, algoTypes)
	}

	// Simulate multi-fill UDS stop close (PARTIALLY_FILLED + FILLED) to verify cumulative PnL & commission
	live.HandleOrderTradeUpdate(context.Background(), binance.OrderTradeEvent{
		EventType:    "ORDER_TRADE_UPDATE",
		Symbol:       "AGTUSDT",
		OrderID:      2002,
		Side:         "BUY",
		PositionSide: "SHORT",
		OrderType:    "STOP_MARKET",
		ExecType:     "TRADE",
		OrderStatus:  "PARTIALLY_FILLED",
		AvgPrice:     1.025,
		CumFilledQty: 100,
		RealizedPnL:  -2.5,
		Commission:   0.04,
	}, cfg)
	live.HandleOrderTradeUpdate(context.Background(), binance.OrderTradeEvent{
		EventType:    "ORDER_TRADE_UPDATE",
		Symbol:       "AGTUSDT",
		OrderID:      2002,
		Side:         "BUY",
		PositionSide: "SHORT",
		OrderType:    "STOP_MARKET",
		ExecType:     "TRADE",
		OrderStatus:  "FILLED",
		AvgPrice:     1.025,
		CumFilledQty: 200,
		RealizedPnL:  -2.5,
		Commission:   0.04,
	}, cfg)

	if live.OpenCount() != 0 || closed == nil || closed.RealizedPnL >= -5.0 {
		t.Fatalf("expected cumulative multi-fill UDS stop close with fees, open=%d closed=%+v", live.OpenCount(), closed)
	}
	if canceledAlgos.Load() != 2 {
		t.Fatalf("expected residual TP and Trailing algo orders canceled, got %d", canceledAlgos.Load())
	}
}

func TestLiveExecutorEmergencyCloseWhenStopLossFails(t *testing.T) {
	var emergencyCloseCalls atomic.Int32
	var stopAttempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v1/marginType":
			_, _ = w.Write([]byte(`{"code":200,"msg":"success"}`))
		case "/fapi/v1/leverage":
			_, _ = w.Write([]byte(`{"leverage":5}`))
		case "/fapi/v1/order":
			typ := r.URL.Query().Get("type")
			side := r.URL.Query().Get("side")
			if typ == "MARKET" && side == "SELL" {
				_, _ = w.Write([]byte(`{"orderId":1001,"symbol":"AGTUSDT","side":"SELL","positionSide":"SHORT","type":"MARKET","status":"FILLED","avgPrice":"1.0000","executedQty":"200"}`))
				return
			}
			if typ == "MARKET" && side == "BUY" {
				emergencyCloseCalls.Add(1)
				_, _ = w.Write([]byte(`{"orderId":3003,"symbol":"AGTUSDT","side":"BUY","positionSide":"SHORT","type":"MARKET","status":"FILLED","avgPrice":"1.0300","executedQty":"200"}`))
				return
			}
		case "/fapi/v1/algoOrder":
			stopAttempts.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":-2021,"msg":"Order would immediately trigger"}`))
		}
	}))
	defer srv.Close()

	hub := market.NewHub()
	hub.SetFilters(map[string]market.SymbolFilter{
		"AGTUSDT": {Symbol: "AGTUSDT", TickSize: 0.0001, StepSize: 1.0, MinQty: 1.0, MinNotional: 5.0},
	})
	tc, _ := binance.NewTradeClient(srv.URL, "k", "s", "")

	var alertMsg string
	var emgClosed *CloseReceipt
	live, _ := NewLiveExecutor(tc, hub, nil, func(rec CloseReceipt) {
		cp := rec
		emgClosed = &cp
	}, nil, func(msg string) { alertMsg = msg })
	_, err := live.OpenMarket(context.Background(), strategy.Signal{
		Symbol: "AGTUSDT",
		Type:   strategy.SignalPin1KUp,
		Side:   "SELL",
		Price:  1.0,
	}, 200.0, config.DefaultConfig())
	if err == nil {
		t.Fatalf("expected error when stop-loss placement fails with -2021")
	}
	if stopAttempts.Load() != 1 {
		t.Fatalf("expected -2021 to abort retries immediately (1 attempt), got %d", stopAttempts.Load())
	}
	if emergencyCloseCalls.Load() != 1 || alertMsg == "" || live.OpenCount() != 0 || emgClosed == nil || emgClosed.RealizedPnL >= 0 {
		t.Fatalf("expected zero-delay emergency close + recorded PnL + alert, calls=%d open=%d closed=%+v alert=%q", emergencyCloseCalls.Load(), live.OpenCount(), emgClosed, alertMsg)
	}
}

func TestLiveExecutorPartialFillCancelAnd2011RaceProtection(t *testing.T) {
	var stopOrders atomic.Int32
	var limitOrdersPlaced atomic.Int32
	var cancelMode atomic.Int32 // 0 = -2011 filled race, 1 = HTTP 200 partial fill on cancel

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v1/marginType":
			_, _ = w.Write([]byte(`{"code":200,"msg":"success"}`))
		case "/fapi/v1/leverage":
			_, _ = w.Write([]byte(`{"leverage":5}`))
		case "/fapi/v1/order":
			if r.Method == http.MethodDelete {
				if cancelMode.Load() == 1 {
					_, _ = w.Write([]byte(`{"orderId":8001,"symbol":"ETHUSDT","side":"SELL","positionSide":"SHORT","type":"LIMIT","status":"CANCELED","avgPrice":"2025.0","executedQty":"0.5"}`))
					return
				}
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
				n := limitOrdersPlaced.Add(1)
				if n == 1 {
					_, _ = w.Write([]byte(`{"orderId":5001,"symbol":"AGTUSDT","side":"SELL","positionSide":"SHORT","type":"LIMIT","status":"NEW"}`))
				} else {
					_, _ = w.Write([]byte(`{"orderId":8001,"symbol":"ETHUSDT","side":"SELL","positionSide":"SHORT","type":"LIMIT","status":"NEW"}`))
				}
				return
			}
		case "/fapi/v1/algoOrder":
			if r.URL.Query().Get("type") == "STOP_MARKET" {
				n := stopOrders.Add(1)
				_, _ = w.Write([]byte(`{"algoId":` + string(rune('6'+n-1)) + `001,"orderType":"STOP_MARKET","algoStatus":"NEW"}`))
				return
			}
			_, _ = w.Write([]byte(`{"algoId":9001,"algoStatus":"NEW"}`))
		case "/fapi/v2/positionRisk":
			_, _ = w.Write([]byte(`[{"symbol":"BTCUSDT","positionSide":"LONG","positionAmt":"0.1","entryPrice":"50000"}]`))
		case "/fapi/v1/openAlgoOrders":
			_, _ = w.Write([]byte(`[]`))
		case "/fapi/v1/openOrders":
			_, _ = w.Write([]byte(`[{"orderId":9101,"clientOrderId":"FOMO-L-99","symbol":"ETHUSDT","side":"SELL","positionSide":"SHORT","type":"LIMIT","price":"2600","origQty":"0.3"}]`))
		case "/fapi/v1/time":
			_, _ = w.Write([]byte(`{"serverTime":1766320000000}`))
		case "/fapi/v1/positionSide/dual":
			_, _ = w.Write([]byte(`{"dualSidePosition":true}`))
		case "/fapi/v2/balance":
			_, _ = w.Write([]byte(`[{"asset":"USDT","balance":"5000","availableBalance":"4000"}]`))
		}
	}))
	defer srv.Close()

	hub := market.NewHub()
	hub.SetFilters(map[string]market.SymbolFilter{
		"AGTUSDT": {Symbol: "AGTUSDT", TickSize: 0.0001, StepSize: 1.0, MinQty: 1.0, MinNotional: 5.0},
		"ETHUSDT": {Symbol: "ETHUSDT", TickSize: 0.01, StepSize: 0.001, MinQty: 0.001, MinNotional: 5.0},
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
	cfg.Trading.TrailingStopPct = 0 // isolate stop-loss count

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

	// 3. Test HTTP 200 cancel with partial fill (executedQty > 0) -> must immediately protect!
	cancelMode.Store(1)
	lo2, err := live.UpsertLimitOrder(context.Background(), LimitOrder{
		Symbol:       "ETHUSDT",
		Strategy:     "ETH_MANUAL_LIMIT",
		Side:         "SELL",
		PositionSide: "SHORT",
		Price:        2025,
		Quantity:     1.0,
		NotionalUSDT: 2025,
		ManualClose:  true,
	}, cfg)
	if err != nil || lo2.OrderID != "8001" {
		t.Fatalf("eth limit failed: %+v err=%v", lo2, err)
	}
	_, err = live.UpsertLimitOrder(context.Background(), LimitOrder{
		Symbol:       "ETHUSDT",
		Strategy:     "ETH_MANUAL_LIMIT",
		Side:         "SELL",
		PositionSide: "SHORT",
		Price:        2050,
		Quantity:     1.0,
		NotionalUSDT: 2050,
		ManualClose:  true,
	}, cfg)
	if err == nil || stopOrders.Load() != 2 || !live.HasOpenSide("ETHUSDT", "SHORT") {
		t.Fatalf("expected HTTP 200 partial-fill cancel to immediately protect position; stops=%d err=%v", stopOrders.Load(), err)
	}

	// 4. Test partial fill + CANCELED via UDS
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
		EventType:     "ORDER_TRADE_UPDATE",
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
	if stopOrders.Load() != 3 || !live.HasOpenSide("AGTUSDT", "LONG") {
		t.Fatalf("expected partially-filled canceled limit to be protected with STOP_MARKET; stops=%d", stopOrders.Load())
	}

	// 5. Test SyncOnStartup recovers resting FOMO-L-* limits and Reconcile warns on untracked exchange position (BTCUSDT LONG)
	if err := live.SyncOnStartup(context.Background()); err != nil {
		t.Fatalf("sync on startup: %v", err)
	}
	if !live.HasLimit("ETHUSDT", "ETH_MANUAL_LIMIT") {
		t.Fatalf("expected SyncOnStartup to recover resting FOMO-L-99 limit order")
	}
	if len(alerts) == 0 {
		t.Fatalf("expected reconcile alert for untracked BTCUSDT LONG position")
	}
}
