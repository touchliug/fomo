package binance

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"fomo/internal/market"
)

func TestPrecisionFormatting(t *testing.T) {
	f := market.SymbolFilter{
		Symbol:      "AGTUSDT",
		TickSize:    0.00001,
		StepSize:    1.0,
		MinQty:      1.0,
		MinNotional: 5.0,
	}

	px, pxStr, err := FormatPrice(0.035494, f)
	if err != nil || pxStr != "0.03549" || px != 0.03549 {
		t.Fatalf("unexpected price format: px=%.6f str=%q err=%v", px, pxStr, err)
	}

	qty, qtyStr, err := FormatQuantity(300.0, 0.00934, f)
	if err != nil || qtyStr != "32119" || qty != 32119 {
		t.Fatalf("unexpected qty format: qty=%.2f str=%q err=%v", qty, qtyStr, err)
	}

	// Below MinNotional should fail
	if _, _, err := FormatQuantity(2.0, 0.01, f); err == nil {
		t.Fatalf("expected error for notional < minNotional")
	}
}

func TestTradeClientHedgeModeAndSigning(t *testing.T) {
	var seenPosSide, seenReduceOnly, seenSig, seenKey string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v1/time":
			_, _ = w.Write([]byte(`{"serverTime":1766320000000}`))
		case "/fapi/v1/positionSide/dual":
			_, _ = w.Write([]byte(`{"dualSidePosition":true}`))
		case "/fapi/v2/balance":
			_, _ = w.Write([]byte(`[{"asset":"USDT","balance":"1234.56","availableBalance":"1000.00"}]`))
		case "/fapi/v1/order":
			q := r.URL.Query()
			seenPosSide = q.Get("positionSide")
			seenReduceOnly = q.Get("reduceOnly")
			seenSig = q.Get("signature")
			seenKey = r.Header.Get("X-MBX-APIKEY")
			_, _ = w.Write([]byte(`{"orderId":998877,"clientOrderId":"FOMO-1","symbol":"AGTUSDT","side":"SELL","positionSide":"SHORT","type":"MARKET","status":"FILLED","avgPrice":"0.035","executedQty":"5714"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tc, err := NewTradeClient(srv.URL, "test-key", "test-secret", "")
	if err != nil {
		t.Fatalf("new trade client: %v", err)
	}
	dual, err := tc.CheckHedgeMode(context.Background())
	if err != nil || !dual {
		t.Fatalf("expected dualSidePosition=true, got %v err=%v", dual, err)
	}
	bal, avail, err := tc.GetUSDTBalance(context.Background())
	if err != nil || bal != 1234.56 || avail != 1000.0 {
		t.Fatalf("unexpected balance: %.2f / %.2f err=%v", bal, avail, err)
	}

	resp, err := tc.PlaceOrder(context.Background(), OrderParams{
		Symbol:           "AGTUSDT",
		Side:             "SELL",
		PositionSide:     "SHORT",
		Type:             "MARKET",
		Quantity:         "5714",
		NewClientOrderID: "FOMO-1",
	})
	if err != nil || resp.OrderID != 998877 {
		t.Fatalf("place order failed: %+v err=%v", resp, err)
	}
	if seenPosSide != "SHORT" || seenReduceOnly != "" || seenSig == "" || seenKey != "test-key" {
		t.Fatalf("hedge mode / auth header check failed: posSide=%q reduceOnly=%q sigLen=%d key=%q", seenPosSide, seenReduceOnly, len(seenSig), seenKey)
	}
}

func TestUserDataStreamDispatch(t *testing.T) {
	var got OrderTradeEvent
	uds := NewUserDataStream(nil, "wss://fstream.binance.com/market", "", func(ev OrderTradeEvent) {
		got = ev
	})
	payload := []byte(`{"e":"ORDER_TRADE_UPDATE","E":1766320000000,"o":{"s":"AGTUSDT","c":"FOMO-SL-1","S":"BUY","o":"STOP_MARKET","x":"TRADE","X":"FILLED","i":123456,"q":"5000","L":"0.036","ap":"0.036","z":"5000","n":"0.072","rp":"-4.5","ps":"SHORT"}}`)
	if expired := uds.dispatch(payload); expired {
		t.Fatalf("ORDER_TRADE_UPDATE should not signal listenKeyExpired")
	}
	if got.Symbol != "AGTUSDT" || got.OrderID != 123456 || got.PositionSide != "SHORT" || got.OrderType != "STOP_MARKET" || got.RealizedPnL != -4.5 {
		t.Fatalf("unexpected UDS event: %+v", got)
	}

	if expired := uds.dispatch([]byte(`{"e":"listenKeyExpired","E":1766320005000}`)); !expired {
		t.Fatalf("expected listenKeyExpired to return true")
	}

	// Verify ALGO_UPDATE dispatch for Binance Algo Order API conditional stops
	algoPayload := []byte(`{"e":"ALGO_UPDATE","E":1766320009000,"o":{"caid":"FOMO-SL-1","aid":987654,"s":"AGTUSDT","S":"BUY","ps":"SHORT","o":"STOP_MARKET","X":"CANCELED","q":"5000"}}`)
	if expired := uds.dispatch(algoPayload); expired {
		t.Fatalf("ALGO_UPDATE should not signal listenKeyExpired")
	}
	if got.EventType != "ALGO_UPDATE" || got.AlgoID != 987654 || got.OrderStatus != "CANCELED" || got.PositionSide != "SHORT" {
		t.Fatalf("unexpected ALGO_UPDATE event: %+v", got)
	}
}
