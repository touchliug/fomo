package binance

import (
	"testing"
	"time"

	"fomo/internal/market"
)

func TestWSDispatchBinancePayloads(t *testing.T) {
	var gotTicker market.Ticker24h
	var gotKline market.Candle
	var gotSym string

	mgr := NewWSManager("wss://fstream.binance.com", "", 150, WSHandler{
		OnTicker: func(tk market.Ticker24h) {
			gotTicker = tk
		},
		OnKline1m: func(sym string, c market.Candle, _ time.Time) {
			gotSym = sym
			gotKline = c
		},
	})

	miniPayload := []byte(`{"stream":"!miniTicker@arr","data":[{"e":"24hrMiniTicker","E":1766320000000,"s":"BTCUSDT","c":"95000.5","o":"94000.0","h":"96000.0","l":"93500.0","v":"12345.6","q":"1170000000.0"}]}`)
	mgr.dispatch("test-mini", miniPayload)
	if gotTicker.Symbol != "BTCUSDT" || gotTicker.LastPrice != 95000.5 {
		t.Fatalf("miniTicker decode failed: %+v", gotTicker)
	}

	klinePayload := []byte(`{"stream":"agtusdt@kline_1m","data":{"e":"kline","E":1766320005000,"s":"AGTUSDT","k":{"t":1766320000000,"T":1766320059999,"s":"AGTUSDT","i":"1m","f":100,"L":200,"o":"0.03123","c":"0.03549","h":"0.03558","l":"0.03122","v":"100000","n":101,"x":false,"q":"3440.5","V":"60000","Q":"2100.0","B":"0"}}}`)
	mgr.dispatch("test-kline", klinePayload)
	if gotSym != "AGTUSDT" || gotKline.Close != 0.03549 || gotKline.Low != 0.03122 || gotKline.Volume != 100000 || gotKline.QuoteVolume != 3440.5 {
		t.Fatalf("kline decode failed: sym=%s candle=%+v", gotSym, gotKline)
	}
}

func TestEncodeStreamName(t *testing.T) {
	if got := encodeStreamName("!miniTicker@arr"); got != "!miniTicker@arr" {
		t.Fatalf("miniTicker should stay verbatim, got %q", got)
	}
	if got := encodeStreamName("agtusdt@kline_1m"); got != "agtusdt@kline_1m" {
		t.Fatalf("ascii kline should stay verbatim, got %q", got)
	}
	got := encodeStreamName("龙虾usdt@kline_1m")
	if got == "龙虾usdt@kline_1m" || got[len(got)-len("usdt@kline_1m"):] != "usdt@kline_1m" {
		t.Fatalf("expected non-ASCII bytes percent-encoded while preserving suffix, got %q", got)
	}
}
