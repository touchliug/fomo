package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"fomo/internal/market"
)

type Client struct {
	baseURL    string
	httpClient *http.Client
}

func NewClient(baseURL, proxyURL string) (*Client, error) {
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     60 * time.Second,
	}
	if strings.TrimSpace(proxyURL) != "" {
		u, err := url.Parse(proxyURL)
		if err != nil {
			return nil, fmt.Errorf("parse proxy_url %q: %w", proxyURL, err)
		}
		transport.Proxy = http.ProxyURL(u)
	}
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{
			Timeout:   15 * time.Second,
			Transport: transport,
		},
	}, nil
}

type exchangeInfoResp struct {
	Symbols []struct {
		Symbol       string `json:"symbol"`
		Status       string `json:"status"`
		ContractType string `json:"contractType"`
		QuoteAsset   string `json:"quoteAsset"`
		Filters      []struct {
			FilterType  string `json:"filterType"`
			TickSize    string `json:"tickSize"`
			StepSize    string `json:"stepSize"`
			MinQty      string `json:"minQty"`
			Notional    string `json:"notional"`
			MinNotional string `json:"minNotional"`
		} `json:"filters"`
	} `json:"symbols"`
}

// GetUSDTPerpetuals returns all active USDT-margined perpetual contracts and their precision filters.
func (c *Client) GetUSDTPerpetuals(ctx context.Context) (map[string]market.SymbolFilter, error) {
	var resp exchangeInfoResp
	if err := c.getJSON(ctx, "/fapi/v1/exchangeInfo", nil, &resp); err != nil {
		return nil, err
	}
	out := make(map[string]market.SymbolFilter, len(resp.Symbols))
	for _, s := range resp.Symbols {
		if s.Status != "TRADING" || s.ContractType != "PERPETUAL" || s.QuoteAsset != "USDT" {
			continue
		}
		f := market.SymbolFilter{Symbol: s.Symbol}
		for _, flt := range s.Filters {
			switch flt.FilterType {
			case "PRICE_FILTER":
				f.TickSize = parseFloat(flt.TickSize)
			case "LOT_SIZE":
				f.StepSize = parseFloat(flt.StepSize)
				f.MinQty = parseFloat(flt.MinQty)
			case "MIN_NOTIONAL":
				if v := parseFloat(flt.Notional); v > 0 {
					f.MinNotional = v
				} else {
					f.MinNotional = parseFloat(flt.MinNotional)
				}
			}
		}
		out[s.Symbol] = f
	}
	return out, nil
}

type rawTicker24h struct {
	Symbol             string `json:"symbol"`
	LastPrice          string `json:"lastPrice"`
	OpenPrice          string `json:"openPrice"`
	HighPrice          string `json:"highPrice"`
	LowPrice           string `json:"lowPrice"`
	Volume             string `json:"volume"`
	QuoteVolume        string `json:"quoteVolume"`
	PriceChangePercent string `json:"priceChangePercent"`
}

func (c *Client) Get24hTickers(ctx context.Context) ([]market.Ticker24h, error) {
	var raw []rawTicker24h
	if err := c.getJSON(ctx, "/fapi/v1/ticker/24hr", nil, &raw); err != nil {
		return nil, err
	}
	now := time.Now()
	out := make([]market.Ticker24h, 0, len(raw))
	for _, r := range raw {
		out = append(out, market.Ticker24h{
			Symbol:        r.Symbol,
			LastPrice:     parseFloat(r.LastPrice),
			OpenPrice:     parseFloat(r.OpenPrice),
			HighPrice:     parseFloat(r.HighPrice),
			LowPrice:      parseFloat(r.LowPrice),
			Volume:        parseFloat(r.Volume),
			QuoteVolume:   parseFloat(r.QuoteVolume),
			PriceChangePc: parseFloat(r.PriceChangePercent),
			EventTime:     now,
		})
	}
	return out, nil
}

// GetFundingRates fetches current perpetual funding rates for all symbols in a single lightweight call.
func (c *Client) GetFundingRates(ctx context.Context) (map[string]float64, error) {
	var raw []struct {
		Symbol          string `json:"symbol"`
		LastFundingRate string `json:"lastFundingRate"`
	}
	if err := c.getJSON(ctx, "/fapi/v1/premiumIndex", nil, &raw); err != nil {
		return nil, err
	}
	out := make(map[string]float64, len(raw))
	for _, r := range raw {
		if r.Symbol != "" {
			out[r.Symbol] = parseFloat(r.LastFundingRate)
		}
	}
	return out, nil
}

// GetKlines fetches historical candlesticks for a symbol and interval (e.g. "1m", "30m", "1d").
func (c *Client) GetKlines(ctx context.Context, symbol, interval string, limit int) ([]market.Candle, error) {
	q := url.Values{}
	q.Set("symbol", symbol)
	q.Set("interval", interval)
	q.Set("limit", strconv.Itoa(limit))

	var raw [][]any
	if err := c.getJSON(ctx, "/fapi/v1/klines", q, &raw); err != nil {
		return nil, err
	}
	out := make([]market.Candle, 0, len(raw))
	for _, row := range raw {
		if len(row) < 8 {
			continue
		}
		openMs := int64(toFloat(row[0]))
		closeMs := int64(toFloat(row[6]))
		out = append(out, market.Candle{
			OpenTime:    time.UnixMilli(openMs).UTC(),
			CloseTime:   time.UnixMilli(closeMs).UTC(),
			Open:        toFloat(row[1]),
			High:        toFloat(row[2]),
			Low:         toFloat(row[3]),
			Close:       toFloat(row[4]),
			Volume:      toFloat(row[5]),
			QuoteVolume: toFloat(row[7]),
			Closed:      true,
		})
	}
	return out, nil
}

func (c *Client) getJSON(ctx context.Context, path string, query url.Values, dst any) error {
	endpoint := c.baseURL + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return err
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt+1) * 500 * time.Millisecond):
				continue
			}
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == 418 {
			lastErr = fmt.Errorf("binance rate limited (%d): %s", resp.StatusCode, string(body))
			wait := time.Duration(attempt+2) * time.Second
			if ra := strings.TrimSpace(resp.Header.Get("Retry-After")); ra != "" {
				if sec, convErr := strconv.Atoi(ra); convErr == nil && sec > 0 {
					if sec > 60 {
						sec = 60
					}
					wait = time.Duration(sec) * time.Second
				}
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
				continue
			}
		}
		if wStr := resp.Header.Get("X-MBX-USED-WEIGHT-1M"); wStr != "" {
			if used, convErr := strconv.Atoi(strings.TrimSpace(wStr)); convErr == nil && used >= 1800 {
				// Proactively pace requests before hitting Binance's 2400/min hard ban threshold.
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(800 * time.Millisecond):
				}
			}
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("binance GET %s status %d: %s", path, resp.StatusCode, string(body))
		}
		if err := json.Unmarshal(body, dst); err != nil {
			return fmt.Errorf("decode %s: %w", path, err)
		}
		return nil
	}
	return lastErr
}

func parseFloat(s string) float64 {
	v, _ := strconv.ParseFloat(s, 64)
	return v
}

func toFloat(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case string:
		return parseFloat(x)
	default:
		return 0
	}
}
