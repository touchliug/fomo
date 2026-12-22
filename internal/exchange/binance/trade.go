package binance

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// TradeClient executes authenticated Binance USD-M Futures REST calls (Hedge Mode).
type TradeClient struct {
	baseURL    string
	apiKey     string
	apiSecret  string
	httpClient *http.Client
	timeOffset atomic.Int64 // ms offset: serverTime - localTime
}

func NewTradeClient(baseURL, apiKey, apiSecret, proxyURL string) (*TradeClient, error) {
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        32,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     60 * time.Second,
	}
	if strings.TrimSpace(proxyURL) != "" {
		u, err := url.Parse(proxyURL)
		if err != nil {
			return nil, fmt.Errorf("parse proxy_url %q: %w", proxyURL, err)
		}
		transport.Proxy = http.ProxyURL(u)
	}
	return &TradeClient{
		baseURL:   strings.TrimRight(baseURL, "/"),
		apiKey:    strings.TrimSpace(apiKey),
		apiSecret: strings.TrimSpace(apiSecret),
		httpClient: &http.Client{
			Timeout:   10 * time.Second,
			Transport: transport,
		},
	}, nil
}

func (c *TradeClient) HasCredentials() bool {
	return c != nil && c.apiKey != "" && c.apiSecret != ""
}

// SyncTime aligns local timestamps with Binance Futures server time to avoid -1021 errors.
func (c *TradeClient) SyncTime(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/fapi/v1/time", nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var res struct {
		ServerTime int64 `json:"serverTime"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return err
	}
	if res.ServerTime > 0 {
		c.timeOffset.Store(res.ServerTime - time.Now().UnixMilli())
	}
	return nil
}

func (c *TradeClient) timestampMs() int64 {
	return time.Now().UnixMilli() + c.timeOffset.Load()
}

func (c *TradeClient) sign(query string) string {
	mac := hmac.New(sha256.New, []byte(c.apiSecret))
	_, _ = mac.Write([]byte(query))
	return hex.EncodeToString(mac.Sum(nil))
}

func (c *TradeClient) doSigned(ctx context.Context, method, path string, params url.Values, dst any) error {
	if !c.HasCredentials() {
		return fmt.Errorf("binance API credentials not configured")
	}
	if params == nil {
		params = url.Values{}
	}
	params.Set("recvWindow", "5000")
	params.Set("timestamp", strconv.FormatInt(c.timestampMs(), 10))
	encoded := params.Encode()
	sig := c.sign(encoded)
	endpoint := c.baseURL + path + "?" + encoded + "&signature=" + sig

	req, err := http.NewRequestWithContext(ctx, method, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-MBX-APIKEY", c.apiKey)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		return readErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("binance %s %s status %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if dst != nil && len(body) > 0 {
		if err := json.Unmarshal(body, dst); err != nil {
			return fmt.Errorf("decode %s: %w (%s)", path, err, string(body))
		}
	}
	return nil
}

// CheckHedgeMode verifies the Binance Futures account has dualSidePosition=true (双向持仓).
func (c *TradeClient) CheckHedgeMode(ctx context.Context) (bool, error) {
	var resp struct {
		DualSidePosition bool `json:"dualSidePosition"`
	}
	if err := c.doSigned(ctx, http.MethodGet, "/fapi/v1/positionSide/dual", nil, &resp); err != nil {
		return false, err
	}
	return resp.DualSidePosition, nil
}

// GetUSDTBalance returns (walletBalance, availableBalance) for USDT in Futures account.
func (c *TradeClient) GetUSDTBalance(ctx context.Context) (float64, float64, error) {
	var balances []struct {
		Asset            string `json:"asset"`
		Balance          string `json:"balance"`
		AvailableBalance string `json:"availableBalance"`
	}
	if err := c.doSigned(ctx, http.MethodGet, "/fapi/v2/balance", nil, &balances); err != nil {
		return 0, 0, err
	}
	for _, b := range balances {
		if b.Asset == "USDT" {
			return parseFloat(b.Balance), parseFloat(b.AvailableBalance), nil
		}
	}
	return 0, 0, nil
}

func (c *TradeClient) SetLeverage(ctx context.Context, symbol string, leverage int) error {
	if leverage <= 0 {
		return nil
	}
	q := url.Values{}
	q.Set("symbol", symbol)
	q.Set("leverage", strconv.Itoa(leverage))
	return c.doSigned(ctx, http.MethodPost, "/fapi/v1/leverage", q, nil)
}

type OrderParams struct {
	Symbol           string
	Side             string // BUY | SELL
	PositionSide     string // LONG | SHORT (required for Hedge Mode; never combine with reduceOnly)
	Type             string // MARKET | LIMIT | STOP_MARKET
	Quantity         string
	Price            string
	StopPrice        string
	TimeInForce      string // GTC | GTX
	WorkingType      string // MARK_PRICE | CONTRACT_PRICE
	NewClientOrderID string
	NewOrderRespType string // ACK | RESULT
}

type OrderResponse struct {
	OrderID       int64  `json:"orderId"`
	ClientOrderID string `json:"clientOrderId"`
	Symbol        string `json:"symbol"`
	Side          string `json:"side"`
	PositionSide  string `json:"positionSide"`
	Type          string `json:"type"`
	Status        string `json:"status"`
	AvgPrice      string `json:"avgPrice"`
	Price         string `json:"price"`
	StopPrice     string `json:"stopPrice"`
	OrigQty       string `json:"origQty"`
	ExecutedQty   string `json:"executedQty"`
	CumQuote      string `json:"cumQuote"`
}

func (o OrderResponse) AvgPriceFloat() float64 {
	if v := parseFloat(o.AvgPrice); v > 0 {
		return v
	}
	return parseFloat(o.Price)
}

func (o OrderResponse) ExecutedQtyFloat() float64 {
	return parseFloat(o.ExecutedQty)
}

func (c *TradeClient) PlaceOrder(ctx context.Context, p OrderParams) (OrderResponse, error) {
	q := url.Values{}
	q.Set("symbol", p.Symbol)
	q.Set("side", p.Side)
	if p.PositionSide != "" {
		q.Set("positionSide", p.PositionSide)
	}
	q.Set("type", p.Type)
	if p.Quantity != "" {
		q.Set("quantity", p.Quantity)
	}
	if p.Price != "" {
		q.Set("price", p.Price)
	}
	if p.StopPrice != "" {
		q.Set("stopPrice", p.StopPrice)
	}
	if p.TimeInForce != "" {
		q.Set("timeInForce", p.TimeInForce)
	}
	if p.WorkingType != "" {
		q.Set("workingType", p.WorkingType)
	}
	if p.NewClientOrderID != "" {
		q.Set("newClientOrderId", p.NewClientOrderID)
	}
	if p.NewOrderRespType != "" {
		q.Set("newOrderRespType", p.NewOrderRespType)
	}
	var resp OrderResponse
	err := c.doSigned(ctx, http.MethodPost, "/fapi/v1/order", q, &resp)
	return resp, err
}

func (c *TradeClient) QueryOrder(ctx context.Context, symbol string, orderID int64, clientOrderID string) (OrderResponse, error) {
	q := url.Values{}
	q.Set("symbol", symbol)
	if orderID > 0 {
		q.Set("orderId", strconv.FormatInt(orderID, 10))
	} else if clientOrderID != "" {
		q.Set("origClientOrderId", clientOrderID)
	}
	var resp OrderResponse
	err := c.doSigned(ctx, http.MethodGet, "/fapi/v1/order", q, &resp)
	return resp, err
}

func (c *TradeClient) CancelOrder(ctx context.Context, symbol string, orderID int64, clientOrderID string) error {
	q := url.Values{}
	q.Set("symbol", symbol)
	if orderID > 0 {
		q.Set("orderId", strconv.FormatInt(orderID, 10))
	} else if clientOrderID != "" {
		q.Set("origClientOrderId", clientOrderID)
	}
	return c.doSigned(ctx, http.MethodDelete, "/fapi/v1/order", q, nil)
}

type PositionRisk struct {
	Symbol           string `json:"symbol"`
	PositionSide     string `json:"positionSide"` // LONG | SHORT
	PositionAmt      string `json:"positionAmt"`
	EntryPrice       string `json:"entryPrice"`
	MarkPrice        string `json:"markPrice"`
	UnRealizedProfit string `json:"unRealizedProfit"`
	Leverage         string `json:"leverage"`
}

func (p PositionRisk) AmtFloat() float64 { return parseFloat(p.PositionAmt) }

func (c *TradeClient) GetPositionRisk(ctx context.Context) ([]PositionRisk, error) {
	var resp []PositionRisk
	if err := c.doSigned(ctx, http.MethodGet, "/fapi/v2/positionRisk", nil, &resp); err != nil {
		return nil, err
	}
	return resp, nil
}

func (c *TradeClient) GetOpenOrders(ctx context.Context, symbol string) ([]OrderResponse, error) {
	q := url.Values{}
	if symbol != "" {
		q.Set("symbol", symbol)
	}
	var resp []OrderResponse
	if err := c.doSigned(ctx, http.MethodGet, "/fapi/v1/openOrders", q, &resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// CreateListenKey requests a new Binance Futures User Data Stream listenKey.
func (c *TradeClient) CreateListenKey(ctx context.Context) (string, error) {
	if !c.HasCredentials() {
		return "", fmt.Errorf("binance API credentials not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/fapi/v1/listenKey", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("X-MBX-APIKEY", c.apiKey)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("create listenKey status %d: %s", resp.StatusCode, string(body))
	}
	var out struct {
		ListenKey string `json:"listenKey"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", err
	}
	return out.ListenKey, nil
}

// KeepAliveListenKey extends the active User Data Stream listenKey by 60 minutes.
func (c *TradeClient) KeepAliveListenKey(ctx context.Context) error {
	if !c.HasCredentials() {
		return fmt.Errorf("binance API credentials not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+"/fapi/v1/listenKey", nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-MBX-APIKEY", c.apiKey)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("keepalive listenKey status %d: %s", resp.StatusCode, string(body))
	}
	return nil
}
