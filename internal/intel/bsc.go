package intel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"fomo/internal/config"
)

// ERC-20 Transfer(address indexed from, address indexed to, uint256 value) keccak256 topic.
const erc20TransferTopic = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

// DefaultCEXWallets lists common public BSC hot wallet addresses for deposit detection.
var DefaultCEXWallets = map[string]string{
	"0x8894e0a0c962cb723c1976a4421c95949be2d4e3": "Binance Hot Wallet 6",
	"0xe2fc31f816a9b94326492132018c3aecc4a93ae1": "Binance Hot Wallet 7",
	"0xf977814e90da44bfa03b6295a0616a897441acec": "Binance Hot Wallet 8",
	"0x28c6c06298d514db089934071355e5743bf21d60": "Binance Hot Wallet 14",
	"0x0d0707963952f2fba59dd06f2b425ace40b492fe": "Gate.io Hot Wallet",
	"0xf89d7b9c864f589bbf53a82105107622b35eaa40": "Bybit Hot Wallet",
	"0x6cc5f688a315f3dc28a7781717a9a798a59fda7b": "OKX Hot Wallet",
}

// LargeTransferEvent captures a detected on-chain CEX deposit alert.
type LargeTransferEvent struct {
	Timestamp   time.Time `json:"timestamp"`
	Symbol      string    `json:"symbol"`
	TokenAddr   string    `json:"token_address"`
	From        string    `json:"from"`
	To          string    `json:"to"`
	ToLabel     string    `json:"to_label"`
	Amount      float64   `json:"amount"`
	ValueUSD    float64   `json:"value_usd"`
	TxHash      string    `json:"tx_hash"`
	BlockNumber uint64    `json:"block_number"`
}

// BSCWatcher polls BSC JSON-RPC eth_getLogs for large ERC-20 transfers into CEX hot wallets.
type BSCWatcher struct {
	mu          sync.RWMutex
	cfgFn       func() config.BSCConfig
	priceLookup func(symbol string) (float64, bool)
	onAlert     func(string)
	client      *http.Client
	lastBlock   uint64
	seen        map[string]time.Time
	recent      []LargeTransferEvent
	lastPoll    time.Time
	lastErr     string
}

func NewBSCWatcher(cfgFn func() config.BSCConfig, priceLookup func(string) (float64, bool), onAlert func(string)) *BSCWatcher {
	proxyURL := ""
	if cfgFn != nil {
		proxyURL = cfgFn().ProxyURL
	}
	transport := &http.Transport{
		Proxy:           http.ProxyFromEnvironment,
		MaxIdleConns:    8,
		IdleConnTimeout: 60 * time.Second,
	}
	if strings.TrimSpace(proxyURL) != "" {
		if u, err := url.Parse(strings.TrimSpace(proxyURL)); err == nil {
			transport.Proxy = http.ProxyURL(u)
		}
	}
	return &BSCWatcher{
		cfgFn:       cfgFn,
		priceLookup: priceLookup,
		onAlert:     onAlert,
		client:      &http.Client{Timeout: 12 * time.Second, Transport: transport},
		seen:        make(map[string]time.Time),
	}
}

func (b *BSCWatcher) getCfg() config.BSCConfig {
	if b.cfgFn == nil {
		return config.BSCConfig{}
	}
	return b.cfgFn()
}

func (b *BSCWatcher) Status() map[string]any {
	cfg := b.getCfg()
	b.mu.RLock()
	defer b.mu.RUnlock()
	recent := make([]LargeTransferEvent, len(b.recent))
	copy(recent, b.recent)
	return map[string]any{
		"enabled":          cfg.Enabled,
		"token_count":      len(cfg.Tokens),
		"min_transfer_usd": cfg.MinTransferUSD,
		"last_block":       b.lastBlock,
		"last_poll":        b.lastPoll,
		"last_error":       b.lastErr,
		"recent":           recent,
	}
}

// Run polls BSC JSON-RPC until ctx is canceled.
func (b *BSCWatcher) Run(ctx context.Context) {
	for {
		cfg := b.getCfg()
		wait := time.Duration(cfg.PollIntervalSeconds) * time.Second
		if wait <= 0 {
			wait = 20 * time.Second
		}
		if cfg.Enabled && len(cfg.Tokens) > 0 && strings.TrimSpace(cfg.RPCURL) != "" {
			if err := b.PollOnce(ctx); err != nil {
				log.Printf("[Intel BSC] poll warning: %v", err)
				b.mu.Lock()
				b.lastErr = err.Error()
				b.mu.Unlock()
			} else {
				b.mu.Lock()
				b.lastErr = ""
				b.mu.Unlock()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

type rpcLogEntry struct {
	Address         string   `json:"address"`
	Topics          []string `json:"topics"`
	Data            string   `json:"data"`
	TransactionHash string   `json:"transactionHash"`
	BlockNumber     string   `json:"blockNumber"`
	LogIndex        string   `json:"logIndex"`
}

func (b *BSCWatcher) rpcCall(ctx context.Context, rpcURL, method string, params any, dst any) error {
	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  method,
		"params":  params,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rpcURL, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("BSC RPC HTTP %d", resp.StatusCode)
	}
	var env struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return err
	}
	if env.Error != nil {
		return fmt.Errorf("BSC RPC error %d: %s", env.Error.Code, env.Error.Message)
	}
	if dst != nil {
		return json.Unmarshal(env.Result, dst)
	}
	return nil
}

// PollOnce checks the latest BSC blocks for large ERC-20 deposits into labeled CEX wallets.
func (b *BSCWatcher) PollOnce(ctx context.Context) error {
	cfg := b.getCfg()
	if len(cfg.Tokens) == 0 || strings.TrimSpace(cfg.RPCURL) == "" {
		return nil
	}

	var blockHex string
	if err := b.rpcCall(ctx, cfg.RPCURL, "eth_blockNumber", []any{}, &blockHex); err != nil {
		return err
	}
	latest, err := parseHexUint64(blockHex)
	if err != nil || latest == 0 {
		return fmt.Errorf("invalid blockNumber %q", blockHex)
	}

	b.mu.Lock()
	fromBlock := b.lastBlock + 1
	if b.lastBlock == 0 {
		// On first poll, inspect recent ~20 blocks (~1 min on BSC)
		if latest > 20 {
			fromBlock = latest - 20
		} else {
			fromBlock = 1
		}
	}
	// Cap query span to avoid public RPC range limits
	if latest > fromBlock && latest-fromBlock > 40 {
		fromBlock = latest - 40
	}
	b.mu.Unlock()

	if fromBlock > latest {
		return nil
	}

	labels := buildWalletLabels(cfg.CEXWallets)
	tokenByAddr := make(map[string]config.BSCTokenConfig, len(cfg.Tokens))
	addrs := make([]string, 0, len(cfg.Tokens))
	for _, tk := range cfg.Tokens {
		addr := strings.ToLower(strings.TrimSpace(tk.Address))
		if addr == "" {
			continue
		}
		if tk.Decimals <= 0 {
			tk.Decimals = 18
		}
		tokenByAddr[addr] = tk
		addrs = append(addrs, addr)
	}
	if len(addrs) == 0 {
		return nil
	}

	filter := map[string]any{
		"fromBlock": fmt.Sprintf("0x%x", fromBlock),
		"toBlock":   fmt.Sprintf("0x%x", latest),
		"address":   addrs,
		"topics":    []any{erc20TransferTopic},
	}
	var logs []rpcLogEntry
	if err := b.rpcCall(ctx, cfg.RPCURL, "eth_getLogs", []any{filter}, &logs); err != nil {
		return err
	}

	events := b.processLogs(logs, tokenByAddr, labels, cfg.MinTransferUSD)
	b.mu.Lock()
	b.lastBlock = latest
	b.lastPoll = time.Now().UTC()
	if len(events) > 0 {
		b.recent = append(events, b.recent...)
		if len(b.recent) > 30 {
			b.recent = b.recent[:30]
		}
	}
	// Prune dedup map
	if len(b.seen) > 2048 {
		cutoff := time.Now().Add(-6 * time.Hour)
		for k, ts := range b.seen {
			if ts.Before(cutoff) {
				delete(b.seen, k)
			}
		}
	}
	b.mu.Unlock()

	for _, ev := range events {
		if b.onAlert != nil {
			b.onAlert(fmt.Sprintf(
				"🐋 [BSC 链上大额充币异动]\n代币: %s | 金额: %.2f (约 $%.0f)\n流向: %s -> %s (%s)\n区块: %d | Tx: %s",
				ev.Symbol, ev.Amount, ev.ValueUSD,
				shortAddr(ev.From), ev.ToLabel, shortAddr(ev.To),
				ev.BlockNumber, shortAddr(ev.TxHash),
			))
		}
	}
	return nil
}

func (b *BSCWatcher) processLogs(
	logs []rpcLogEntry,
	tokens map[string]config.BSCTokenConfig,
	labels map[string]string,
	minUSD float64,
) []LargeTransferEvent {
	var out []LargeTransferEvent
	now := time.Now().UTC()

	for _, lg := range logs {
		if len(lg.Topics) < 3 {
			continue
		}
		dedupKey := lg.TransactionHash + ":" + lg.LogIndex
		b.mu.RLock()
		_, dup := b.seen[dedupKey]
		b.mu.RUnlock()
		if dup {
			continue
		}

		tk, ok := tokens[strings.ToLower(lg.Address)]
		if !ok {
			continue
		}
		toAddr := topicToAddress(lg.Topics[2])
		label, isCEX := labels[toAddr]
		if !isCEX {
			continue
		}
		amount := hexAmountToFloat(lg.Data, tk.Decimals)
		if amount <= 0 {
			continue
		}
		price := 0.0
		if b.priceLookup != nil {
			sym := strings.ToUpper(strings.TrimSpace(tk.Symbol))
			if !strings.HasSuffix(sym, "USDT") {
				sym += "USDT"
			}
			if px, found := b.priceLookup(sym); found {
				price = px
			}
		}
		valUSD := amount * price
		if minUSD > 0 && price > 0 && valUSD < minUSD {
			continue
		}
		// If price is unavailable, skip alerting so we don't spam dust transfers.
		if price <= 0 {
			continue
		}

		blockNum, _ := parseHexUint64(lg.BlockNumber)
		b.mu.Lock()
		b.seen[dedupKey] = now
		b.mu.Unlock()
		out = append(out, LargeTransferEvent{
			Timestamp:   now,
			Symbol:      strings.ToUpper(tk.Symbol),
			TokenAddr:   tk.Address,
			From:        topicToAddress(lg.Topics[1]),
			To:          toAddr,
			ToLabel:     label,
			Amount:      amount,
			ValueUSD:    valUSD,
			TxHash:      lg.TransactionHash,
			BlockNumber: blockNum,
		})
	}
	return out
}

func buildWalletLabels(custom []config.CEXWalletLabel) map[string]string {
	out := make(map[string]string, len(DefaultCEXWallets)+len(custom))
	for addr, lbl := range DefaultCEXWallets {
		out[strings.ToLower(addr)] = lbl
	}
	for _, w := range custom {
		a := strings.ToLower(strings.TrimSpace(w.Address))
		if a != "" && strings.TrimSpace(w.Label) != "" {
			out[a] = strings.TrimSpace(w.Label)
		}
	}
	return out
}

func topicToAddress(topic string) string {
	t := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(topic), "0x"))
	if len(t) > 40 {
		t = t[len(t)-40:]
	}
	return "0x" + t
}

func hexAmountToFloat(data string, decimals int) float64 {
	s := strings.TrimPrefix(strings.TrimSpace(data), "0x")
	if s == "" {
		return 0
	}
	val, ok := new(big.Int).SetString(s, 16)
	if !ok {
		return 0
	}
	f, _ := new(big.Float).SetInt(val).Float64()
	return f / math.Pow10(decimals)
}

func parseHexUint64(s string) (uint64, error) {
	return strconv.ParseUint(strings.TrimPrefix(strings.TrimSpace(s), "0x"), 16, 64)
}

func shortAddr(s string) string {
	if len(s) <= 12 {
		return s
	}
	return s[:6] + "..." + s[len(s)-4:]
}
