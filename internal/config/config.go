package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

type RunMode string

const (
	ModeAlert RunMode = "alert"
	ModePaper RunMode = "paper"
	ModeLive  RunMode = "live"
)

type Config struct {
	RunMode   RunMode        `yaml:"run_mode" json:"run_mode"`
	AutoOrder bool           `yaml:"auto_order" json:"auto_order"`
	Exchange  ExchangeConfig `yaml:"exchange" json:"exchange"`
	Trading   TradingConfig  `yaml:"trading" json:"trading"`
	Risk      RiskConfig     `yaml:"risk" json:"risk"`
	Notify    NotifyConfig   `yaml:"notify" json:"notify"`
	API       APIConfig      `yaml:"api" json:"api"`
	Storage   StorageConfig  `yaml:"storage" json:"storage"`
}

type ExchangeConfig struct {
	Name              string   `yaml:"name" json:"name"`
	RESTBaseURL       string   `yaml:"rest_base_url" json:"rest_base_url"`
	WSBaseURL         string   `yaml:"ws_base_url" json:"ws_base_url"`
	APIKey            string   `yaml:"api_key" json:"-"`
	APISecret         string   `yaml:"api_secret" json:"-"`
	ProxyURL          string   `yaml:"proxy_url" json:"proxy_url"`
	MaxStreamsPerConn int      `yaml:"max_streams_per_conn" json:"max_streams_per_conn"`
	Min24hQuoteVolume float64  `yaml:"min_24h_quote_volume" json:"min_24h_quote_volume"`
	WarmupConcurrency int      `yaml:"warmup_concurrency" json:"warmup_concurrency"`
	Warmup30mLimit    int      `yaml:"warmup_30m_limit" json:"warmup_30m_limit"`
	Warmup1dLimit     int      `yaml:"warmup_1d_limit" json:"warmup_1d_limit"`
	IncludeSymbols    []string `yaml:"include_symbols" json:"include_symbols"`
	ExcludeSymbols    []string `yaml:"exclude_symbols" json:"exclude_symbols"`
}

type TradingConfig struct {
	StopLossPct     float64              `yaml:"stop_loss_pct" json:"stop_loss_pct"`
	TakeProfitPct   float64              `yaml:"take_profit_pct" json:"take_profit_pct"`
	TrailingStopPct float64              `yaml:"trailing_stop_pct" json:"trailing_stop_pct"`
	SizingMode      string               `yaml:"sizing_mode" json:"sizing_mode"`
	DefaultLeverage int                  `yaml:"default_leverage" json:"default_leverage"`
	Pin             PinConfig            `yaml:"pin" json:"pin"`
	DailyWatchlist  DailyWatchlistConfig `yaml:"daily_watchlist" json:"daily_watchlist"`
	ETH             ETHConfig            `yaml:"eth" json:"eth"`
	Auxiliary       AuxiliaryConfig      `yaml:"auxiliary" json:"auxiliary"`
}

type PinConfig struct {
	Enabled                   bool    `yaml:"enabled" json:"enabled"`
	AllowShort                bool    `yaml:"allow_short" json:"allow_short"`
	AllowLong                 bool    `yaml:"allow_long" json:"allow_long"`
	MinAmp1KPct               float64 `yaml:"min_amp_1k_pct" json:"min_amp_1k_pct"`
	MinAmp2KPct               float64 `yaml:"min_amp_2k_pct" json:"min_amp_2k_pct"`
	HighPriceThreshold        float64 `yaml:"high_price_threshold" json:"high_price_threshold"`
	HighPriceMinAmpPct        float64 `yaml:"high_price_min_amp_pct" json:"high_price_min_amp_pct"`
	HighPriceCrossRefPct      float64 `yaml:"high_price_cross_ref_pct" json:"high_price_cross_ref_pct"`
	HighPriceAlertOnly        bool    `yaml:"high_price_alert_only" json:"high_price_alert_only"`
	Tier2AmpPct               float64 `yaml:"tier2_amp_pct" json:"tier2_amp_pct"`
	Tier1OrderUSDT            float64 `yaml:"tier1_order_usdt" json:"tier1_order_usdt"`
	Tier2OrderUSDT            float64 `yaml:"tier2_order_usdt" json:"tier2_order_usdt"`
	MaxNegativeStars          int     `yaml:"max_negative_stars" json:"max_negative_stars"`
	MinPositiveStars          int     `yaml:"min_positive_stars" json:"min_positive_stars"`
	BollBodyQThreshold        float64 `yaml:"boll_body_q_threshold" json:"boll_body_q_threshold"`
	CrossRefPctThreshold      float64 `yaml:"cross_ref_pct_threshold" json:"cross_ref_pct_threshold"`
	ResistanceClusterPct      float64 `yaml:"resistance_cluster_pct" json:"resistance_cluster_pct"`
	ResistancePivotSpan       int     `yaml:"resistance_pivot_span" json:"resistance_pivot_span"`
	CooldownSeconds           int     `yaml:"cooldown_seconds" json:"cooldown_seconds"`
	AlertDebounceSeconds      int     `yaml:"alert_debounce_seconds" json:"alert_debounce_seconds"`
}

type DailyWatchlistConfig struct {
	Symbols                []string `yaml:"symbols" json:"symbols"`
	AutoLimitTier2Enabled  bool     `yaml:"auto_limit_tier2_enabled" json:"auto_limit_tier2_enabled"`
	AutoLimitRisePct       float64  `yaml:"auto_limit_rise_pct" json:"auto_limit_rise_pct"`
	VolumeDropShortEnabled bool     `yaml:"volume_drop_short_enabled" json:"volume_drop_short_enabled"`
	VolumeDropOrderUSDT    float64  `yaml:"volume_drop_order_usdt" json:"volume_drop_order_usdt"`
	VolumeDropVolMult      float64  `yaml:"volume_drop_vol_mult" json:"volume_drop_vol_mult"`
	VolumeDropMinBodyPct   float64  `yaml:"volume_drop_min_body_pct" json:"volume_drop_min_body_pct"`
}

type ETHConfig struct {
	Enabled                   bool    `yaml:"enabled" json:"enabled"`
	UnilateralSpreadUSDT      float64 `yaml:"unilateral_spread_usdt" json:"unilateral_spread_usdt"`
	OrderQtyETH               float64 `yaml:"order_qty_eth" json:"order_qty_eth"`
	WindowMinutes             int     `yaml:"window_minutes" json:"window_minutes"`
	ManualCloseLimitEnabled   bool    `yaml:"manual_close_limit_enabled" json:"manual_close_limit_enabled"`
	ManualCloseLimitQtyETH    float64 `yaml:"manual_close_limit_qty_eth" json:"manual_close_limit_qty_eth"`
	ManualCloseRiseSpreadUSDT float64 `yaml:"manual_close_rise_spread_usdt" json:"manual_close_rise_spread_usdt"`
}

type AuxiliaryConfig struct {
	StepDown3mEnabled        bool     `yaml:"step_down_3m_enabled" json:"step_down_3m_enabled"`
	StepDownSymbols          []string `yaml:"step_down_symbols" json:"step_down_symbols"`
	Near30mResistanceEnabled bool     `yaml:"near_30m_resistance_enabled" json:"near_30m_resistance_enabled"`
	Near30mResistancePct     float64  `yaml:"near_30m_resistance_pct" json:"near_30m_resistance_pct"`
}

type RiskConfig struct {
	MaxOpenPositions   int     `yaml:"max_open_positions" json:"max_open_positions"`
	DailyMaxLossUSDT   float64 `yaml:"daily_max_loss_usdt" json:"daily_max_loss_usdt"`
	MaxSingleOrderUSDT float64 `yaml:"max_single_order_usdt" json:"max_single_order_usdt"`
	Require20dHistory  bool    `yaml:"require_20d_history" json:"require_20d_history"`
	MaxWSDelaySeconds  int     `yaml:"max_ws_delay_seconds" json:"max_ws_delay_seconds"`
	PaperSlippageBps   float64 `yaml:"paper_slippage_bps" json:"paper_slippage_bps"`
	PaperFeeBps        float64 `yaml:"paper_fee_bps" json:"paper_fee_bps"`
	PaperMakerFeeBps   float64 `yaml:"paper_maker_fee_bps" json:"paper_maker_fee_bps"`
}

type NotifyConfig struct {
	Console  bool           `yaml:"console" json:"console"`
	Telegram TelegramConfig `yaml:"telegram" json:"telegram"`
	Feishu   FeishuConfig   `yaml:"feishu" json:"feishu"`
	WeCom    WeComConfig    `yaml:"wecom" json:"wecom"`
}

type TelegramConfig struct {
	Enabled        bool    `yaml:"enabled" json:"enabled"`
	BotToken       string  `yaml:"bot_token" json:"-"`
	ChatID         int64   `yaml:"chat_id" json:"chat_id"`
	AllowedChatIDs []int64 `yaml:"allowed_chat_ids" json:"allowed_chat_ids"`
	ProxyURL       string  `yaml:"proxy_url" json:"proxy_url"`
}

type FeishuConfig struct {
	Enabled    bool   `yaml:"enabled" json:"enabled"`
	WebhookURL string `yaml:"webhook_url" json:"-"`
	Secret     string `yaml:"secret" json:"-"`
}

type WeComConfig struct {
	Enabled    bool   `yaml:"enabled" json:"enabled"`
	WebhookURL string `yaml:"webhook_url" json:"-"`
}

type APIConfig struct {
	Enabled     bool   `yaml:"enabled" json:"enabled"`
	ListenAddr  string `yaml:"listen_addr" json:"listen_addr"`
	AuthEnabled bool   `yaml:"auth_enabled" json:"auth_enabled"`
	Username    string `yaml:"username" json:"username"`
	Password    string `yaml:"password" json:"-"`
	AuthToken   string `yaml:"auth_token" json:"-"`
}

type StorageConfig struct {
	SQLitePath string `yaml:"sqlite_path" json:"sqlite_path"`
}

func DefaultConfig() Config {
	return Config{
		RunMode:   ModePaper,
		AutoOrder: true,
		Exchange: ExchangeConfig{
			Name:              "binance",
			RESTBaseURL:       "https://fapi.binance.com",
			WSBaseURL:         "wss://fstream.binance.com/market",
			MaxStreamsPerConn: 150,
			Min24hQuoteVolume: 5_000_000,
			WarmupConcurrency: 6,
			Warmup30mLimit:    200,
			Warmup1dLimit:     22,
		},
		Trading: TradingConfig{
			StopLossPct:     2.5,
			SizingMode:      "notional",
			DefaultLeverage: 5,
			Pin: PinConfig{
				Enabled:              true,
				AllowShort:           true,
				AllowLong:            true,
				MinAmp1KPct:          8.0,
				MinAmp2KPct:          8.0,
				HighPriceThreshold:   30.0,
				HighPriceMinAmpPct:   1.0,
				HighPriceCrossRefPct: 5.0,
				HighPriceAlertOnly:   true,
				Tier2AmpPct:          25.0,
				Tier1OrderUSDT:       200.0,
				Tier2OrderUSDT:       400.0,
				MaxNegativeStars:     -1,
				MinPositiveStars:     0,
				BollBodyQThreshold:   1.3,
				CrossRefPctThreshold: 10.0,
				ResistanceClusterPct: 0.4,
				ResistancePivotSpan:  2,
				CooldownSeconds:      300,
				AlertDebounceSeconds: 30,
			},
			DailyWatchlist: DailyWatchlistConfig{
				Symbols:                []string{"AGTUSDT", "TAKEUSDT", "BTWUSDT", "FIGHTUSDT", "POWERUSDT"},
				AutoLimitRisePct:       15.0,
				VolumeDropShortEnabled: true,
				VolumeDropOrderUSDT:    200.0,
				VolumeDropVolMult:      3.0,
				VolumeDropMinBodyPct:   2.0,
			},
			ETH: ETHConfig{
				UnilateralSpreadUSDT:      100.0,
				OrderQtyETH:               10.0,
				WindowMinutes:             5,
				ManualCloseLimitQtyETH:    2.0,
				ManualCloseRiseSpreadUSDT: 25.0,
			},
			Auxiliary: AuxiliaryConfig{
				StepDown3mEnabled:        true,
				StepDownSymbols:          []string{"BTCUSDT", "ETHUSDT", "SOLUSDT"},
				Near30mResistanceEnabled: true,
				Near30mResistancePct:     1.2,
			},
		},
		Risk: RiskConfig{
			MaxOpenPositions:   5,
			DailyMaxLossUSDT:   500.0,
			MaxSingleOrderUSDT: 1000.0,
			Require20dHistory:  true,
			MaxWSDelaySeconds:  5,
			PaperSlippageBps:   5.0,
			PaperFeeBps:        4.0,
			PaperMakerFeeBps:   2.0,
		},
		Notify: NotifyConfig{
			Console: true,
		},
		API: APIConfig{
			Enabled:     true,
			ListenAddr:  "127.0.0.1:8080",
			AuthEnabled: true,
			Username:    "admin",
			Password:    "fomo123456",
		},
		Storage: StorageConfig{
			SQLitePath: "data/fomo.db",
		},
	}
}

func Load(path string) (Config, error) {
	cfg := DefaultConfig()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return cfg, fmt.Errorf("read config %s: %w", path, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return cfg, fmt.Errorf("parse yaml %s: %w", path, err)
		}
	}
	applyEnvOverrides(&cfg)
	normalize(&cfg)
	if err := validate(&cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func applyEnvOverrides(cfg *Config) {
	if v := os.Getenv("BINANCE_API_KEY"); v != "" {
		cfg.Exchange.APIKey = v
	}
	if v := os.Getenv("BINANCE_API_SECRET"); v != "" {
		cfg.Exchange.APISecret = v
	}
	if v := os.Getenv("FOMO_PROXY_URL"); v != "" {
		cfg.Exchange.ProxyURL = v
	}
	if v := os.Getenv("TELEGRAM_BOT_TOKEN"); v != "" {
		cfg.Notify.Telegram.BotToken = v
	}
	if v := os.Getenv("TELEGRAM_CHAT_ID"); v != "" {
		if id, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
			cfg.Notify.Telegram.ChatID = id
		}
	}
	if v := os.Getenv("FEISHU_WEBHOOK_URL"); v != "" {
		cfg.Notify.Feishu.WebhookURL = v
	}
	if v := os.Getenv("WECOM_WEBHOOK_URL"); v != "" {
		cfg.Notify.WeCom.WebhookURL = v
	}
	if v := os.Getenv("FOMO_API_TOKEN"); v != "" {
		cfg.API.AuthToken = v
	}
	if v := os.Getenv("FOMO_WEB_USER"); v != "" {
		cfg.API.Username = v
	}
	if v := os.Getenv("FOMO_WEB_PASS"); v != "" {
		cfg.API.Password = v
	}
}

func normalize(cfg *Config) {
	cfg.RunMode = RunMode(strings.ToLower(strings.TrimSpace(string(cfg.RunMode))))
	if cfg.RunMode == "" {
		cfg.RunMode = ModePaper
	}
	cfg.Trading.SizingMode = strings.ToLower(strings.TrimSpace(cfg.Trading.SizingMode))
	if cfg.Trading.SizingMode == "" {
		cfg.Trading.SizingMode = "notional"
	}
	if cfg.Exchange.MaxStreamsPerConn <= 0 {
		cfg.Exchange.MaxStreamsPerConn = 150
	}
	if cfg.Exchange.WarmupConcurrency <= 0 {
		cfg.Exchange.WarmupConcurrency = 6
	}
	if cfg.Exchange.Warmup30mLimit <= 0 {
		cfg.Exchange.Warmup30mLimit = 200
	}
	if cfg.Exchange.Warmup1dLimit < 21 {
		cfg.Exchange.Warmup1dLimit = 22
	}
	if cfg.Trading.Pin.ResistancePivotSpan <= 0 {
		cfg.Trading.Pin.ResistancePivotSpan = 2
	}
	if cfg.Trading.Pin.ResistanceClusterPct <= 0 {
		cfg.Trading.Pin.ResistanceClusterPct = 0.4
	}
	if cfg.Trading.Pin.HighPriceThreshold <= 0 {
		cfg.Trading.Pin.HighPriceThreshold = 30.0
	}
	if cfg.Trading.Pin.HighPriceMinAmpPct <= 0 {
		cfg.Trading.Pin.HighPriceMinAmpPct = 1.0
	}
	if cfg.Trading.Pin.HighPriceCrossRefPct <= 0 {
		cfg.Trading.Pin.HighPriceCrossRefPct = 5.0
	}
	if cfg.Trading.DailyWatchlist.VolumeDropVolMult <= 0 {
		cfg.Trading.DailyWatchlist.VolumeDropVolMult = 3.0
	}
	if cfg.Trading.DailyWatchlist.VolumeDropMinBodyPct <= 0 {
		cfg.Trading.DailyWatchlist.VolumeDropMinBodyPct = 2.0
	}
	if cfg.Trading.ETH.WindowMinutes <= 0 {
		cfg.Trading.ETH.WindowMinutes = 5
	}
	if cfg.Risk.PaperMakerFeeBps < 0 {
		cfg.Risk.PaperMakerFeeBps = 2.0
	}
	if strings.TrimSpace(cfg.API.Username) == "" {
		cfg.API.Username = "admin"
	}
	if cfg.API.Password == "" {
		cfg.API.Password = "fomo123456"
	}
	if cfg.Notify.Telegram.ProxyURL == "" {
		cfg.Notify.Telegram.ProxyURL = cfg.Exchange.ProxyURL
	}
	for i, s := range cfg.Trading.DailyWatchlist.Symbols {
		cfg.Trading.DailyWatchlist.Symbols[i] = strings.ToUpper(strings.TrimSpace(s))
	}
	for i, s := range cfg.Trading.Auxiliary.StepDownSymbols {
		cfg.Trading.Auxiliary.StepDownSymbols[i] = strings.ToUpper(strings.TrimSpace(s))
	}
	for i, s := range cfg.Exchange.IncludeSymbols {
		cfg.Exchange.IncludeSymbols[i] = strings.ToUpper(strings.TrimSpace(s))
	}
	for i, s := range cfg.Exchange.ExcludeSymbols {
		cfg.Exchange.ExcludeSymbols[i] = strings.ToUpper(strings.TrimSpace(s))
	}
}

func validate(cfg *Config) error {
	switch cfg.RunMode {
	case ModeAlert, ModePaper, ModeLive:
	default:
		return fmt.Errorf("invalid run_mode %q (want alert|paper|live)", cfg.RunMode)
	}
	if cfg.Trading.SizingMode != "notional" && cfg.Trading.SizingMode != "margin" {
		return fmt.Errorf("invalid sizing_mode %q (want notional|margin)", cfg.Trading.SizingMode)
	}
	if cfg.Trading.StopLossPct <= 0 || cfg.Trading.StopLossPct > 50 {
		return fmt.Errorf("invalid stop_loss_pct %.2f (want (0, 50])", cfg.Trading.StopLossPct)
	}
	if cfg.Trading.TakeProfitPct < 0 || cfg.Trading.TakeProfitPct > 500 {
		return fmt.Errorf("invalid take_profit_pct %.2f (want [0, 500])", cfg.Trading.TakeProfitPct)
	}
	if cfg.Trading.TrailingStopPct < 0 || cfg.Trading.TrailingStopPct > 50 {
		return fmt.Errorf("invalid trailing_stop_pct %.2f (want [0, 50])", cfg.Trading.TrailingStopPct)
	}
	if cfg.Trading.DefaultLeverage < 1 || cfg.Trading.DefaultLeverage > 125 {
		return fmt.Errorf("invalid default_leverage %d (want [1, 125])", cfg.Trading.DefaultLeverage)
	}
	if cfg.Trading.Pin.MinAmp1KPct <= 0 || cfg.Trading.Pin.MinAmp2KPct <= 0 || cfg.Trading.Pin.Tier2AmpPct <= 0 {
		return fmt.Errorf("invalid pin amplitude thresholds (must be > 0)")
	}
	if cfg.Trading.Pin.Tier1OrderUSDT <= 0 || cfg.Trading.Pin.Tier2OrderUSDT <= 0 {
		return fmt.Errorf("invalid pin order amounts %.2f / %.2f (must be > 0)", cfg.Trading.Pin.Tier1OrderUSDT, cfg.Trading.Pin.Tier2OrderUSDT)
	}
	if cfg.Trading.Pin.MaxNegativeStars > 0 {
		return fmt.Errorf("invalid max_negative_stars %d (must be <= 0)", cfg.Trading.Pin.MaxNegativeStars)
	}
	if cfg.Trading.Pin.MinPositiveStars < 0 {
		return fmt.Errorf("invalid min_positive_stars %d (must be >= 0)", cfg.Trading.Pin.MinPositiveStars)
	}
	if cfg.Trading.ETH.UnilateralSpreadUSDT <= 0 || cfg.Trading.ETH.OrderQtyETH <= 0 {
		return fmt.Errorf("invalid eth spread/qty %.2f / %.2f (must be > 0)", cfg.Trading.ETH.UnilateralSpreadUSDT, cfg.Trading.ETH.OrderQtyETH)
	}
	if cfg.Risk.MaxOpenPositions < 0 {
		return fmt.Errorf("invalid max_open_positions %d (must be >= 0)", cfg.Risk.MaxOpenPositions)
	}
	if cfg.Risk.DailyMaxLossUSDT < 0 {
		return fmt.Errorf("invalid daily_max_loss_usdt %.2f (must be >= 0)", cfg.Risk.DailyMaxLossUSDT)
	}
	if cfg.Risk.MaxSingleOrderUSDT < 0 {
		return fmt.Errorf("invalid max_single_order_usdt %.2f (must be >= 0)", cfg.Risk.MaxSingleOrderUSDT)
	}
	if cfg.Trading.DailyWatchlist.AutoLimitRisePct <= 0 || cfg.Trading.DailyWatchlist.AutoLimitRisePct > 100 {
		return fmt.Errorf("invalid auto_limit_rise_pct %.2f (want (0, 100])", cfg.Trading.DailyWatchlist.AutoLimitRisePct)
	}
	if cfg.Trading.DailyWatchlist.VolumeDropOrderUSDT <= 0 {
		return fmt.Errorf("invalid volume_drop_order_usdt %.2f (must be > 0)", cfg.Trading.DailyWatchlist.VolumeDropOrderUSDT)
	}
	if cfg.Trading.ETH.ManualCloseLimitQtyETH <= 0 || cfg.Trading.ETH.ManualCloseRiseSpreadUSDT <= 0 {
		return fmt.Errorf("invalid eth manual limit qty/spread (must be > 0)")
	}
	if cfg.Risk.PaperSlippageBps < 0 || cfg.Risk.PaperFeeBps < 0 || cfg.Risk.PaperMakerFeeBps < 0 {
		return fmt.Errorf("invalid paper slippage/fee bps (must be >= 0)")
	}
	return nil
}

// RuntimeOverrides stores hot-updatable parameters persisted in SQLite.
type RuntimeOverrides struct {
	RunMode                   *RunMode  `json:"run_mode,omitempty"`
	AutoOrder                 *bool     `json:"auto_order,omitempty"`
	StopLossPct               *float64  `json:"stop_loss_pct,omitempty"`
	TakeProfitPct             *float64  `json:"take_profit_pct,omitempty"`
	Tier1OrderUSDT            *float64  `json:"tier1_order_usdt,omitempty"`
	Tier2OrderUSDT            *float64  `json:"tier2_order_usdt,omitempty"`
	MaxNegativeStars          *int      `json:"max_negative_stars,omitempty"`
	MaxSingleOrderUSDT        *float64  `json:"max_single_order_usdt,omitempty"`
	ETHEnabled                *bool     `json:"eth_enabled,omitempty"`
	ETHSpreadUSDT             *float64  `json:"eth_spread_usdt,omitempty"`
	ETHOrderQty               *float64  `json:"eth_order_qty,omitempty"`
	ETHManualLimitEnabled     *bool     `json:"eth_manual_limit_enabled,omitempty"`
	ETHManualLimitQty         *float64  `json:"eth_manual_limit_qty,omitempty"`
	ETHManualRiseSpreadUSDT   *float64  `json:"eth_manual_rise_spread_usdt,omitempty"`
	WatchlistSymbols          *[]string `json:"watchlist_symbols,omitempty"`
	AutoLimitTier2Enabled     *bool     `json:"auto_limit_tier2_enabled,omitempty"`
	AutoLimitRisePct          *float64  `json:"auto_limit_rise_pct,omitempty"`
	VolumeDropShortEnabled    *bool     `json:"volume_drop_short_enabled,omitempty"`
	VolumeDropOrderUSDT       *float64  `json:"volume_drop_order_usdt,omitempty"`
}

// Manager provides thread-safe access and live updates to Config.
type Manager struct {
	mu       sync.RWMutex
	cfg      Config
	onChange func(Config)
}

func NewManager(cfg Config, onChange func(Config)) *Manager {
	return &Manager{cfg: cfg, onChange: onChange}
}

func (m *Manager) Get() Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp := m.cfg
	cp.Trading.DailyWatchlist.Symbols = append([]string(nil), m.cfg.Trading.DailyWatchlist.Symbols...)
	cp.Trading.Auxiliary.StepDownSymbols = append([]string(nil), m.cfg.Trading.Auxiliary.StepDownSymbols...)
	cp.Exchange.IncludeSymbols = append([]string(nil), m.cfg.Exchange.IncludeSymbols...)
	cp.Exchange.ExcludeSymbols = append([]string(nil), m.cfg.Exchange.ExcludeSymbols...)
	return cp
}

func (m *Manager) Update(fn func(*Config) error) (Config, error) {
	m.mu.Lock()
	cp := m.cfg
	cp.Trading.DailyWatchlist.Symbols = append([]string(nil), m.cfg.Trading.DailyWatchlist.Symbols...)
	cp.Trading.Auxiliary.StepDownSymbols = append([]string(nil), m.cfg.Trading.Auxiliary.StepDownSymbols...)
	cp.Exchange.IncludeSymbols = append([]string(nil), m.cfg.Exchange.IncludeSymbols...)
	cp.Exchange.ExcludeSymbols = append([]string(nil), m.cfg.Exchange.ExcludeSymbols...)
	if err := fn(&cp); err != nil {
		m.mu.Unlock()
		return m.Get(), err
	}
	normalize(&cp)
	if err := validate(&cp); err != nil {
		m.mu.Unlock()
		return m.Get(), err
	}
	m.cfg = cp
	cb := m.onChange
	m.mu.Unlock()
	if cb != nil {
		cb(cp)
	}
	return cp, nil
}

func (m *Manager) ApplyOverrides(ov RuntimeOverrides) {
	_, _ = m.Update(func(c *Config) error {
		if ov.RunMode != nil {
			c.RunMode = *ov.RunMode
		}
		if ov.AutoOrder != nil {
			c.AutoOrder = *ov.AutoOrder
		}
		if ov.StopLossPct != nil {
			c.Trading.StopLossPct = *ov.StopLossPct
		}
		if ov.TakeProfitPct != nil {
			c.Trading.TakeProfitPct = *ov.TakeProfitPct
		}
		if ov.Tier1OrderUSDT != nil {
			c.Trading.Pin.Tier1OrderUSDT = *ov.Tier1OrderUSDT
		}
		if ov.Tier2OrderUSDT != nil {
			c.Trading.Pin.Tier2OrderUSDT = *ov.Tier2OrderUSDT
		}
		if ov.MaxNegativeStars != nil {
			c.Trading.Pin.MaxNegativeStars = *ov.MaxNegativeStars
		}
		if ov.MaxSingleOrderUSDT != nil {
			c.Risk.MaxSingleOrderUSDT = *ov.MaxSingleOrderUSDT
		}
		if ov.ETHEnabled != nil {
			c.Trading.ETH.Enabled = *ov.ETHEnabled
		}
		if ov.ETHSpreadUSDT != nil {
			c.Trading.ETH.UnilateralSpreadUSDT = *ov.ETHSpreadUSDT
		}
		if ov.ETHOrderQty != nil {
			c.Trading.ETH.OrderQtyETH = *ov.ETHOrderQty
		}
		if ov.ETHManualLimitEnabled != nil {
			c.Trading.ETH.ManualCloseLimitEnabled = *ov.ETHManualLimitEnabled
		}
		if ov.ETHManualLimitQty != nil {
			c.Trading.ETH.ManualCloseLimitQtyETH = *ov.ETHManualLimitQty
		}
		if ov.ETHManualRiseSpreadUSDT != nil {
			c.Trading.ETH.ManualCloseRiseSpreadUSDT = *ov.ETHManualRiseSpreadUSDT
		}
		if ov.WatchlistSymbols != nil {
			c.Trading.DailyWatchlist.Symbols = append([]string(nil), (*ov.WatchlistSymbols)...)
		}
		if ov.AutoLimitTier2Enabled != nil {
			c.Trading.DailyWatchlist.AutoLimitTier2Enabled = *ov.AutoLimitTier2Enabled
		}
		if ov.AutoLimitRisePct != nil {
			c.Trading.DailyWatchlist.AutoLimitRisePct = *ov.AutoLimitRisePct
		}
		if ov.VolumeDropShortEnabled != nil {
			c.Trading.DailyWatchlist.VolumeDropShortEnabled = *ov.VolumeDropShortEnabled
		}
		if ov.VolumeDropOrderUSDT != nil {
			c.Trading.DailyWatchlist.VolumeDropOrderUSDT = *ov.VolumeDropOrderUSDT
		}
		return nil
	})
}

func (c Config) SummaryLine() string {
	autoTxt := "关闭"
	if c.AutoOrder {
		autoTxt = "开启"
	}
	return fmt.Sprintf(
		"模式: %s · 自动下单: %s · %.0f / %.0f USDT · ETH 价差 %.0f USDT · %.1f ETH · 默认止损 %.1f%% · 负星门槛 %d",
		strings.ToUpper(string(c.RunMode)),
		autoTxt,
		c.Trading.Pin.Tier1OrderUSDT,
		c.Trading.Pin.Tier2OrderUSDT,
		c.Trading.ETH.UnilateralSpreadUSDT,
		c.Trading.ETH.OrderQtyETH,
		c.Trading.StopLossPct,
		c.Trading.Pin.MaxNegativeStars,
	)
}
