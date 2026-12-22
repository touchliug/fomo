package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"fomo/internal/config"
)

type Store struct {
	db *sql.DB
}

type SignalRecord struct {
	ID         int64     `json:"id"`
	Timestamp  time.Time `json:"timestamp"`
	Symbol     string    `json:"symbol"`
	SignalType string    `json:"signal_type"`
	Direction  string    `json:"direction"`
	Price      float64   `json:"price"`
	Amplitude  float64   `json:"amplitude"`
	PosStars   int       `json:"pos_stars"`
	NegStars   int       `json:"neg_stars"`
	Action     string    `json:"action"` // ALERT_ONLY | PAUSED | ORDERED
	Summary    string    `json:"summary"`
	DetailJSON string    `json:"detail_json"`
}

type OrderRecord struct {
	ID            int64      `json:"id"`
	OrderID       string     `json:"order_id"`
	Mode          string     `json:"mode"` // paper | live
	Symbol        string     `json:"symbol"`
	Strategy      string     `json:"strategy"`
	Side          string     `json:"side"`          // BUY | SELL
	PositionSide          string     `json:"position_side"` // LONG | SHORT (Hedge Mode)
	StopOrderID           string     `json:"stop_order_id"`
	TPOrderID             string     `json:"tp_order_id"`
	TrailingOrderID       string     `json:"trailing_order_id"`
	ManualClose           bool       `json:"manual_close"`
	EntryPrice            float64    `json:"entry_price"`
	Quantity              float64    `json:"quantity"`
	NotionalUSDT          float64    `json:"notional_usdt"`
	StopLoss              float64    `json:"stop_loss"`
	TakeProfit            float64    `json:"take_profit"`
	StopLossPct           float64    `json:"stop_loss_pct"`
	TakeProfitPct         float64    `json:"take_profit_pct"`
	TrailingPct           float64    `json:"trailing_pct"`
	TrailingActivationPct float64    `json:"trailing_activation_pct"`
	BestPrice             float64    `json:"best_price"`
	Status        string     `json:"status"` // OPEN | CLOSED | CANCELLED
	ClosePrice    float64    `json:"close_price"`
	CloseReason   string     `json:"close_reason"`
	RealizedPnL   float64    `json:"realized_pnl"`
	FeeUSDT       float64    `json:"fee_usdt"`
	OpenedAt      time.Time  `json:"opened_at"`
	ClosedAt      *time.Time `json:"closed_at,omitempty"`
}

func Open(dbPath string) (*Store, error) {
	dir := filepath.Dir(dbPath)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("mkdir %s: %w", dir, err)
		}
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1) // SQLite single-writer safety

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA busy_timeout=5000;",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("exec %s: %w", p, err)
		}
	}

	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) migrate() error {
	ddl := `
CREATE TABLE IF NOT EXISTS runtime_kv (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL,
	updated_at DATETIME NOT NULL
);

CREATE TABLE IF NOT EXISTS signals (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	ts DATETIME NOT NULL,
	symbol TEXT NOT NULL,
	signal_type TEXT NOT NULL,
	direction TEXT NOT NULL,
	price REAL NOT NULL,
	amplitude REAL NOT NULL,
	pos_stars INTEGER NOT NULL,
	neg_stars INTEGER NOT NULL,
	action TEXT NOT NULL,
	summary TEXT NOT NULL,
	detail_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_signals_ts ON signals(ts DESC);
CREATE INDEX IF NOT EXISTS idx_signals_symbol ON signals(symbol, ts DESC);

CREATE TABLE IF NOT EXISTS orders (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	order_id TEXT UNIQUE NOT NULL,
	mode TEXT NOT NULL,
	symbol TEXT NOT NULL,
	strategy TEXT NOT NULL,
	side TEXT NOT NULL,
	position_side TEXT NOT NULL DEFAULT '',
	stop_order_id TEXT NOT NULL DEFAULT '',
	tp_order_id TEXT NOT NULL DEFAULT '',
	trailing_order_id TEXT NOT NULL DEFAULT '',
	manual_close INTEGER NOT NULL DEFAULT 0,
	entry_price REAL NOT NULL,
	quantity REAL NOT NULL,
	notional_usdt REAL NOT NULL,
	stop_loss REAL NOT NULL,
	take_profit REAL NOT NULL,
	stop_loss_pct REAL NOT NULL DEFAULT 0,
	take_profit_pct REAL NOT NULL DEFAULT 0,
	trailing_pct REAL NOT NULL DEFAULT 0,
	trailing_activation_pct REAL NOT NULL DEFAULT 0,
	best_price REAL NOT NULL DEFAULT 0,
	status TEXT NOT NULL,
	close_price REAL NOT NULL DEFAULT 0,
	close_reason TEXT NOT NULL DEFAULT '',
	realized_pnl REAL NOT NULL DEFAULT 0,
	fee_usdt REAL NOT NULL DEFAULT 0,
	opened_at DATETIME NOT NULL,
	closed_at DATETIME
);
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status, opened_at DESC);
`
	if _, err := s.db.Exec(ddl); err != nil {
		return err
	}

	// Backward-compatible migrations for existing databases.
	alters := []string{
		`ALTER TABLE orders ADD COLUMN stop_loss_pct REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE orders ADD COLUMN take_profit_pct REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE orders ADD COLUMN trailing_pct REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE orders ADD COLUMN best_price REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE orders ADD COLUMN position_side TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE orders ADD COLUMN stop_order_id TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE orders ADD COLUMN tp_order_id TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE orders ADD COLUMN trailing_order_id TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE orders ADD COLUMN trailing_activation_pct REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE orders ADD COLUMN manual_close INTEGER NOT NULL DEFAULT 0`,
	}
	for _, stmt := range alters {
		if _, err := s.db.Exec(stmt); err != nil && !strings.Contains(strings.ToLower(err.Error()), "duplicate column") {
			return fmt.Errorf("migrate %s: %w", stmt, err)
		}
	}
	return nil
}

func (s *Store) SaveOverrides(cfg config.Config) error {
	wl := append([]string(nil), cfg.Trading.DailyWatchlist.Symbols...)
	ov := config.RuntimeOverrides{
		RunMode:                  &cfg.RunMode,
		AutoOrder:                &cfg.AutoOrder,
		StopLossPct:              &cfg.Trading.StopLossPct,
		TakeProfitPct:            &cfg.Trading.TakeProfitPct,
		TrailingStopPct:          &cfg.Trading.TrailingStopPct,
		TrailingActivationPct:    &cfg.Trading.TrailingActivationPct,
		MaxHoldMinutes:           &cfg.Trading.MaxHoldMinutes,
		Tier1OrderUSDT:           &cfg.Trading.Pin.Tier1OrderUSDT,
		Tier2OrderUSDT:           &cfg.Trading.Pin.Tier2OrderUSDT,
		MaxNegativeStars:         &cfg.Trading.Pin.MaxNegativeStars,
		MaxPinTipPosForOrder:     &cfg.Trading.Pin.MaxPinTipPosForOrder,
		MaxAdverseFundingRatePct: &cfg.Trading.Pin.MaxAdverseFundingRatePct,
		MaxSingleOrderUSDT:       &cfg.Risk.MaxSingleOrderUSDT,
		ETHEnabled:               &cfg.Trading.ETH.Enabled,
		ETHSpreadUSDT:            &cfg.Trading.ETH.UnilateralSpreadUSDT,
		ETHOrderQty:              &cfg.Trading.ETH.OrderQtyETH,
		ETHManualLimitEnabled:    &cfg.Trading.ETH.ManualCloseLimitEnabled,
		ETHManualLimitQty:        &cfg.Trading.ETH.ManualCloseLimitQtyETH,
		ETHManualRiseSpreadUSDT:  &cfg.Trading.ETH.ManualCloseRiseSpreadUSDT,
		WatchlistSymbols:         &wl,
		AutoLimitTier2Enabled:    &cfg.Trading.DailyWatchlist.AutoLimitTier2Enabled,
		AutoLimitRisePct:         &cfg.Trading.DailyWatchlist.AutoLimitRisePct,
		VolumeDropShortEnabled:   &cfg.Trading.DailyWatchlist.VolumeDropShortEnabled,
		VolumeDropOrderUSDT:      &cfg.Trading.DailyWatchlist.VolumeDropOrderUSDT,
	}
	return s.SaveRuntimeOverrides(ov)
}

// SaveRuntimeOverrides persists only explicitly changed runtime overrides so untouched config.yaml fields are never clobbered.
func (s *Store) SaveRuntimeOverrides(ov config.RuntimeOverrides) error {
	raw, err := json.Marshal(ov)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(
		`INSERT INTO runtime_kv(key, value, updated_at) VALUES('runtime_overrides', ?, ?)
		 ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at`,
		string(raw), time.Now().UTC(),
	)
	return err
}

// PruneOldSignals deletes signal rows older than `retention` to keep SQLite compact during 24/7 operation.
func (s *Store) PruneOldSignals(retention time.Duration) (int64, error) {
	if retention <= 0 {
		return 0, nil
	}
	cutoff := time.Now().UTC().Add(-retention)
	res, err := s.db.Exec(`DELETE FROM signals WHERE ts < ?`, cutoff)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) LoadOverrides() (*config.RuntimeOverrides, error) {
	var raw string
	err := s.db.QueryRow(`SELECT value FROM runtime_kv WHERE key='runtime_overrides'`).Scan(&raw)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ov config.RuntimeOverrides
	if err := json.Unmarshal([]byte(raw), &ov); err != nil {
		return nil, err
	}
	return &ov, nil
}

func (s *Store) InsertSignal(rec SignalRecord) (int64, error) {
	if rec.Timestamp.IsZero() {
		rec.Timestamp = time.Now().UTC()
	}
	res, err := s.db.Exec(
		`INSERT INTO signals(ts, symbol, signal_type, direction, price, amplitude, pos_stars, neg_stars, action, summary, detail_json)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.Timestamp.UTC(), rec.Symbol, rec.SignalType, rec.Direction, rec.Price, rec.Amplitude,
		rec.PosStars, rec.NegStars, rec.Action, rec.Summary, rec.DetailJSON,
	)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func (s *Store) RecentSignals(limit int) ([]SignalRecord, error) {
	if limit <= 0 {
		limit = 30
	}
	rows, err := s.db.Query(
		`SELECT id, ts, symbol, signal_type, direction, price, amplitude, pos_stars, neg_stars, action, summary, detail_json
		 FROM signals ORDER BY ts DESC LIMIT ?`, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SignalRecord
	for rows.Next() {
		var r SignalRecord
		if err := rows.Scan(&r.ID, &r.Timestamp, &r.Symbol, &r.SignalType, &r.Direction, &r.Price, &r.Amplitude,
			&r.PosStars, &r.NegStars, &r.Action, &r.Summary, &r.DetailJSON); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) InsertOrder(o OrderRecord) error {
	if o.OpenedAt.IsZero() {
		o.OpenedAt = time.Now().UTC()
	}
	if o.PositionSide == "" {
		if o.Side == "BUY" {
			o.PositionSide = "LONG"
		} else {
			o.PositionSide = "SHORT"
		}
	}
	mc := 0
	if o.ManualClose {
		mc = 1
	}
	_, err := s.db.Exec(
		`INSERT INTO orders(order_id, mode, symbol, strategy, side, position_side, stop_order_id, tp_order_id, trailing_order_id, manual_close, entry_price, quantity, notional_usdt, stop_loss, take_profit, stop_loss_pct, take_profit_pct, trailing_pct, trailing_activation_pct, best_price, status, fee_usdt, opened_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		o.OrderID, o.Mode, o.Symbol, o.Strategy, o.Side, o.PositionSide, o.StopOrderID, o.TPOrderID, o.TrailingOrderID, mc,
		o.EntryPrice, o.Quantity, o.NotionalUSDT,
		o.StopLoss, o.TakeProfit, o.StopLossPct, o.TakeProfitPct, o.TrailingPct, o.TrailingActivationPct, o.BestPrice,
		o.Status, o.FeeUSDT, o.OpenedAt.UTC(),
	)
	return err
}

func (s *Store) UpdateOrderStopID(orderID, stopOrderID string) error {
	_, err := s.db.Exec(`UPDATE orders SET stop_order_id=? WHERE order_id=?`, stopOrderID, orderID)
	return err
}

func (s *Store) UpdateOrderBestPrice(orderID string, bestPrice float64) error {
	_, err := s.db.Exec(`UPDATE orders SET best_price=? WHERE order_id=? AND status='OPEN'`, bestPrice, orderID)
	return err
}

func (s *Store) CloseOrder(orderID string, closePrice float64, reason string, realizedPnL, totalFee float64, closedAt time.Time) error {
	_, err := s.db.Exec(
		`UPDATE orders SET status='CLOSED', close_price=?, close_reason=?, realized_pnl=?, fee_usdt=?, closed_at=? WHERE order_id=?`,
		closePrice, reason, realizedPnL, totalFee, closedAt.UTC(), orderID,
	)
	return err
}

func (s *Store) OpenOrders(mode string) ([]OrderRecord, error) {
	rows, err := s.db.Query(
		`SELECT id, order_id, mode, symbol, strategy, side, position_side, stop_order_id, tp_order_id, trailing_order_id, manual_close, entry_price, quantity, notional_usdt, stop_loss, take_profit, stop_loss_pct, take_profit_pct, trailing_pct, trailing_activation_pct, best_price, status, close_price, close_reason, realized_pnl, fee_usdt, opened_at, closed_at
		 FROM orders WHERE status='OPEN' AND (?='' OR mode=?) ORDER BY opened_at DESC`,
		mode, mode,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOrders(rows)
}

func (s *Store) RecentOrders(limit int) ([]OrderRecord, error) {
	if limit <= 0 {
		limit = 30
	}
	rows, err := s.db.Query(
		`SELECT id, order_id, mode, symbol, strategy, side, position_side, stop_order_id, tp_order_id, trailing_order_id, manual_close, entry_price, quantity, notional_usdt, stop_loss, take_profit, stop_loss_pct, take_profit_pct, trailing_pct, trailing_activation_pct, best_price, status, close_price, close_reason, realized_pnl, fee_usdt, opened_at, closed_at
		 FROM orders ORDER BY opened_at DESC LIMIT ?`, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOrders(rows)
}

func (s *Store) DailyRealizedPnL(since time.Time, mode string) (float64, int, int, error) {
	var total float64
	var wins, totalClosed int
	err := s.db.QueryRow(
		`SELECT COALESCE(SUM(realized_pnl), 0),
		        COALESCE(SUM(CASE WHEN realized_pnl > 0 THEN 1 ELSE 0 END), 0),
		        COUNT(*)
		 FROM orders WHERE status='CLOSED' AND closed_at >= ? AND (?='' OR mode=?)`,
		since.UTC(), mode, mode,
	).Scan(&total, &wins, &totalClosed)
	return total, wins, totalClosed, err
}

func scanOrders(rows *sql.Rows) ([]OrderRecord, error) {
	var out []OrderRecord
	for rows.Next() {
		var o OrderRecord
		var closedAt sql.NullTime
		var mc int
		if err := rows.Scan(
			&o.ID, &o.OrderID, &o.Mode, &o.Symbol, &o.Strategy, &o.Side,
			&o.PositionSide, &o.StopOrderID, &o.TPOrderID, &o.TrailingOrderID, &mc,
			&o.EntryPrice, &o.Quantity, &o.NotionalUSDT, &o.StopLoss, &o.TakeProfit,
			&o.StopLossPct, &o.TakeProfitPct, &o.TrailingPct, &o.TrailingActivationPct, &o.BestPrice,
			&o.Status, &o.ClosePrice, &o.CloseReason, &o.RealizedPnL, &o.FeeUSDT,
			&o.OpenedAt, &closedAt,
		); err != nil {
			return nil, err
		}
		o.ManualClose = mc != 0
		if o.PositionSide == "" {
			if o.Side == "BUY" {
				o.PositionSide = "LONG"
			} else {
				o.PositionSide = "SHORT"
			}
		}
		if closedAt.Valid {
			t := closedAt.Time
			o.ClosedAt = &t
		}
		out = append(out, o)
	}
	return out, rows.Err()
}
