// Package db provides a SQLite-backed persistence layer for algobot.
// It stores every executed order, tracks closed positions with P&L,
// and records periodic price snapshots for the trading dashboard.
package db

import (
	"database/sql"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	_ "modernc.org/sqlite"
)

// DB wraps a SQLite connection and exposes typed persistence methods.
type DB struct {
	sql *sql.DB
}

// Trade represents a single executed order (BUY or SELL).
type Trade struct {
	ID          int64
	Symbol      string
	Strategy    string
	Side        string // "BUY" or "SELL"
	Qty         float64
	Price       float64
	NotionalUSD float64
	Reason      string
	OrderID     string
	FastMA      float64
	SlowMA      float64
	RSI         float64
	ATR         float64
	CreatedAt   time.Time
}

// ClosedPosition represents a matched BUY+SELL pair with realised P&L.
// P&L is computed as ExitNotional - EntryNotional so that fractional qty
// differences (e.g. BUY 0.007006 vs SELL 0.006988 on crypto) are reflected.
type ClosedPosition struct {
	ID            int64
	Symbol        string
	Strategy      string
	EntryPrice    float64
	ExitPrice     float64
	EntryQty      float64 // qty filled on the BUY side
	ExitQty       float64 // qty filled on the SELL side (may differ due to rounding)
	EntryNotional float64 // EntryQty × EntryPrice
	ExitNotional  float64 // ExitQty  × ExitPrice
	PnLUSD        float64 // ExitNotional - EntryNotional
	PnLPct        float64 // PnLUSD / EntryNotional (decimal, not ×100)
	DurationSecs  int64
	EntryTime     time.Time
	ExitTime      time.Time
	CreatedAt     time.Time
}

// Stats holds aggregated summary metrics for the dashboard header cards.
type Stats struct {
	TotalPnL           float64
	WinRate            float64
	BestTrade          float64
	WorstTrade         float64
	TotalTrades        int
	ClosedTrades       int
	MostActiveSymbol   string
	MostActiveStrategy string
	LastUpdated        string
}

// StrategyStats holds per-strategy performance breakdown.
type StrategyStats struct {
	Strategy string
	Trades   int
	WinRate  float64
	TotalPnL float64
	AvgPnL   float64
}

// PnLPoint is one data point in the cumulative P&L time series.
type PnLPoint struct {
	Time   string
	PnLUSD float64
}

// SymbolStats holds per-symbol trade counts, P&L, and latest price quotes.
type SymbolStats struct {
	Symbol      string
	Trades      int
	TotalPnL    float64
	WinRate     float64
	LastBid     float64
	LastAsk     float64
	LastMid     float64
	LastUpdated string
}

// NewDB opens (or creates) the SQLite database at path.
// The parent directory is created automatically. WAL mode is enabled
// for concurrent dashboard reads while the bot writes.
func NewDB(path string) (*DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("db: create directory: %w", err)
	}

	sqlDB, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("db: open: %w", err)
	}

	// One writer at a time; the dashboard reads are read-only from a separate process.
	sqlDB.SetMaxOpenConns(1)

	if _, err := sqlDB.Exec("PRAGMA journal_mode=WAL"); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("db: enable WAL: %w", err)
	}

	d := &DB{sql: sqlDB}
	if err := d.migrate(); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("db: migrate: %w", err)
	}
	return d, nil
}

// Close releases the underlying database connection.
func (d *DB) Close() error { return d.sql.Close() }

func (d *DB) migrate() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS trades (
			id              INTEGER PRIMARY KEY AUTOINCREMENT,
			symbol          TEXT NOT NULL,
			strategy        TEXT NOT NULL,
			side            TEXT NOT NULL,
			qty             REAL NOT NULL,
			price           REAL NOT NULL,
			notional_usd    REAL NOT NULL,
			reason          TEXT NOT NULL,
			order_id        TEXT NOT NULL,
			fast_ma         REAL,
			slow_ma         REAL,
			rsi             REAL,
			atr             REAL,
			created_at      DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS closed_positions (
			id              INTEGER PRIMARY KEY AUTOINCREMENT,
			symbol          TEXT NOT NULL,
			strategy        TEXT NOT NULL,
			entry_price     REAL NOT NULL,
			exit_price      REAL NOT NULL,
			qty             REAL NOT NULL DEFAULT 0,
			entry_qty       REAL NOT NULL DEFAULT 0,
			exit_qty        REAL NOT NULL DEFAULT 0,
			entry_notional  REAL NOT NULL,
			exit_notional   REAL NOT NULL,
			pnl_usd         REAL NOT NULL,
			pnl_pct         REAL NOT NULL,
			duration_secs   INTEGER NOT NULL,
			entry_time      DATETIME NOT NULL,
			exit_time       DATETIME NOT NULL,
			created_at      DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS feed_snapshots (
			id              INTEGER PRIMARY KEY AUTOINCREMENT,
			symbol          TEXT NOT NULL,
			bid             REAL NOT NULL,
			ask             REAL NOT NULL,
			mid             REAL NOT NULL,
			created_at      DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
	}
	for _, s := range stmts {
		if _, err := d.sql.Exec(s); err != nil {
			return err
		}
	}

	// Add entry_qty / exit_qty to existing databases that pre-date these columns.
	// SQLite returns an error if the column already exists — that is expected and ignored.
	for _, col := range []string{
		`ALTER TABLE closed_positions ADD COLUMN entry_qty REAL NOT NULL DEFAULT 0`,
		`ALTER TABLE closed_positions ADD COLUMN exit_qty  REAL NOT NULL DEFAULT 0`,
	} {
		_, _ = d.sql.Exec(col)
	}

	return nil
}

// RecordTrade persists an executed order.
func (d *DB) RecordTrade(t Trade) error {
	_, err := d.sql.Exec(`
		INSERT INTO trades (symbol, strategy, side, qty, price, notional_usd, reason, order_id, fast_ma, slow_ma, rsi, atr)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		t.Symbol, t.Strategy, t.Side, t.Qty, t.Price, t.NotionalUSD,
		t.Reason, t.OrderID, t.FastMA, t.SlowMA, t.RSI, t.ATR,
	)
	return err
}

// ClosePosition persists a matched BUY+SELL pair with realised P&L.
// PnLUSD must be set to ExitNotional - EntryNotional by the caller.
func (d *DB) ClosePosition(p ClosedPosition) error {
	_, err := d.sql.Exec(`
		INSERT INTO closed_positions
			(symbol, strategy, entry_price, exit_price, qty, entry_qty, exit_qty,
			 entry_notional, exit_notional, pnl_usd, pnl_pct, duration_secs, entry_time, exit_time)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		p.Symbol, p.Strategy, p.EntryPrice, p.ExitPrice,
		p.EntryQty, // qty kept for backward compat
		p.EntryQty, p.ExitQty,
		p.EntryNotional, p.ExitNotional, p.PnLUSD, p.PnLPct,
		p.DurationSecs, p.EntryTime.UTC().Format(time.RFC3339),
		p.ExitTime.UTC().Format(time.RFC3339),
	)
	return err
}

// CorrectPnL recalculates pnl_usd and pnl_pct for all existing closed_positions
// rows using exit_notional - entry_notional. Call this once on dashboard startup
// to fix records written by earlier versions that used an incorrect formula.
func (d *DB) CorrectPnL() error {
	_, err := d.sql.Exec(`
		UPDATE closed_positions
		SET
			pnl_usd = exit_notional - entry_notional,
			pnl_pct = CASE WHEN entry_notional > 0
			               THEN (exit_notional - entry_notional) / entry_notional
			               ELSE 0 END
		WHERE entry_notional > 0 AND exit_notional IS NOT NULL`)
	return err
}

// RecordFeedSnapshot stores a periodic bid/ask snapshot for a symbol.
func (d *DB) RecordFeedSnapshot(symbol string, bid, ask float64) error {
	mid := (bid + ask) / 2
	_, err := d.sql.Exec(
		`INSERT INTO feed_snapshots (symbol, bid, ask, mid) VALUES (?, ?, ?, ?)`,
		symbol, bid, ask, mid,
	)
	return err
}

// GetStats returns aggregated summary statistics for the dashboard.
func (d *DB) GetStats() (Stats, error) {
	var s Stats

	// Aggregate from closed_positions.
	row := d.sql.QueryRow(`
		SELECT
			COALESCE(SUM(pnl_usd), 0),
			COUNT(*),
			COALESCE(CAST(SUM(CASE WHEN pnl_usd > 0 THEN 1 ELSE 0 END) AS REAL) / NULLIF(COUNT(*), 0), 0),
			COALESCE(MAX(pnl_usd), 0),
			COALESCE(MIN(pnl_usd), 0)
		FROM closed_positions`)
	if err := row.Scan(&s.TotalPnL, &s.ClosedTrades, &s.WinRate, &s.BestTrade, &s.WorstTrade); err != nil {
		return s, err
	}

	// Total executed orders.
	if err := d.sql.QueryRow(`SELECT COUNT(*) FROM trades`).Scan(&s.TotalTrades); err != nil {
		return s, err
	}

	// Most active symbol by trade count.
	row = d.sql.QueryRow(`SELECT symbol FROM trades GROUP BY symbol ORDER BY COUNT(*) DESC LIMIT 1`)
	_ = row.Scan(&s.MostActiveSymbol)

	// Most active strategy.
	row = d.sql.QueryRow(`SELECT strategy FROM trades GROUP BY strategy ORDER BY COUNT(*) DESC LIMIT 1`)
	_ = row.Scan(&s.MostActiveStrategy)

	// Last activity time.
	row = d.sql.QueryRow(`
		SELECT MAX(created_at) FROM (
			SELECT created_at FROM trades
			UNION ALL
			SELECT created_at FROM feed_snapshots
		)`)
	_ = row.Scan(&s.LastUpdated)

	return s, nil
}

// GetRecentTrades returns the most recent trades, newest first.
func (d *DB) GetRecentTrades(limit int) ([]Trade, error) {
	rows, err := d.sql.Query(`
		SELECT id, symbol, strategy, side, qty, price, notional_usd, reason, order_id,
		       COALESCE(fast_ma,0), COALESCE(slow_ma,0), COALESCE(rsi,0), COALESCE(atr,0), created_at
		FROM trades
		ORDER BY id DESC
		LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var trades []Trade
	for rows.Next() {
		var t Trade
		var createdAt string
		if err := rows.Scan(
			&t.ID, &t.Symbol, &t.Strategy, &t.Side, &t.Qty, &t.Price,
			&t.NotionalUSD, &t.Reason, &t.OrderID,
			&t.FastMA, &t.SlowMA, &t.RSI, &t.ATR, &createdAt,
		); err != nil {
			return nil, err
		}
		t.CreatedAt, _ = time.Parse(time.RFC3339, createdAt)
		if t.CreatedAt.IsZero() {
			t.CreatedAt, _ = time.Parse("2006-01-02 15:04:05", createdAt)
		}
		trades = append(trades, t)
	}
	return trades, rows.Err()
}

// GetClosedPositions returns the most recent closed positions, newest first.
func (d *DB) GetClosedPositions(limit int) ([]ClosedPosition, error) {
	rows, err := d.sql.Query(`
		SELECT id, symbol, strategy, entry_price, exit_price, entry_qty, exit_qty,
		       entry_notional, exit_notional, pnl_usd, pnl_pct,
		       duration_secs, entry_time, exit_time, created_at
		FROM closed_positions
		ORDER BY id DESC
		LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var positions []ClosedPosition
	for rows.Next() {
		var p ClosedPosition
		var entryTime, exitTime, createdAt string
		if err := rows.Scan(
			&p.ID, &p.Symbol, &p.Strategy, &p.EntryPrice, &p.ExitPrice,
			&p.EntryQty, &p.ExitQty,
			&p.EntryNotional, &p.ExitNotional, &p.PnLUSD, &p.PnLPct,
			&p.DurationSecs, &entryTime, &exitTime, &createdAt,
		); err != nil {
			return nil, err
		}
		p.EntryTime, _ = parseTime(entryTime)
		p.ExitTime, _ = parseTime(exitTime)
		p.CreatedAt, _ = parseTime(createdAt)
		positions = append(positions, p)
	}
	return positions, rows.Err()
}

// GetPnLSeries returns a cumulative P&L time series ordered by exit time.
func (d *DB) GetPnLSeries() ([]PnLPoint, error) {
	rows, err := d.sql.Query(`
		SELECT exit_time, SUM(pnl_usd) OVER (ORDER BY exit_time, id ROWS UNBOUNDED PRECEDING) AS cumulative
		FROM closed_positions
		ORDER BY exit_time, id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var points []PnLPoint
	for rows.Next() {
		var p PnLPoint
		if err := rows.Scan(&p.Time, &p.PnLUSD); err != nil {
			return nil, err
		}
		points = append(points, p)
	}
	return points, rows.Err()
}

// GetStrategyBreakdown returns per-strategy performance ranked by total P&L.
func (d *DB) GetStrategyBreakdown() ([]StrategyStats, error) {
	rows, err := d.sql.Query(`
		SELECT
			strategy,
			COUNT(*) AS trades,
			CAST(SUM(CASE WHEN pnl_usd > 0 THEN 1 ELSE 0 END) AS REAL) / COUNT(*) AS win_rate,
			SUM(pnl_usd) AS total_pnl,
			AVG(pnl_usd) AS avg_pnl
		FROM closed_positions
		GROUP BY strategy
		ORDER BY total_pnl DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var stats []StrategyStats
	for rows.Next() {
		var s StrategyStats
		if err := rows.Scan(&s.Strategy, &s.Trades, &s.WinRate, &s.TotalPnL, &s.AvgPnL); err != nil {
			return nil, err
		}
		stats = append(stats, s)
	}
	return stats, rows.Err()
}

// GetSymbolStats returns per-symbol trade stats combined with latest feed quotes.
func (d *DB) GetSymbolStats() ([]SymbolStats, error) {
	// P&L stats from closed_positions.
	pnlRows, err := d.sql.Query(`
		SELECT
			symbol,
			COUNT(*) AS trades,
			SUM(pnl_usd) AS total_pnl,
			CAST(SUM(CASE WHEN pnl_usd > 0 THEN 1 ELSE 0 END) AS REAL) / COUNT(*) AS win_rate
		FROM closed_positions
		GROUP BY symbol`)
	if err != nil {
		return nil, err
	}
	defer pnlRows.Close()

	type pnlRow struct {
		trades   int
		totalPnL float64
		winRate  float64
	}
	pnlMap := make(map[string]pnlRow)
	for pnlRows.Next() {
		var sym string
		var r pnlRow
		if err := pnlRows.Scan(&sym, &r.trades, &r.totalPnL, &r.winRate); err != nil {
			return nil, err
		}
		pnlMap[sym] = r
	}
	if err := pnlRows.Err(); err != nil {
		return nil, err
	}

	// Latest feed snapshot per symbol.
	snapRows, err := d.sql.Query(`
		SELECT symbol, bid, ask, mid, created_at
		FROM feed_snapshots
		WHERE id IN (SELECT MAX(id) FROM feed_snapshots GROUP BY symbol)`)
	if err != nil {
		return nil, err
	}
	defer snapRows.Close()

	type snapRow struct {
		bid, ask, mid float64
		updatedAt     string
	}
	snapMap := make(map[string]snapRow)
	for snapRows.Next() {
		var sym string
		var r snapRow
		if err := snapRows.Scan(&sym, &r.bid, &r.ask, &r.mid, &r.updatedAt); err != nil {
			return nil, err
		}
		snapMap[sym] = r
	}
	if err := snapRows.Err(); err != nil {
		return nil, err
	}

	// Collect all known symbols from trades table.
	symRows, err := d.sql.Query(`SELECT DISTINCT symbol FROM trades ORDER BY symbol`)
	if err != nil {
		return nil, err
	}
	defer symRows.Close()

	var result []SymbolStats
	for symRows.Next() {
		var sym string
		if err := symRows.Scan(&sym); err != nil {
			return nil, err
		}
		ss := SymbolStats{Symbol: sym}
		if p, ok := pnlMap[sym]; ok {
			ss.Trades = p.trades
			ss.TotalPnL = p.totalPnL
			ss.WinRate = p.winRate
		}
		if sn, ok := snapMap[sym]; ok {
			ss.LastBid = sn.bid
			ss.LastAsk = sn.ask
			ss.LastMid = sn.mid
			ss.LastUpdated = sn.updatedAt
		}
		result = append(result, ss)
	}
	return result, symRows.Err()
}

// ExportCSV writes all closed positions to w as CSV.
func (d *DB) ExportCSV(w io.Writer) error {
	rows, err := d.sql.Query(`
		SELECT id, symbol, strategy, entry_price, exit_price, entry_qty, exit_qty,
		       entry_notional, exit_notional, pnl_usd, pnl_pct,
		       duration_secs, entry_time, exit_time
		FROM closed_positions
		ORDER BY exit_time, id`)
	if err != nil {
		return err
	}
	defer rows.Close()

	cw := csv.NewWriter(w)
	_ = cw.Write([]string{
		"id", "symbol", "strategy",
		"entry_price", "exit_price", "entry_qty", "exit_qty",
		"entry_notional", "exit_notional",
		"pnl_usd", "pnl_pct", "duration_secs",
		"entry_time", "exit_time",
	})

	for rows.Next() {
		var (
			id                         int64
			symbol, strat              string
			entryPrice, exitPrice      float64
			entryQty, exitQty          float64
			entryNotional, exitNotional float64
			pnlUSD, pnlPct             float64
			durationSecs               int64
			entryTime, exitTime        string
		)
		if err := rows.Scan(
			&id, &symbol, &strat,
			&entryPrice, &exitPrice, &entryQty, &exitQty,
			&entryNotional, &exitNotional,
			&pnlUSD, &pnlPct, &durationSecs,
			&entryTime, &exitTime,
		); err != nil {
			return err
		}
		_ = cw.Write([]string{
			strconv.FormatInt(id, 10), symbol, strat,
			strconv.FormatFloat(entryPrice, 'f', 8, 64),
			strconv.FormatFloat(exitPrice, 'f', 8, 64),
			strconv.FormatFloat(entryQty, 'f', 8, 64),
			strconv.FormatFloat(exitQty, 'f', 8, 64),
			strconv.FormatFloat(entryNotional, 'f', 2, 64),
			strconv.FormatFloat(exitNotional, 'f', 2, 64),
			strconv.FormatFloat(pnlUSD, 'f', 4, 64),
			strconv.FormatFloat(pnlPct, 'f', 6, 64),
			strconv.FormatInt(durationSecs, 10),
			entryTime, exitTime,
		})
	}
	cw.Flush()
	if err := rows.Err(); err != nil {
		return err
	}
	return cw.Error()
}

// parseTime parses an RFC3339 or SQLite datetime string.
func parseTime(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	return time.Parse("2006-01-02 15:04:05", s)
}
