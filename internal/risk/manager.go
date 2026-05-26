// Package risk enforces trading limits and manages the kill switch.
package risk

import (
	"log"
	"sync"
	"time"
)

// Order describes a proposed trade for approval.
// Qty is float64 to support fractional quantities for cryptocurrency assets.
type Order struct {
	Symbol      string
	Side        string // "buy" or "sell"
	Qty         float64
	NotionalUSD float64
}

// Manager enforces position limits and a daily drawdown kill switch.
// All exported methods are safe for concurrent use.
type Manager struct {
	// MaxPositionUSD is the maximum notional exposure allowed per symbol.
	MaxPositionUSD float64

	// TODO: when moving to live trading, review MAX_TOTAL_EXPOSURE_USD relative to account size.
	// MaxTotalExposureUSD is the aggregate notional cap across all open positions.
	MaxTotalExposureUSD float64

	// MaxDailyDrawdownUSD is the total unrealized loss at which the kill switch fires.
	MaxDailyDrawdownUSD float64

	mu            sync.Mutex
	positions     map[string]float64 // per-symbol notional exposure (approved buys minus sells)
	unrealizedPnL map[string]float64 // per-symbol unrealized P&L (overwritten each check)
	dailyPnL      float64            // aggregate unrealized P&L (sum of unrealizedPnL values)
	killed        bool
}

// NewManager creates a Manager with the given limits.
func NewManager(maxPosition, maxTotalExposure, maxDrawdown float64) *Manager {
	return &Manager{
		MaxPositionUSD:      maxPosition,
		MaxTotalExposureUSD: maxTotalExposure,
		MaxDailyDrawdownUSD: maxDrawdown,
		positions:           make(map[string]float64),
		unrealizedPnL:       make(map[string]float64),
	}
}

// Approve checks whether an order is permitted under current risk limits.
// It returns (true, "") on approval or (false, reason) on rejection.
// Approved buy orders update the per-symbol and total notional tracking.
func (rm *Manager) Approve(order Order) (bool, string) {
	rm.mu.Lock()
	defer rm.mu.Unlock()

	if rm.killed {
		reason := "kill switch active (daily drawdown exceeded)"
		log.Printf("[%s] [RISK]     %s %s rejected: %s",
			nowUTC(), order.Symbol, upperSide(order.Side), reason)
		return false, reason
	}

	if order.Side == "buy" {
		// Check total exposure cap first.
		totalExposure := rm.totalPositionLocked()
		if totalExposure+order.NotionalUSD > rm.MaxTotalExposureUSD {
			reason := "would exceed total exposure limit"
			log.Printf("[%s] [RISK]     %s %s rejected: %s (total=%.2f limit=%.2f)",
				nowUTC(), order.Symbol, upperSide(order.Side), reason,
				totalExposure, rm.MaxTotalExposureUSD)
			return false, reason
		}

		// Check per-symbol position cap.
		// Epsilon absorbs fractional qty rounding on crypto — e.g. BTC at $90k
		// rounds to 6 decimal places, producing a notional up to ~$0.50 above the cap.
		const positionEpsilon = 1.00
		symPos := rm.positions[order.Symbol]
		if symPos+order.NotionalUSD > rm.MaxPositionUSD+positionEpsilon {
			reason := "would exceed per-symbol position limit"
			log.Printf("[%s] [RISK]     %s %s rejected: %s (symbol=%.2f limit=%.2f)",
				nowUTC(), order.Symbol, upperSide(order.Side), reason,
				symPos, rm.MaxPositionUSD)
			return false, reason
		}

		rm.positions[order.Symbol] += order.NotionalUSD

	} else if order.Side == "sell" {
		// Hard-reject if we have no meaningful position — prevents phantom shorts.
		const minPositionToSell = 1.00
		if rm.positions[order.Symbol] < minPositionToSell {
			log.Printf("[%s] [RISK]     %s SELL skipped: no position held (recorded=$%.4f)",
				nowUTC(), order.Symbol, rm.positions[order.Symbol])
			return false, "no position held"
		}
		if rm.positions[order.Symbol] >= order.NotionalUSD {
			rm.positions[order.Symbol] -= order.NotionalUSD
		} else {
			rm.positions[order.Symbol] = 0
		}
		// Zero out dust amounts left by fractional qty rounding to prevent
		// ghost positions blocking future buys.
		const dustThreshold = 5.00
		if remaining := rm.positions[order.Symbol]; remaining > 0 && remaining < dustThreshold {
			log.Printf("[%s] [RISK]     %s dust position $%.4f zeroed out",
				nowUTC(), order.Symbol, remaining)
			rm.positions[order.Symbol] = 0
		}
	}

	log.Printf("[%s] [RISK]     %s %s approved notional=$%.2f",
		nowUTC(), order.Symbol, upperSide(order.Side), order.NotionalUSD)
	return true, ""
}

// SetUnrealizedPnL overwrites the unrealized P&L for one symbol and recomputes
// the aggregate daily P&L. This does not accumulate — each call replaces the
// previous value for that symbol, preventing double-counting when called
// repeatedly on the same polling interval.
func (rm *Manager) SetUnrealizedPnL(symbol string, pnl float64) {
	rm.mu.Lock()
	defer rm.mu.Unlock()

	rm.unrealizedPnL[symbol] = pnl

	// Recompute aggregate from scratch to avoid accumulation drift.
	var total float64
	for _, v := range rm.unrealizedPnL {
		total += v
	}
	rm.dailyPnL = total

	if !rm.killed && rm.dailyPnL < -rm.MaxDailyDrawdownUSD {
		rm.killed = true
		log.Printf("[%s] [RISK]     KILL SWITCH ACTIVATED — daily drawdown $%.2f exceeded limit $%.2f",
			nowUTC(), -rm.dailyPnL, rm.MaxDailyDrawdownUSD)
	}
}

// IsKilled reports whether the kill switch has been activated.
func (rm *Manager) IsKilled() bool {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	return rm.killed
}

// Reset clears all per-symbol and aggregate state (call at market open or start of day).
func (rm *Manager) Reset() {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	rm.positions = make(map[string]float64)
	rm.unrealizedPnL = make(map[string]float64)
	rm.dailyPnL = 0
	rm.killed = false
	log.Printf("[%s] [RISK]     daily state reset", nowUTC())
}

// totalPositionLocked returns the sum of all per-symbol positions.
// Caller must hold rm.mu.
func (rm *Manager) totalPositionLocked() float64 {
	var total float64
	for _, v := range rm.positions {
		total += v
	}
	return total
}

func upperSide(side string) string {
	if side == "buy" {
		return "BUY"
	}
	if side == "sell" {
		return "SELL"
	}
	return side
}

func nowUTC() string {
	return time.Now().UTC().Format(time.RFC3339)
}
