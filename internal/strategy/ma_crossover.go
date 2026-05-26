// Package strategy implements trading signal generation.
//
// TODO: Add backtest support — replay historical bars through OnPrice to
// evaluate strategy performance before trading live (or paper trading).
package strategy

import (
	"log"
	"math"
	"time"
)

// SignalType represents the trading action recommended by the strategy.
type SignalType int

const (
	Hold SignalType = iota
	Buy
	Sell
)

func (s SignalType) String() string {
	switch s {
	case Buy:
		return "BUY"
	case Sell:
		return "SELL"
	default:
		return "HOLD"
	}
}

// Signal is the output of the strategy engine for a single price update.
type Signal struct {
	Type      SignalType
	Symbol    string
	Price     float64
	FastMA    float64
	SlowMA    float64
	Reason    string
	Timestamp time.Time
}

// signalCooldown is the minimum time between consecutive signals of the same
// type (BUY or SELL). On noisy tick streams (e.g. crypto), MAs can cross back
// and forth many times per second — the cooldown suppresses whipsaw signals.
const signalCooldown = 30 * time.Second

// MACrossover implements a Moving Average Crossover strategy.
// A golden cross (fast MA crosses above slow MA) generates a BUY signal.
// A death cross (fast MA crosses below slow MA) generates a SELL signal.
type MACrossover struct {
	fastPeriod   int
	slowPeriod   int
	minGapPct    float64   // minimum MA separation (as fraction of price) to emit a signal
	prices       []float64
	prevFastMA   float64
	prevSlowMA   float64
	seeded       bool      // true after the first full slow-period window is populated
	lastBuyTime  time.Time // when the last BUY signal was emitted
	lastSellTime time.Time // when the last SELL signal was emitted
}

// NewMACrossover creates a MACrossover strategy.
// fastPeriod must be less than slowPeriod.
// minGapPct is the minimum fractional separation between fast and slow MA required
// to emit a signal (e.g. 0.001 = 0.1%). Use 0 to disable the filter.
func NewMACrossover(fastPeriod, slowPeriod int, minGapPct float64) *MACrossover {
	if fastPeriod >= slowPeriod {
		panic("strategy: fastPeriod must be less than slowPeriod")
	}
	if fastPeriod < 1 || slowPeriod < 2 {
		panic("strategy: periods must be positive integers")
	}
	return &MACrossover{
		fastPeriod: fastPeriod,
		slowPeriod: slowPeriod,
		minGapPct:  minGapPct,
		prices:     make([]float64, 0, slowPeriod),
	}
}

// OnPrice accepts a new price, updates the rolling window, and returns a Signal.
// It returns HOLD with a "warming up" reason until enough data has been collected.
func (m *MACrossover) OnPrice(symbol string, price float64) Signal {
	// Append to rolling window, capping at slowPeriod length.
	m.prices = append(m.prices, price)
	if len(m.prices) > m.slowPeriod {
		m.prices = m.prices[len(m.prices)-m.slowPeriod:]
	}

	// Not enough data yet.
	if len(m.prices) < m.slowPeriod {
		return Signal{
			Type:      Hold,
			Symbol:    symbol,
			Price:     price,
			Reason:    "warming up",
			Timestamp: time.Now().UTC(),
		}
	}

	fastMA := average(m.prices[len(m.prices)-m.fastPeriod:])
	slowMA := average(m.prices)

	var sig Signal
	sig.Symbol = symbol
	sig.Price = price
	sig.FastMA = fastMA
	sig.SlowMA = slowMA
	sig.Timestamp = time.Now().UTC()

	if !m.seeded {
		// First time we have a full window — store MAs, emit HOLD.
		m.prevFastMA = fastMA
		m.prevSlowMA = slowMA
		m.seeded = true
		sig.Type = Hold
		sig.Reason = "initialised"
		return sig
	}

	// Compute gap for the filter applied inside each crossover case.
	gap := math.Abs(fastMA-slowMA) / slowMA

	switch {
	case m.prevFastMA <= m.prevSlowMA && fastMA > slowMA:
		if m.minGapPct > 0 && gap < m.minGapPct {
			log.Printf("[%s] [STRATEGY] %s gap filter suppressed BUY fastMA=%.2f slowMA=%.2f gap=%.4f%%",
				nowUTC(), symbol, fastMA, slowMA, gap*100)
			sig.Type = Hold
			sig.Reason = "gap too small"
		} else if time.Since(m.lastBuyTime) < signalCooldown {
			sig.Type = Hold
			sig.Reason = "cooldown"
		} else {
			sig.Type = Buy
			sig.Reason = "golden cross"
			m.lastBuyTime = time.Now()
		}
	case m.prevFastMA >= m.prevSlowMA && fastMA < slowMA:
		if m.minGapPct > 0 && gap < m.minGapPct {
			log.Printf("[%s] [STRATEGY] %s gap filter suppressed SELL fastMA=%.2f slowMA=%.2f gap=%.4f%%",
				nowUTC(), symbol, fastMA, slowMA, gap*100)
			sig.Type = Hold
			sig.Reason = "gap too small"
		} else if time.Since(m.lastSellTime) < signalCooldown {
			sig.Type = Hold
			sig.Reason = "cooldown"
		} else {
			sig.Type = Sell
			sig.Reason = "death cross"
			m.lastSellTime = time.Now()
		}
	default:
		sig.Type = Hold
	}

	m.prevFastMA = fastMA
	m.prevSlowMA = slowMA
	return sig
}

// FastMA returns the most recently computed fast moving average (for logging).
func (m *MACrossover) FastMA() float64 {
	if len(m.prices) < m.fastPeriod {
		return 0
	}
	return average(m.prices[len(m.prices)-m.fastPeriod:])
}

// SlowMA returns the most recently computed slow moving average (for logging).
func (m *MACrossover) SlowMA() float64 {
	if len(m.prices) < m.slowPeriod {
		return 0
	}
	return average(m.prices)
}

// Ready reports whether the strategy has collected enough data to generate signals.
func (m *MACrossover) Ready() bool {
	return m.seeded
}

// Name returns the strategy identifier.
func (m *MACrossover) Name() string { return "MA_CROSSOVER" }

func nowUTC() string {
	return time.Now().UTC().Format(time.RFC3339)
}

// average returns the arithmetic mean of a slice of float64 values.
func average(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	var sum float64
	for _, v := range vals {
		sum += v
	}
	return sum / float64(len(vals))
}
