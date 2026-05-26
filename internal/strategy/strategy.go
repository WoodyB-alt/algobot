// Package strategy implements trading signal generation.
package strategy

// Strategy is the common interface implemented by all trading strategies.
// Each strategy receives price ticks via OnPrice and emits a Signal.
type Strategy interface {
	// OnPrice processes a new mid-price tick and returns a trading signal.
	OnPrice(symbol string, price float64) Signal
	// Ready reports whether the strategy has collected enough data to emit signals.
	Ready() bool
	// Name returns a short identifier used in log and order attribution (e.g. "RSI").
	Name() string
}
