package strategy

import (
	"fmt"
	"log"
	"math"
	"time"
)

// RSI implements the Relative Strength Index mean-reversion strategy.
// It buys when RSI crosses below the oversold threshold and sells when
// RSI crosses above the overbought threshold.
// An optional ATR gate suppresses signals when recent volatility is too
// low to justify the bid-ask spread cost of entering and exiting.
type RSI struct {
	period              int
	oversoldThreshold   float64
	overboughtThreshold float64
	prices              []float64 // rolling window of period+1 prices
	prevRSI             float64
	currentRSI          float64 // most recently computed RSI; 0 if not yet seeded
	seeded              bool
	lastBuyTime         time.Time
	lastSellTime        time.Time

	// ATR gate (true-range approximation for tick data).
	// Only active when atrPctMinimum > 0.
	atrPeriod      int
	atrPctMinimum  float64 // minimum ATR as % of price required to fire; 0 = disabled
	trueRanges     []float64
	atrPrevPrice   float64
	atrPrevSeeded  bool
}

// NewRSI creates an RSI strategy instance.
// period is the number of price-change intervals used (typically 14).
// oversold and overbought are the RSI thresholds for BUY and SELL signals.
// atrPeriod and atrPctMinimum control the volatility gate: a signal is only
// emitted when ATR / price * 100 >= atrPctMinimum. This percentage-based check
// scales automatically — 0.15% requires ~$112 move on BTC but only ~$3.45 on ETH.
// Set atrPctMinimum to 0 to disable the gate entirely.
func NewRSI(period int, oversold, overbought float64, atrPeriod int, atrPctMinimum float64) *RSI {
	if period < 2 {
		panic("strategy: RSI period must be >= 2")
	}
	if oversold >= overbought {
		panic("strategy: RSI oversold must be less than overbought")
	}
	if atrPeriod < 1 {
		atrPeriod = 1
	}
	return &RSI{
		period:              period,
		oversoldThreshold:   oversold,
		overboughtThreshold: overbought,
		prices:              make([]float64, 0, period+1),
		atrPeriod:           atrPeriod,
		atrPctMinimum:       atrPctMinimum,
		trueRanges:          make([]float64, 0, atrPeriod),
	}
}

// Name returns the strategy identifier.
func (r *RSI) Name() string { return "RSI" }

// Ready reports whether the strategy has collected enough data to generate signals.
func (r *RSI) Ready() bool { return r.seeded }

// CurrentRSI returns the most recently computed RSI value, or 0 if not yet seeded.
func (r *RSI) CurrentRSI() float64 { return r.currentRSI }

// OnPrice processes a new price tick and returns a trading signal.
func (r *RSI) OnPrice(symbol string, price float64) Signal {
	// Maintain ATR rolling window (true-range approximation for tick data).
	if r.atrPrevSeeded {
		tr := math.Abs(price - r.atrPrevPrice)
		r.trueRanges = append(r.trueRanges, tr)
		if len(r.trueRanges) > r.atrPeriod {
			r.trueRanges = r.trueRanges[len(r.trueRanges)-r.atrPeriod:]
		}
	}
	r.atrPrevPrice = price
	r.atrPrevSeeded = true

	r.prices = append(r.prices, price)
	if len(r.prices) > r.period+1 {
		r.prices = r.prices[len(r.prices)-(r.period+1):]
	}

	// Need period+1 prices to compute period price changes.
	if len(r.prices) < r.period+1 {
		return Signal{
			Type:      Hold,
			Symbol:    symbol,
			Price:     price,
			Reason:    "warming up",
			Timestamp: time.Now().UTC(),
		}
	}

	rsi := computeRSI(r.prices)
	r.currentRSI = rsi

	if !r.seeded {
		r.prevRSI = rsi
		r.seeded = true
		return Signal{
			Type:      Hold,
			Symbol:    symbol,
			Price:     price,
			Reason:    "initialised",
			Timestamp: time.Now().UTC(),
		}
	}

	sig := Signal{Symbol: symbol, Price: price, Timestamp: time.Now().UTC()}

	switch {
	case r.prevRSI >= r.oversoldThreshold && rsi < r.oversoldThreshold:
		// RSI crossed below oversold threshold — log the attempt then check gates.
		log.Printf("[%s] [STRATEGY] %s RSI signal: rsi=%.1f threshold=oversold(%.0f)",
			nowUTC(), symbol, rsi, r.oversoldThreshold)
		atr := average(r.trueRanges)
		atrPct := 0.0
		if price > 0 {
			atrPct = (atr / price) * 100
		}
		if r.atrPctMinimum > 0 && len(r.trueRanges) == r.atrPeriod && atrPct < r.atrPctMinimum {
			log.Printf("[%s] [STRATEGY] %s RSI gate: rsi=%.1f atr=%.4f (%.4f%%) min=%.4f%% — ATR too small",
				nowUTC(), symbol, rsi, atr, atrPct, r.atrPctMinimum)
			sig.Type = Hold
			sig.Reason = fmt.Sprintf("RSI oversold (%.1f) — ATR gate", rsi)
		} else if time.Since(r.lastBuyTime) < signalCooldown {
			log.Printf("[%s] [STRATEGY] %s RSI cooldown active", nowUTC(), symbol)
			sig.Type = Hold
			sig.Reason = "cooldown"
		} else {
			sig.Type = Buy
			sig.Reason = fmt.Sprintf("RSI oversold (%.1f)", rsi)
			r.lastBuyTime = time.Now()
		}
	case r.prevRSI <= r.overboughtThreshold && rsi > r.overboughtThreshold:
		// RSI crossed above overbought threshold — log the attempt then check gates.
		log.Printf("[%s] [STRATEGY] %s RSI signal: rsi=%.1f threshold=overbought(%.0f)",
			nowUTC(), symbol, rsi, r.overboughtThreshold)
		atr := average(r.trueRanges)
		atrPct := 0.0
		if price > 0 {
			atrPct = (atr / price) * 100
		}
		if r.atrPctMinimum > 0 && len(r.trueRanges) == r.atrPeriod && atrPct < r.atrPctMinimum {
			log.Printf("[%s] [STRATEGY] %s RSI gate: rsi=%.1f atr=%.4f (%.4f%%) min=%.4f%% — ATR too small",
				nowUTC(), symbol, rsi, atr, atrPct, r.atrPctMinimum)
			sig.Type = Hold
			sig.Reason = fmt.Sprintf("RSI overbought (%.1f) — ATR gate", rsi)
		} else if time.Since(r.lastSellTime) < signalCooldown {
			log.Printf("[%s] [STRATEGY] %s RSI cooldown active", nowUTC(), symbol)
			sig.Type = Hold
			sig.Reason = "cooldown"
		} else {
			sig.Type = Sell
			sig.Reason = fmt.Sprintf("RSI overbought (%.1f)", rsi)
			r.lastSellTime = time.Now()
		}
	default:
		sig.Type = Hold
	}

	r.prevRSI = rsi
	return sig
}

// computeRSI calculates RSI from a prices slice (must have length period+1).
// Uses simple average gains/losses over the window (not Wilder's EMA smoothing).
func computeRSI(prices []float64) float64 {
	var gains, losses float64
	for i := 1; i < len(prices); i++ {
		delta := prices[i] - prices[i-1]
		if delta > 0 {
			gains += delta
		} else {
			losses += math.Abs(delta)
		}
	}
	n := float64(len(prices) - 1)
	avgGain := gains / n
	avgLoss := losses / n
	if avgLoss == 0 {
		return 100.0
	}
	rs := avgGain / avgLoss
	return 100.0 - (100.0 / (1.0 + rs))
}
