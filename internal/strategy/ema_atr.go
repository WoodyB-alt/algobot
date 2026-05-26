package strategy

import (
	"math"
	"time"
)

// EMAATR implements an EMA crossover strategy gated by an ATR volatility filter.
// A golden/death cross only generates a signal when the EMA gap exceeds
// atrMultiplier * ATR, preventing trades when the market is too quiet to
// overcome the bid-ask spread.
type EMAATR struct {
	fastPeriod    int
	slowPeriod    int
	atrPeriod     int
	atrMultiplier float64

	// EMA state
	fastMult  float64
	slowMult  float64
	fastEMA   float64
	slowEMA   float64
	emaSeeded bool // true after first tick seeds the EMAs

	// ATR state (simplified: true-range = |price[i] - price[i-1]|)
	trueRanges []float64
	prevPrice  float64

	// Crossover tracking
	prevFastAbove bool
	crossSeeded   bool // true once we have a reference crossover direction
	seeded        bool // true once ATR window is full

	lastBuyTime  time.Time
	lastSellTime time.Time
}

// NewEMAATR creates an EMA+ATR strategy instance.
// fastPeriod must be less than slowPeriod.
// atrMultiplier is the minimum multiple of ATR the EMA gap must exceed for a signal.
func NewEMAATR(fastPeriod, slowPeriod, atrPeriod int, atrMultiplier float64) *EMAATR {
	if fastPeriod >= slowPeriod {
		panic("strategy: EMA_ATR fastPeriod must be less than slowPeriod")
	}
	if atrPeriod < 1 {
		panic("strategy: EMA_ATR atrPeriod must be >= 1")
	}
	return &EMAATR{
		fastPeriod:    fastPeriod,
		slowPeriod:    slowPeriod,
		atrPeriod:     atrPeriod,
		atrMultiplier: atrMultiplier,
		fastMult:      2.0 / float64(fastPeriod+1),
		slowMult:      2.0 / float64(slowPeriod+1),
		trueRanges:    make([]float64, 0, atrPeriod),
	}
}

// Name returns the strategy identifier.
func (e *EMAATR) Name() string { return "EMA_ATR" }

// Ready reports whether the ATR window is fully seeded.
func (e *EMAATR) Ready() bool { return e.seeded }

// OnPrice processes a new price tick and returns a trading signal.
func (e *EMAATR) OnPrice(symbol string, price float64) Signal {
	warmup := Signal{Type: Hold, Symbol: symbol, Price: price, Reason: "warming up", Timestamp: time.Now().UTC()}

	// Seed EMAs on the first tick.
	if !e.emaSeeded {
		e.fastEMA = price
		e.slowEMA = price
		e.prevPrice = price
		e.emaSeeded = true
		return warmup
	}

	// Update EMAs.
	e.fastEMA = price*e.fastMult + e.fastEMA*(1-e.fastMult)
	e.slowEMA = price*e.slowMult + e.slowEMA*(1-e.slowMult)

	// Update ATR rolling window.
	tr := math.Abs(price - e.prevPrice)
	e.trueRanges = append(e.trueRanges, tr)
	if len(e.trueRanges) > e.atrPeriod {
		e.trueRanges = e.trueRanges[len(e.trueRanges)-e.atrPeriod:]
	}
	e.prevPrice = price

	// Wait until ATR window is full.
	if len(e.trueRanges) < e.atrPeriod {
		return warmup
	}
	e.seeded = true

	atr := average(e.trueRanges)
	fastAbove := e.fastEMA > e.slowEMA
	gap := math.Abs(e.fastEMA - e.slowEMA)

	// Seed crossover direction on first ready tick.
	if !e.crossSeeded {
		e.prevFastAbove = fastAbove
		e.crossSeeded = true
		return Signal{
			Type:      Hold,
			Symbol:    symbol,
			Price:     price,
			FastMA:    e.fastEMA,
			SlowMA:    e.slowEMA,
			Reason:    "initialised",
			Timestamp: time.Now().UTC(),
		}
	}

	sig := Signal{
		Symbol:    symbol,
		Price:     price,
		FastMA:    e.fastEMA,
		SlowMA:    e.slowEMA,
		Timestamp: time.Now().UTC(),
	}

	switch {
	case !e.prevFastAbove && fastAbove:
		// Golden cross — fast EMA crossed above slow EMA.
		if gap <= e.atrMultiplier*atr {
			sig.Type = Hold
			sig.Reason = "ATR filter"
		} else if time.Since(e.lastBuyTime) < signalCooldown {
			sig.Type = Hold
			sig.Reason = "cooldown"
		} else {
			sig.Type = Buy
			sig.Reason = "golden cross"
			e.lastBuyTime = time.Now()
		}
	case e.prevFastAbove && !fastAbove:
		// Death cross — fast EMA crossed below slow EMA.
		if gap <= e.atrMultiplier*atr {
			sig.Type = Hold
			sig.Reason = "ATR filter"
		} else if time.Since(e.lastSellTime) < signalCooldown {
			sig.Type = Hold
			sig.Reason = "cooldown"
		} else {
			sig.Type = Sell
			sig.Reason = "death cross"
			e.lastSellTime = time.Now()
		}
	default:
		sig.Type = Hold
	}

	e.prevFastAbove = fastAbove
	return sig
}
