package strategy

// BacktestResult summarises the simulated performance of a strategy
// over a historical price series.
type BacktestResult struct {
	Symbol      string
	Strategy    string
	Trades      int
	WinRate     float64
	TotalPnL    float64
	MaxDrawdown float64
}

// Backtest replays prices through s.OnPrice, simulates buys and sells at the
// signal price, and returns a performance summary.
//
// Assumptions:
//   - A BUY opens a position of positionUSD notional value at the signal price.
//   - A SELL closes the open position at the signal price.
//   - Only one position may be held at a time (BUY while holding is ignored).
//   - P&L per trade = (exitPrice - entryPrice) / entryPrice * positionUSD.
func Backtest(s Strategy, symbol string, prices []float64, positionUSD float64) BacktestResult {
	var (
		trades      int
		wins        int
		totalPnL    float64
		peakPnL     float64
		maxDrawdown float64
		inPosition  bool
		entryPrice  float64
	)

	for _, price := range prices {
		sig := s.OnPrice(symbol, price)

		switch sig.Type {
		case Buy:
			if !inPosition {
				inPosition = true
				entryPrice = price
			}
		case Sell:
			if inPosition {
				pnl := (price - entryPrice) / entryPrice * positionUSD
				totalPnL += pnl
				trades++
				if pnl > 0 {
					wins++
				}
				inPosition = false

				if totalPnL > peakPnL {
					peakPnL = totalPnL
				}
				if drawdown := peakPnL - totalPnL; drawdown > maxDrawdown {
					maxDrawdown = drawdown
				}
			}
		}
	}

	winRate := 0.0
	if trades > 0 {
		winRate = float64(wins) / float64(trades)
	}

	return BacktestResult{
		Symbol:      symbol,
		Strategy:    s.Name(),
		Trades:      trades,
		WinRate:     winRate,
		TotalPnL:    totalPnL,
		MaxDrawdown: maxDrawdown,
	}
}
