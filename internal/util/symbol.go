// Package util provides shared helpers used across multiple internal packages.
package util

import (
	"fmt"
	"strings"
)

// IsCrypto reports whether symbol is a cryptocurrency pair.
// Alpaca crypto symbols always contain a slash (e.g. "BTC/USD", "ETH/USD").
// No US equity ticker contains a slash, so this heuristic is reliable.
func IsCrypto(symbol string) bool {
	return strings.Contains(symbol, "/")
}

// FmtQty formats a trade quantity for log output.
// Crypto quantities are printed with up to 6 significant decimal places
// (Alpaca supports fractional crypto to 9 decimal places).
// Equity quantities are whole shares with no decimal point.
func FmtQty(symbol string, qty float64) string {
	if IsCrypto(symbol) {
		return fmt.Sprintf("%.6g", qty)
	}
	return fmt.Sprintf("%.0f", qty)
}
