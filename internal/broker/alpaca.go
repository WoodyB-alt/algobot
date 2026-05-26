// Package broker handles order placement via the Alpaca paper trading REST API.
package broker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	alpaca "github.com/alpacahq/alpaca-trade-api-go/v3/alpaca"
	"github.com/shopspring/decimal"

	"algobot/internal/util"
)

// Order describes a trade to be placed.
// Qty is float64 to support fractional quantities for cryptocurrency assets.
// Bid and Ask are the current quotes at signal time, used as a fallback mid-price
// if the fill price cannot be confirmed by polling within the timeout.
type Order struct {
	Symbol string
	Side   string // "buy" or "sell"
	Qty    float64
	Bid    float64
	Ask    float64
}

// OrderResult holds the confirmed details of a placed order.
type OrderResult struct {
	ID          string
	Status      string
	FilledQty   float64
	FilledPrice float64
}

// Position holds the current holdings for a symbol.
type Position struct {
	Symbol        string
	Qty           float64
	MarketValue   float64
	UnrealizedPnL float64
}

// AlpacaBroker places orders against the Alpaca paper trading API.
type AlpacaBroker struct {
	paper     bool
	apiKey    string
	apiSecret string
	client    *alpaca.Client
}

// NewAlpacaBroker creates an AlpacaBroker.
// It panics if paper is false — live trading is not permitted in this build.
func NewAlpacaBroker(apiKey, apiSecret string, paper bool) *AlpacaBroker {
	if !paper {
		panic("broker: live trading is not permitted. ALPACA_PAPER must be true.")
	}
	cfg := alpaca.ClientOpts{
		APIKey:    apiKey,
		APISecret: apiSecret,
		BaseURL:   "https://paper-api.alpaca.markets",
	}
	return &AlpacaBroker{
		paper:     true,
		apiKey:    apiKey,
		apiSecret: apiSecret,
		client:    alpaca.NewClient(cfg),
	}
}

// marketOrderBody is the JSON body for a market order.
// Using a local struct with omitempty on position_intent ensures the field is
// omitted entirely for equity orders. The Alpaca SDK's PlaceOrderRequest lacks
// omitempty on that field, so an empty string serialises as "position_intent":""
// which Alpaca rejects with HTTP 422 for non-crypto symbols.
type marketOrderBody struct {
	Symbol         string `json:"symbol"`
	Qty            string `json:"qty"`
	Side           string `json:"side"`
	Type           string `json:"type"`
	TimeInForce    string `json:"time_in_force"`
	PositionIntent string `json:"position_intent,omitempty"`
}

// PlaceOrder submits a market order to the paper trading API.
// Equity orders use Day time-in-force; crypto orders use GTC (markets never close).
// position_intent is included only for crypto — Alpaca returns HTTP 422 if it is
// present (even as an empty string) on equity orders.
func (b *AlpacaBroker) PlaceOrder(order Order) (*OrderResult, error) {
	if !b.paper {
		return nil, fmt.Errorf("live trading not permitted")
	}

	qty := decimal.NewFromFloat(order.Qty)

	body := marketOrderBody{
		Symbol:      order.Symbol,
		Qty:         qty.String(),
		Side:        order.Side,
		Type:        "market",
		TimeInForce: "day",
	}

	if util.IsCrypto(order.Symbol) {
		body.TimeInForce = "gtc"
		if order.Side == "buy" {
			body.PositionIntent = "buy_to_open"
		} else {
			body.PositionIntent = "sell_to_close"
		}
	}

	bodyBytes, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal: %w", err)
	}

	req, err := http.NewRequest(http.MethodPost,
		"https://paper-api.alpaca.markets/v2/orders",
		bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("APCA-API-KEY-ID", b.apiKey)
	req.Header.Set("APCA-API-SECRET-KEY", b.apiSecret)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http post: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, respBody)
	}

	var placed alpaca.Order
	if err := json.Unmarshal(respBody, &placed); err != nil {
		return nil, fmt.Errorf("decode order: %w", err)
	}

	result := &OrderResult{
		ID:     placed.ID,
		Status: string(placed.Status),
	}
	// Extract fill values from the initial response (usually nil for market orders
	// that are accepted but not yet filled — status "new" or "pending_new").
	if placed.FilledAvgPrice != nil {
		result.FilledPrice, _ = placed.FilledAvgPrice.Float64()
		result.FilledQty, _ = placed.FilledQty.Float64()
	}

	// Poll for fill confirmation — market orders typically fill within 500ms.
	// Equity market orders almost always fill in the first poll; crypto may take longer.
	if result.FilledPrice == 0 {
		const maxWait = 3 * time.Second
		const pollInterval = 250 * time.Millisecond
		deadline := time.Now().Add(maxWait)
		for time.Now().Before(deadline) {
			time.Sleep(pollInterval)
			filled, err := b.client.GetOrder(result.ID)
			if err != nil {
				break // use what we have
			}
			if filled.FilledAvgPrice != nil {
				result.FilledPrice, _ = filled.FilledAvgPrice.Float64()
				result.FilledQty, _ = filled.FilledQty.Float64()
				result.Status = string(filled.Status)
				log.Printf("[%s] [ORDER]    %s fill confirmed: price=%.4f qty=%s",
					nowUTC(), order.Symbol, result.FilledPrice,
					util.FmtQty(order.Symbol, result.FilledQty))
				break
			}
		}
	}

	// If polling timed out without a fill price, fall back to signal mid-price.
	if result.FilledPrice == 0 {
		result.FilledPrice = (order.Bid + order.Ask) / 2
		log.Printf("[%s] [ORDER]    %s fill price not confirmed after 3s — using mid price $%.4f",
			nowUTC(), order.Symbol, result.FilledPrice)
	}
	if result.FilledQty == 0 {
		result.FilledQty = order.Qty
	}

	log.Printf("[%s] [ORDER]    %s %s %s orderId=%s status=%s",
		nowUTC(), order.Symbol, upperSide(order.Side),
		util.FmtQty(order.Symbol, order.Qty), result.ID, result.Status)
	return result, nil
}

// GetPosition retrieves the current position for symbol.
// Returns a zero-value Position if no position is held.
// Alpaca stores crypto positions without slashes (e.g. "BTCUSD"), so "BTC/USD"
// is normalised to "BTCUSD" before the lookup. Equity symbols are unchanged.
func (b *AlpacaBroker) GetPosition(symbol string) (*Position, error) {
	lookup := symbol
	if util.IsCrypto(symbol) {
		lookup = strings.ReplaceAll(symbol, "/", "")
	}
	pos, err := b.client.GetPosition(lookup)
	if err != nil {
		// Alpaca returns 404 when no position exists — treat as zero position.
		return &Position{Symbol: symbol}, nil
	}

	qty, _ := pos.Qty.Float64()
	mv, _ := pos.MarketValue.Float64()
	upnl, _ := pos.UnrealizedPL.Float64()

	return &Position{
		Symbol:        symbol,
		Qty:           qty,
		MarketValue:   mv,
		UnrealizedPnL: upnl,
	}, nil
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
