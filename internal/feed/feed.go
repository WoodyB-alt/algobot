// Package feed streams real-time quotes from the Alpaca Markets WebSocket API.
// It uses raw gorilla/websocket for the WebSocket connection (more stable than
// the Alpaca SDK WebSocket layer for long-running streams).
package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Stream URLs for Alpaca's two supported data feeds.
const (
	// EquityStreamURL is the IEX feed for US equities (market hours only).
	EquityStreamURL = "wss://stream.data.alpaca.markets/v2/iex"
	// CryptoStreamURL is the feed for cryptocurrency pairs (24/7).
	CryptoStreamURL = "wss://stream.data.alpaca.markets/v1beta3/crypto/us"
)

const (
	chanBufferSize       = 4096 // brief buffer before fan-out; per-symbol channels do the real buffering
	backoffBase          = 1 * time.Second
	backoffMax           = 30 * time.Second
	maxPriceDeviationPct = 0.05 // 5% — ticks beyond this are treated as outliers
	reconnectWarmupTicks = 5    // suppress signals for first N ticks after reconnect
)

// PriceUpdate is emitted for every quote received from the stream.
type PriceUpdate struct {
	Symbol          string
	Bid             float64
	Ask             float64
	IsReconnectTick bool // true for the first reconnectWarmupTicks ticks after a reconnect
}

// Feed manages a WebSocket connection to an Alpaca data stream.
type Feed struct {
	url             string
	apiKey          string
	apiSecret       string
	symbols         []string
	updates         chan PriceUpdate
	lastMid         map[string]float64 // most recent accepted mid price per symbol
	warmupRemaining map[string]int     // ticks remaining in post-reconnect warmup per symbol
	outlierLogged   map[string]bool    // whether an outlier skip has already been logged this session
	midMu           sync.Mutex         // guards lastMid, warmupRemaining, and outlierLogged
}

// NewFeed creates a Feed that connects to url and subscribes to quotes for all
// given symbols. Use EquityStreamURL or CryptoStreamURL for the url parameter.
func NewFeed(apiKey, apiSecret, url string, symbols []string) *Feed {
	return &Feed{
		url:             url,
		apiKey:          apiKey,
		apiSecret:       apiSecret,
		symbols:         symbols,
		updates:         make(chan PriceUpdate, chanBufferSize),
		lastMid:         make(map[string]float64),
		warmupRemaining: make(map[string]int),
		outlierLogged:   make(map[string]bool),
	}
}

// Updates returns a read-only channel of incoming price updates.
func (f *Feed) Updates() <-chan PriceUpdate {
	return f.updates
}

// Run connects to the Alpaca WebSocket, authenticates, subscribes to quotes,
// and emits PriceUpdate values. It reconnects with exponential backoff on
// disconnection and returns only when ctx is cancelled.
func (f *Feed) Run(ctx context.Context) error {
	attempt := 0
	for {
		err := f.connect(ctx, attempt > 0)
		if ctx.Err() != nil {
			// Context cancelled — clean exit.
			return nil
		}
		if err != nil {
			wait := backoffDuration(attempt)
			log.Printf("[%s] [FEED] disconnected (%v) — reconnecting in %s",
				nowUTC(), err, wait)
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return nil
			}
			attempt++
		} else {
			attempt = 0
		}
	}
}

// connect performs a single WebSocket session: dial → auth → subscribe → read loop.
// isReconnect is true for every call after the first; it arms the warmup counters
// so that the first reconnectWarmupTicks ticks per symbol suppress order signals.
func (f *Feed) connect(ctx context.Context, isReconnect bool) error {
	if isReconnect {
		f.resetLastMid()
		f.resetWarmup()
	}
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, f.url, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	// The server sends a welcome message upon connection; read and discard it.
	if _, _, err := conn.ReadMessage(); err != nil {
		return fmt.Errorf("welcome read: %w", err)
	}

	// Authenticate.
	authMsg, _ := json.Marshal(map[string]string{
		"action": "auth",
		"key":    f.apiKey,
		"secret": f.apiSecret,
	})
	if err := conn.WriteMessage(websocket.TextMessage, authMsg); err != nil {
		return fmt.Errorf("auth write: %w", err)
	}
	if err := f.expectSuccess(conn, "authenticated"); err != nil {
		// Auth failure is fatal — do not retry with wrong credentials.
		log.Fatalf("[%s] [FEED] authentication failed: %v — check ALPACA_API_KEY / ALPACA_API_SECRET",
			nowUTC(), err)
	}

	// Subscribe to quotes for all configured symbols in a single message.
	subMsg, _ := json.Marshal(map[string]interface{}{
		"action": "subscribe",
		"quotes": f.symbols,
	})
	if err := conn.WriteMessage(websocket.TextMessage, subMsg); err != nil {
		return fmt.Errorf("subscribe write: %w", err)
	}
	if err := f.expectSuccess(conn, "subscribed"); err != nil {
		return fmt.Errorf("subscribe ack: %w", err)
	}

	log.Printf("[%s] [FEED] connected and subscribed to quotes: [%s]",
		nowUTC(), strings.Join(f.symbols, ", "))

	// Close the connection cleanly when context is cancelled.
	go func() {
		<-ctx.Done()
		conn.WriteMessage(websocket.CloseMessage, //nolint:errcheck
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, "shutdown"))
	}()

	// Read loop.
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil // Clean shutdown.
			}
			return fmt.Errorf("read: %w", err)
		}
		f.handleMessages(raw)
	}
}

// resetLastMid clears the stored mid prices and outlier-logged flags so that
// the first tick after a reconnect is always accepted unconditionally.
func (f *Feed) resetLastMid() {
	f.midMu.Lock()
	f.lastMid = make(map[string]float64)
	f.outlierLogged = make(map[string]bool)
	f.midMu.Unlock()
}

// resetWarmup arms the post-reconnect warmup counters for all symbols.
func (f *Feed) resetWarmup() {
	f.midMu.Lock()
	for sym := range f.warmupRemaining {
		f.warmupRemaining[sym] = reconnectWarmupTicks
	}
	f.midMu.Unlock()
}

// alpacaMessage is the envelope for all Alpaca stream messages.
// T2 uses json.RawMessage because the equity feed sends "t" as int64 (nanoseconds)
// while the crypto feed sends it as an RFC3339 string. RawMessage accepts both.
type alpacaMessage struct {
	T   string          `json:"T"`   // message type: "q" = quote, "success", "subscription"
	S   string          `json:"S"`   // symbol
	Bp  float64         `json:"bp"`  // bid price
	Ap  float64         `json:"ap"`  // ask price
	T2  json.RawMessage `json:"t"`   // timestamp (int64 for equities, RFC3339 string for crypto)
	Msg string          `json:"msg"` // text for success/error messages
}

// handleMessages parses a raw WebSocket frame (which may be a JSON array).
func (f *Feed) handleMessages(raw []byte) {
	var messages []alpacaMessage
	if err := json.Unmarshal(raw, &messages); err != nil {
		log.Printf("[%s] [FEED] warn: could not parse message: %v", nowUTC(), err)
		return
	}
	for _, m := range messages {
		if m.T != "q" {
			continue
		}

		// Outlier filter: skip ticks whose mid deviates >5% from the last accepted mid.
		mid := (m.Bp + m.Ap) / 2.0
		f.midMu.Lock()
		prev, exists := f.lastMid[m.S]
		f.midMu.Unlock()
		if exists && prev > 0 {
			if deviation := math.Abs(mid-prev) / prev; deviation > maxPriceDeviationPct {
				f.midMu.Lock()
				alreadyLogged := f.outlierLogged[m.S]
				if !alreadyLogged {
					f.outlierLogged[m.S] = true
				}
				f.midMu.Unlock()
				if !alreadyLogged {
					log.Printf("[%s] [FEED]     %s outlier tick skipped mid=%.4f prev=%.4f dev=%.2f%%",
						nowUTC(), m.S, mid, prev, deviation*100)
				}
				continue
			}
		}
		f.midMu.Lock()
		f.lastMid[m.S] = mid
		remaining := f.warmupRemaining[m.S]
		if remaining > 0 {
			f.warmupRemaining[m.S]--
		}
		f.midMu.Unlock()

		update := PriceUpdate{
			Symbol:          m.S,
			Bid:             m.Bp,
			Ask:             m.Ap,
			IsReconnectTick: remaining > 0,
		}
		log.Printf("[%s] [FEED]     %s bid=%.2f ask=%.2f",
			nowUTC(), update.Symbol, update.Bid, update.Ask)
		// Non-blocking send: drop if buffer is full to avoid blocking the read loop.
		select {
		case f.updates <- update:
		default:
			log.Printf("[%s] [FEED] warn: updates channel full, dropping tick for %s",
				nowUTC(), update.Symbol)
		}
	}
}

// expectSuccess reads one message and checks that it signals the expected state.
func (f *Feed) expectSuccess(conn *websocket.Conn, expectedMsg string) error {
	_, raw, err := conn.ReadMessage()
	if err != nil {
		return err
	}
	var msgs []alpacaMessage
	if err := json.Unmarshal(raw, &msgs); err != nil {
		return fmt.Errorf("parse: %w", err)
	}
	for _, m := range msgs {
		if m.T == "error" {
			return fmt.Errorf("server error: %s", m.Msg)
		}
		if m.T == "success" && m.Msg == expectedMsg {
			return nil
		}
		if m.T == "subscription" {
			return nil // Subscribe ack comes as a "subscription" message type.
		}
	}
	return fmt.Errorf("unexpected response while waiting for %q: %s", expectedMsg, raw)
}

// backoffDuration returns the wait duration for reconnect attempt n.
func backoffDuration(attempt int) time.Duration {
	d := backoffBase * time.Duration(math.Pow(2, float64(attempt)))
	if d > backoffMax {
		d = backoffMax
	}
	return d
}

func nowUTC() string {
	return time.Now().UTC().Format(time.RFC3339)
}
