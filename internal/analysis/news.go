// Package analysis provides AI-powered news sentiment via the Anthropic Claude API.
// Sentiment is fetched asynchronously; GetSentiment() always returns the last cached
// value and never blocks the trading loop.
package analysis

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	alpacaNewsURL = "https://data.alpaca.markets/v1beta1/news"
	claudeAPIURL  = "https://api.anthropic.com/v1/messages"
	claudeModel   = "claude-sonnet-4-20250514"
	httpTimeout   = 30 * time.Second
	maxClaudeTokens = 4096
	tokensPerSymbol = 150
)

// Sentiment holds the result of an AI news analysis cycle for one symbol.
type Sentiment struct {
	Score     float64   // -1.0 (very bearish) to +1.0 (very bullish)
	Reasoning string    // One-sentence explanation
	Action    string    // "proceed" | "pause" | "exit"
	FetchedAt time.Time
}

// safePauseSentiment is inserted whenever a symbol's sentiment cannot be parsed.
var safePauseSentiment = Sentiment{
	Score:     0.0,
	Action:    "pause",
	Reasoning: "parse failure — defaulting to pause",
}

// defaultProceedSentiment is the initial value for symbols not yet analysed.
var defaultProceedSentiment = Sentiment{
	Score:     0.0,
	Action:    "proceed",
	Reasoning: "no sentiment data yet — defaulting to proceed",
}

// NewsAnalyser fetches news headlines for all configured symbols and analyses
// them with a single Claude API call per interval.
type NewsAnalyser struct {
	alpacaKey    string
	alpacaSecret string
	anthropicKey string
	symbols      []string
	interval     time.Duration

	mu     sync.RWMutex
	cached map[string]Sentiment

	client *http.Client
}

// NewNewsAnalyser creates a NewsAnalyser for the given symbol list.
func NewNewsAnalyser(alpacaKey, alpacaSecret, anthropicKey string, symbols []string, interval time.Duration) *NewsAnalyser {
	cached := make(map[string]Sentiment, len(symbols))
	now := time.Now().UTC()
	for _, sym := range symbols {
		s := defaultProceedSentiment
		s.FetchedAt = now
		cached[sym] = s
	}
	return &NewsAnalyser{
		alpacaKey:    alpacaKey,
		alpacaSecret: alpacaSecret,
		anthropicKey: anthropicKey,
		symbols:      symbols,
		interval:     interval,
		cached:       cached,
		client:       &http.Client{Timeout: httpTimeout},
	}
}

// GetSentiment returns the most recently cached sentiment for symbol (non-blocking).
// If the symbol has no cached entry, it returns a safe default of "proceed".
func (na *NewsAnalyser) GetSentiment(symbol string) Sentiment {
	na.mu.RLock()
	defer na.mu.RUnlock()
	if s, ok := na.cached[symbol]; ok {
		return s
	}
	return defaultProceedSentiment
}

// Run starts the sentiment polling loop. It fetches once immediately, then
// repeats on the configured interval. It exits when ctx is cancelled.
func (na *NewsAnalyser) Run(ctx context.Context) {
	// Fetch immediately so the bot has sentiment scores from the first trade.
	na.fetchAndAnalyse()

	ticker := time.NewTicker(na.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			na.fetchAndAnalyse()
		case <-ctx.Done():
			return
		}
	}
}

// fetchAndAnalyse fetches headlines for all symbols from Alpaca News, then sends
// them to Claude for per-symbol sentiment analysis. On any error it logs a warning.
// An HTTP failure on the news fetch keeps the previous cached sentiment.
// A Claude API failure defaults all symbols to "pause".
func (na *NewsAnalyser) fetchAndAnalyse() {
	headlines, err := na.fetchHeadlines()
	if err != nil {
		log.Printf("[%s] [AI]       warn: could not fetch headlines: %v — keeping previous sentiment",
			nowUTC(), err)
		return
	}
	if len(headlines) == 0 {
		log.Printf("[%s] [AI]       warn: no headlines returned for [%s]",
			nowUTC(), strings.Join(na.symbols, ", "))
		return
	}

	results, err := na.callClaude(headlines)
	if err != nil {
		log.Printf("[%s] [AI]       warn: Claude analysis failed: %v — defaulting all symbols to pause",
			nowUTC(), err)
		// Build an all-pause map for every symbol.
		all := make(map[string]Sentiment, len(na.symbols))
		for _, sym := range na.symbols {
			all[sym] = safePauseSentiment
		}
		na.storeSentiment(all)
		return
	}

	na.storeSentiment(results)

	// Log one line per symbol after each fetch cycle.
	for _, sym := range na.symbols {
		s := results[sym]
		log.Printf("[%s] [AI]       %s score=%+.2f action=%-7s %q",
			nowUTC(), sym, s.Score, s.Action, s.Reasoning)
	}
}

// fetchHeadlines calls the Alpaca News API for all symbols in one request.
func (na *NewsAnalyser) fetchHeadlines() ([]string, error) {
	req, err := http.NewRequest(http.MethodGet, alpacaNewsURL, nil)
	if err != nil {
		return nil, err
	}
	q := req.URL.Query()
	q.Set("symbols", strings.Join(na.symbols, ","))
	q.Set("limit", "10")
	req.URL.RawQuery = q.Encode()
	req.Header.Set("APCA-API-KEY-ID", na.alpacaKey)
	req.Header.Set("APCA-API-SECRET-KEY", na.alpacaSecret)

	resp, err := na.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP GET news: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("news API status %d: %s", resp.StatusCode, body)
	}

	var result struct {
		News []struct {
			Headline string `json:"headline"`
		} `json:"news"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode news response: %w", err)
	}

	headlines := make([]string, 0, len(result.News))
	for _, n := range result.News {
		if n.Headline != "" {
			headlines = append(headlines, n.Headline)
		}
	}
	return headlines, nil
}

// claudeRequest / claudeResponse mirror the Claude Messages API schema.
type claudeRequest struct {
	Model     string          `json:"model"`
	MaxTokens int             `json:"max_tokens"`
	System    string          `json:"system"`
	Messages  []claudeMessage `json:"messages"`
}

type claudeMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type claudeResponse struct {
	Content []struct {
		Text string `json:"text"`
	} `json:"content"`
}

// callClaude sends headlines to Claude and returns a per-symbol Sentiment map.
// Missing or unparseable symbols are filled with safePauseSentiment by the parser.
// An error is returned only for HTTP/network failures.
func (na *NewsAnalyser) callClaude(headlines []string) (map[string]Sentiment, error) {
	headlinesJSON, _ := json.Marshal(headlines)

	// Build a concrete example using the first two symbols (or just one if only one).
	exampleSyms := na.symbols
	if len(exampleSyms) > 2 {
		exampleSyms = exampleSyms[:2]
	}
	exampleParts := make([]string, len(exampleSyms))
	for i, sym := range exampleSyms {
		exampleParts[i] = fmt.Sprintf(`"%s": {"score": 0.15, "reasoning": "One sentence.", "action": "proceed"}`, sym)
	}
	exampleJSON := "{" + strings.Join(exampleParts, ", ") + "}"

	system := fmt.Sprintf(`You are a financial analyst. When given news headlines, you respond ONLY with valid JSON and no other text.

Respond ONLY with a valid JSON object keyed by stock symbol. Example for symbols %s:
%s

Rules:
- Every requested symbol must appear as a key in your response
- score: float from -1.0 (very bearish) to +1.0 (very bullish)
- action: exactly one of "proceed", "pause", or "exit"
- "exit" only for severe events: earnings miss >5%%, fraud, bankruptcy, war/sanctions
- "pause" for moderate negative news or high uncertainty
- "proceed" for neutral or positive news`,
		strings.Join(na.symbols, " and "),
		exampleJSON,
	)

	userMsg := fmt.Sprintf(
		"Assess the market impact of these headlines on the following symbols: %s.\nHeadlines: %s",
		strings.Join(na.symbols, ", "),
		headlinesJSON,
	)

	// Scale max_tokens with symbol count; cap at model maximum.
	maxTokens := tokensPerSymbol * len(na.symbols)
	if maxTokens > maxClaudeTokens {
		maxTokens = maxClaudeTokens
	}
	if maxTokens < 300 {
		maxTokens = 300
	}

	body, _ := json.Marshal(claudeRequest{
		Model:     claudeModel,
		MaxTokens: maxTokens,
		System:    system,
		Messages:  []claudeMessage{{Role: "user", Content: userMsg}},
	})

	req, err := http.NewRequest(http.MethodPost, claudeAPIURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("x-api-key", na.anthropicKey)
	req.Header.Set("anthropic-version", "2023-06-01")
	req.Header.Set("content-type", "application/json")

	resp, err := na.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("Claude HTTP: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("Claude API status %d: %s", resp.StatusCode, b)
	}

	var cr claudeResponse
	if err := json.NewDecoder(resp.Body).Decode(&cr); err != nil {
		return nil, fmt.Errorf("decode Claude response: %w", err)
	}
	if len(cr.Content) == 0 {
		return nil, fmt.Errorf("Claude returned empty content")
	}

	return parseMultiSentimentJSON(cr.Content[0].Text, na.symbols)
}

// parseMultiSentimentJSON parses Claude's multi-symbol JSON response.
// It iterates over the requested symbols slice. Any symbol missing from the parsed
// map, or with an invalid action, gets safePauseSentiment and a warning is logged.
// A complete parse failure (not a JSON object at all) returns an error.
func parseMultiSentimentJSON(text string, symbols []string) (map[string]Sentiment, error) {
	// Strip markdown code fences if present.
	text = strings.TrimSpace(text)
	if idx := strings.Index(text, "{"); idx > 0 {
		text = text[idx:]
	}
	if idx := strings.LastIndex(text, "}"); idx >= 0 && idx < len(text)-1 {
		text = text[:idx+1]
	}

	// Parse outer object into raw per-symbol JSON blobs.
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal([]byte(text), &rawMap); err != nil {
		return nil, fmt.Errorf("JSON parse (outer object): %w (raw: %q)", err, text)
	}

	result := make(map[string]Sentiment, len(symbols))
	now := time.Now().UTC()

	for _, sym := range symbols {
		rawSym, ok := rawMap[sym]
		if !ok {
			log.Printf("[%s] [AI]       warn: symbol %s missing from Claude response — defaulting to pause",
				nowUTC(), sym)
			s := safePauseSentiment
			s.FetchedAt = now
			result[sym] = s
			continue
		}

		var raw struct {
			Score     *float64 `json:"score"`
			Reasoning *string  `json:"reasoning"`
			Action    *string  `json:"action"`
		}
		if err := json.Unmarshal(rawSym, &raw); err != nil {
			log.Printf("[%s] [AI]       warn: could not parse sentiment for %s: %v — defaulting to pause",
				nowUTC(), sym, err)
			s := safePauseSentiment
			s.FetchedAt = now
			result[sym] = s
			continue
		}

		if raw.Score == nil || raw.Reasoning == nil || raw.Action == nil {
			log.Printf("[%s] [AI]       warn: missing fields in sentiment for %s — defaulting to pause",
				nowUTC(), sym)
			s := safePauseSentiment
			s.FetchedAt = now
			result[sym] = s
			continue
		}

		action := strings.ToLower(*raw.Action)
		if action != "proceed" && action != "pause" && action != "exit" {
			log.Printf("[%s] [AI]       warn: unknown action %q for %s — defaulting to pause",
				nowUTC(), *raw.Action, sym)
			s := safePauseSentiment
			s.FetchedAt = now
			result[sym] = s
			continue
		}

		score := *raw.Score
		if score < -1.0 {
			score = -1.0
		}
		if score > 1.0 {
			score = 1.0
		}

		result[sym] = Sentiment{
			Score:     score,
			Reasoning: *raw.Reasoning,
			Action:    action,
			FetchedAt: now,
		}
	}

	return result, nil
}

// storeSentiment atomically replaces the cached sentiment map.
func (na *NewsAnalyser) storeSentiment(results map[string]Sentiment) {
	na.mu.Lock()
	defer na.mu.Unlock()
	na.cached = results
}

func nowUTC() string {
	return time.Now().UTC().Format(time.RFC3339)
}
