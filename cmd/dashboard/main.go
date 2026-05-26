// Package main is the entry point for the ATLAS Algobot dashboard.
// It serves a read-only HTTP dashboard on :8080 backed by the same
// data/algobot.db file that the trading bot writes to.
//
// Usage (in a separate terminal while the bot is running):
//
//	go run ./cmd/dashboard
//
// Then open http://localhost:8080 in your browser.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"

	_ "embed"

	"algobot/internal/db"
)

//go:embed dashboard.html
var dashboardHTML []byte

func main() {
	addr := flag.String("addr", ":8080", "address to listen on")
	dbPath := flag.String("db", "data/algobot.db", "path to the algobot SQLite database")
	flag.Parse()

	if _, err := os.Stat(*dbPath); os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr,
			"database not found at %s — start the bot first to create it\n", *dbPath)
		os.Exit(1)
	}

	// Open in read-write mode so WAL readers work and the one-time P&L correction
	// migration can run. All HTTP handlers are otherwise read-only.
	database, err := db.NewDB(*dbPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "could not open database: %v\n", err)
		os.Exit(1)
	}
	defer database.Close()

	// Correct any pnl_usd / pnl_pct values written by earlier bot versions
	// that used (exit_price - entry_price) × qty instead of exit_notional - entry_notional.
	if err := database.CorrectPnL(); err != nil {
		log.Printf("warn: pnl correction migration failed: %v", err)
	} else {
		log.Printf("pnl correction migration applied")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(dashboardHTML)
	})
	mux.HandleFunc("GET /api/stats", func(w http.ResponseWriter, r *http.Request) {
		stats, err := database.GetStats()
		writeJSON(w, stats, err)
	})
	mux.HandleFunc("GET /api/trades", func(w http.ResponseWriter, r *http.Request) {
		trades, err := database.GetRecentTrades(100)
		writeJSON(w, trades, err)
	})
	mux.HandleFunc("GET /api/positions", func(w http.ResponseWriter, r *http.Request) {
		positions, err := database.GetClosedPositions(100)
		writeJSON(w, positions, err)
	})
	mux.HandleFunc("GET /api/pnl", func(w http.ResponseWriter, r *http.Request) {
		points, err := database.GetPnLSeries()
		writeJSON(w, points, err)
	})
	mux.HandleFunc("GET /api/strategy", func(w http.ResponseWriter, r *http.Request) {
		breakdown, err := database.GetStrategyBreakdown()
		writeJSON(w, breakdown, err)
	})
	mux.HandleFunc("GET /api/symbols", func(w http.ResponseWriter, r *http.Request) {
		syms, err := database.GetSymbolStats()
		writeJSON(w, syms, err)
	})
	mux.HandleFunc("GET /api/export", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/csv")
		w.Header().Set("Content-Disposition", `attachment; filename="trades.csv"`)
		if err := database.ExportCSV(w); err != nil {
			log.Printf("export error: %v", err)
		}
	})

	log.Printf("dashboard listening on http://localhost%s — reading from %s", *addr, *dbPath)
	if err := http.ListenAndServe(*addr, mux); err != nil {
		log.Fatal(err)
	}
}

func writeJSON(w http.ResponseWriter, v any, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if v == nil {
		_, _ = w.Write([]byte("[]"))
		return
	}
	_ = json.NewEncoder(w).Encode(v)
}
