package main

import (
	"fmt"
	"os"
)

func main() {
	path := "data/algobot.db"

	if _, err := os.Stat(path); os.IsNotExist(err) {
		fmt.Println("No database found at", path)
		os.Exit(0)
	}

	if err := os.Remove(path); err != nil {
		fmt.Fprintf(os.Stderr, "ERROR: could not delete database: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("✓ Database cleared —", path, "deleted")
	fmt.Println("  A fresh database will be created on next bot startup.")
}
