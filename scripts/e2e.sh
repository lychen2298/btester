#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

SCENARIO="${SCENARIO:-scenarios/local.yaml}"
MODE="${MODE:-}"
RUNNER_DIR="_tmp/e2e-runner"

# Generate a temporary in-module runner so simulator and both agents share one process.
rm -rf "$RUNNER_DIR"
mkdir -p "$RUNNER_DIR"
trap 'rm -rf "$RUNNER_DIR"' EXIT

cat > "$RUNNER_DIR/main.go" <<'GOEOF'
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"btester/internal/agent"
	"btester/internal/config"
	"btester/internal/sim"
)

func main() {
	scenarioPath := envDefault("SCENARIO", "scenarios/local.yaml")
	overrideMode := os.Getenv("MODE")

	sc, err := config.LoadScenario(scenarioPath)
	must("load scenario", err)

	mode := overrideMode
	if mode == "" {
		mode = sc.Test.Mode
	}
	if mode == "" {
		mode = "stateful-match"
	}

	exchange, err := sim.New(sim.Config{
		OrderListen: sc.Network.OrderEntry,
		MDListen:    sc.Network.MarketData,
		AdminListen: sc.Network.Admin,
		Mode:        mode,
		Seed:        sc.Test.RandomSeed,
	})
	must("create simulator", err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- exchange.Run(ctx)
	}()

	must("wait simulator health", waitHealth(sc.Network.Admin, 5*time.Second))

	// Market-data subscription runs before orders so generated book updates can be observed.
	mdErr := make(chan error, 1)
	go func() {
		mdErr <- agent.RunMarketDataAgent(scenarioPath, "summary-md.json")
	}()

	time.Sleep(500 * time.Millisecond)
	must("run order agent", agent.RunOrderAgent(scenarioPath, "summary-order.json"))
	must("run marketdata agent", <-mdErr)

	// Print the same artifacts a shell-based e2e would inspect after the run.
	state, err := getJSON(sc.Network.Admin + "/state")
	must("read simulator state", err)
	printJSON("state", state)
	printFile("summary-order.json")
	printFile("summary-md.json")

	cancel()
	select {
	case err := <-errCh:
		must("stop simulator", err)
	case <-time.After(2 * time.Second):
		must("stop simulator", fmt.Errorf("timeout"))
	}
}

func waitHealth(addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get("http://" + addr + "/health")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && string(body) == "ok\n" {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("health check timed out")
}

func getJSON(url string) (map[string]any, error) {
	resp, err := http.Get("http://" + url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func printJSON(name string, value any) {
	raw, err := json.MarshalIndent(map[string]any{name: value}, "", "  ")
	must("marshal "+name, err)
	fmt.Println(string(raw))
}

func printFile(path string) {
	raw, err := os.ReadFile(path)
	must("read "+path, err)
	fmt.Println(path)
	fmt.Print(string(raw))
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		fmt.Println()
	}
}

func envDefault(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func must(action string, err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "e2e failed: %s: %v\n", action, err)
		os.Exit(1)
	}
}
GOEOF

SCENARIO="$SCENARIO" MODE="$MODE" go run "./$RUNNER_DIR"
