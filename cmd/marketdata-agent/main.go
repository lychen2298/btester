package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"btester/internal/agent"
	"btester/internal/perf"
)

func main() {
	scenario := flag.String("scenario", "scenarios/local.yaml", "scenario YAML path")
	summary := flag.String("summary", "summary-md.json", "summary JSON path or - for stdout")
	engine := flag.String("engine", "performance", "performance or correctness")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	if *engine == "correctness" {
		err = agent.RunMarketDataAgent(*scenario, *summary)
	} else {
		_, err = perf.RunMarketData(ctx, ".", *scenario, *summary)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "marketdata-agent:", err)
		os.Exit(1)
	}
}
