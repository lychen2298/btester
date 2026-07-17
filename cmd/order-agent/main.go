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
	summary := flag.String("summary", "summary-order.json", "summary JSON path or - for stdout")
	engine := flag.String("engine", "performance", "performance or correctness")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	if *engine == "correctness" {
		err = agent.RunOrderAgent(*scenario, *summary)
	} else {
		_, err = perf.RunQuote(ctx, ".", *scenario, *summary)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "order-agent:", err)
		os.Exit(1)
	}
}
