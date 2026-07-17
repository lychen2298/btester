package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"btester/internal/config"
	"btester/internal/sim"
)

func main() {
	scenario := flag.String("scenario", "scenarios/local.yaml", "scenario YAML path")
	mode := flag.String("mode", "", "override simulator mode")
	flag.Parse()

	sc, err := config.LoadScenario(*scenario)
	if err != nil {
		fail(err)
	}
	runMode := *mode
	if runMode == "" {
		runMode = sc.Test.Mode
	}
	exchange, err := sim.New(sim.Config{
		OrderListen: sc.Network.OrderEntry,
		MDListen:    sc.Network.MarketData,
		AdminListen: sc.Network.Admin,
		Mode:        runMode,
		Seed:        sc.Test.RandomSeed,
	})
	if err != nil {
		fail(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := exchange.Run(ctx); err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "exchange-simulator:", err)
	os.Exit(1)
}
