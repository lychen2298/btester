package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"btester/internal/perf"
)

func main() {
	mode := flag.String("mode", "quote-sink", "quote-sink or marketdata-source")
	listen := flag.String("listen", "http://127.0.0.1:19001/v1/quotes:batch", "HTTP endpoint URL")
	targetTPS := flag.Int64("target-tps", 500000, "aggregate market-data source TPS")
	connections := flag.Int("connections", 4, "expected market-data connections")
	batch := flag.Int("batch", 128, "frames per network write")
	socketBuffer := flag.Int("socket-buffer", 8<<20, "HTTP connection socket buffer bytes")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	switch *mode {
	case "quote-sink":
		err = perf.RunQuoteSink(ctx, *listen, *batch, *socketBuffer)
	case "marketdata-source":
		err = perf.RunMarketDataSource(ctx, *listen, *targetTPS, *connections, *batch, *socketBuffer)
	default:
		err = fmt.Errorf("unsupported mode %q", *mode)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "perf-endpoint:", err)
		os.Exit(1)
	}
}
