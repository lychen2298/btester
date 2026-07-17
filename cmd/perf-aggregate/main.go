package main

import (
	"encoding/json"
	"fmt"
	"os"

	"btester/internal/perf"
)

type aggregate struct {
	Kind         string  `json:"kind"`
	Instances    int     `json:"instances"`
	TargetTPS    int64   `json:"target_tps"`
	Sent         uint64  `json:"sent"`
	Received     uint64  `json:"received"`
	Validated    uint64  `json:"validated"`
	Rejected     uint64  `json:"rejected"`
	Errors       uint64  `json:"errors"`
	Duplicates   uint64  `json:"duplicates"`
	SequenceGaps uint64  `json:"sequence_gaps"`
	SendTPS      float64 `json:"send_tps"`
	ReceiveTPS   float64 `json:"receive_tps"`
	ValidatedTPS float64 `json:"validated_tps"`
	SendMBps     float64 `json:"send_mbps"`
	ReceiveMBps  float64 `json:"receive_mbps"`
	MaxP99Micros float64 `json:"max_latency_p99_us,omitempty"`
	Passed       bool    `json:"passed"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: perf-aggregate report.json [report.json ...]")
		os.Exit(2)
	}
	var out aggregate
	for _, path := range os.Args[1:] {
		raw, err := os.ReadFile(path)
		if err != nil {
			fail(err)
		}
		var report perf.Report
		if err := json.Unmarshal(raw, &report); err != nil {
			fail(fmt.Errorf("%s: %w", path, err))
		}
		if out.Kind != "" && out.Kind != report.Kind {
			fail(fmt.Errorf("cannot aggregate %s and %s reports", out.Kind, report.Kind))
		}
		out.Kind = report.Kind
		out.Instances++
		out.TargetTPS = report.TargetAggregate
		out.Sent += report.Sent
		out.Received += report.Received
		out.Validated += report.Validated
		out.Rejected += report.Rejected
		out.Errors += report.Errors
		out.Duplicates += report.Duplicates
		out.SequenceGaps += report.SequenceGaps
		out.SendTPS += report.SendTPS
		out.ReceiveTPS += report.ReceiveTPS
		out.ValidatedTPS += report.ValidatedTPS
		out.SendMBps += report.SendMBps
		out.ReceiveMBps += report.ReceiveMBps
		if report.LatencyP99Micros > out.MaxP99Micros {
			out.MaxP99Micros = report.LatencyP99Micros
		}
	}
	if out.Kind == "quote" {
		out.Passed = out.SendTPS >= float64(out.TargetTPS) && out.ValidatedTPS >= float64(out.TargetTPS) && out.Errors == 0
	} else {
		out.Passed = out.ValidatedTPS >= float64(out.TargetTPS) && out.Errors == 0 && out.Duplicates == 0 && out.SequenceGaps == 0
	}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		fail(err)
	}
	fmt.Println(string(raw))
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "perf-aggregate:", err)
	os.Exit(1)
}
