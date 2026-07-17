package perf

import (
	"encoding/json"
	"fmt"
	"math/bits"
	"os"
	"sync/atomic"
	"time"
)

type counters struct {
	sent       atomic.Uint64
	received   atomic.Uint64
	validated  atomic.Uint64
	rejected   atomic.Uint64
	errors     atomic.Uint64
	bytesSent  atomic.Uint64
	bytesRead  atomic.Uint64
	duplicates atomic.Uint64
	gaps       atomic.Uint64
}

type counterValues struct {
	Sent, Received, Validated, Rejected, Errors uint64
	BytesSent, BytesRead, Duplicates, Gaps      uint64
}

func (c *counters) snapshot() counterValues {
	return counterValues{
		Sent: c.sent.Load(), Received: c.received.Load(), Validated: c.validated.Load(),
		Rejected: c.rejected.Load(), Errors: c.errors.Load(), BytesSent: c.bytesSent.Load(),
		BytesRead: c.bytesRead.Load(), Duplicates: c.duplicates.Load(), Gaps: c.gaps.Load(),
	}
}

func (v counterValues) subtract(start counterValues) counterValues {
	out := counterValues{
		Sent: v.Sent - start.Sent, Received: v.Received - start.Received,
		Validated: v.Validated - start.Validated, Rejected: v.Rejected - start.Rejected,
		Errors: v.Errors - start.Errors, BytesSent: v.BytesSent - start.BytesSent,
		BytesRead: v.BytesRead - start.BytesRead, Duplicates: v.Duplicates - start.Duplicates,
		Gaps: v.Gaps - start.Gaps,
	}
	// Counters are deliberately lock-free. A snapshot can cross the tiny window
	// between received and validated increments at a measurement boundary.
	if out.Validated > out.Received {
		out.Validated = out.Received
	}
	return out
}

type latencyHistogram [64]uint64

func (h *latencyHistogram) record(duration time.Duration) {
	ns := uint64(duration)
	bucket := bits.Len64(ns)
	if bucket >= len(h) {
		bucket = len(h) - 1
	}
	h[bucket]++
}

func (h *latencyHistogram) merge(other latencyHistogram) {
	for i := range h {
		h[i] += other[i]
	}
}

func (h latencyHistogram) percentile(p float64) time.Duration {
	var total uint64
	for _, count := range h {
		total += count
	}
	if total == 0 {
		return 0
	}
	want := uint64(float64(total)*p + 0.999999)
	var seen uint64
	for bucket, count := range h {
		seen += count
		if seen >= want {
			if bucket == 0 {
				return 0
			}
			return time.Duration(uint64(1) << bucket)
		}
	}
	return 0
}

type Report struct {
	Kind             string  `json:"kind"`
	StartedAt        string  `json:"started_at"`
	WarmupSeconds    float64 `json:"warmup_seconds"`
	DurationSeconds  float64 `json:"duration_seconds"`
	TargetAggregate  int64   `json:"target_aggregate_tps"`
	TargetInstance   int64   `json:"target_instance_tps"`
	InstanceID       int     `json:"instance_id"`
	InstanceCount    int     `json:"instance_count"`
	Workers          int     `json:"workers"`
	Sent             uint64  `json:"sent"`
	Received         uint64  `json:"received"`
	Validated        uint64  `json:"validated"`
	Rejected         uint64  `json:"rejected"`
	Errors           uint64  `json:"errors"`
	Duplicates       uint64  `json:"duplicates"`
	SequenceGaps     uint64  `json:"sequence_gaps"`
	BytesSent        uint64  `json:"bytes_sent"`
	BytesRead        uint64  `json:"bytes_read"`
	SendTPS          float64 `json:"send_tps"`
	ReceiveTPS       float64 `json:"receive_tps"`
	ValidatedTPS     float64 `json:"validated_tps"`
	SendMBps         float64 `json:"send_mbps"`
	ReceiveMBps      float64 `json:"receive_mbps"`
	LatencyP50Micros float64 `json:"latency_p50_us,omitempty"`
	LatencyP95Micros float64 `json:"latency_p95_us,omitempty"`
	LatencyP99Micros float64 `json:"latency_p99_us,omitempty"`
}

func buildReport(kind string, started time.Time, warmup, duration time.Duration, target int64, instanceID, instanceCount, workers int, values counterValues, histogram latencyHistogram) Report {
	seconds := duration.Seconds()
	instanceTarget := target
	if target > 0 && instanceCount > 1 {
		instanceTarget = (target + int64(instanceCount) - 1) / int64(instanceCount)
	}
	return Report{
		Kind: kind, StartedAt: started.UTC().Format(time.RFC3339Nano), WarmupSeconds: warmup.Seconds(),
		DurationSeconds: seconds, TargetAggregate: target, TargetInstance: instanceTarget,
		InstanceID: instanceID, InstanceCount: instanceCount, Workers: workers,
		Sent: values.Sent, Received: values.Received, Validated: values.Validated,
		Rejected: values.Rejected, Errors: values.Errors, Duplicates: values.Duplicates,
		SequenceGaps: values.Gaps, BytesSent: values.BytesSent, BytesRead: values.BytesRead,
		SendTPS: float64(values.Sent) / seconds, ReceiveTPS: float64(values.Received) / seconds,
		ValidatedTPS:     float64(values.Validated) / seconds,
		SendMBps:         float64(values.BytesSent) / seconds / (1024 * 1024),
		ReceiveMBps:      float64(values.BytesRead) / seconds / (1024 * 1024),
		LatencyP50Micros: float64(histogram.percentile(0.50)) / float64(time.Microsecond),
		LatencyP95Micros: float64(histogram.percentile(0.95)) / float64(time.Microsecond),
		LatencyP99Micros: float64(histogram.percentile(0.99)) / float64(time.Microsecond),
	}
}

func writeReport(path string, report Report) error {
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	if path == "" || path == "-" {
		fmt.Println(string(raw))
		return nil
	}
	return os.WriteFile(path, append(raw, '\n'), 0644)
}
