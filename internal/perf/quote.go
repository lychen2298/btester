package perf

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"btester/internal/config"
	"btester/internal/protocol"
	"btester/internal/transport"
)

type sampleSlot struct {
	sequence atomic.Uint64
	sentNS   atomic.Int64
}

type quoteWorkerResult struct {
	histogram latencyHistogram
	err       error
}

// RunQuote executes the static-protobuf quote load path. TargetTPS in the
// scenario is divided across instances and then across local workers.
func RunQuote(parent context.Context, root, scenarioPath, summaryPath string) (Report, error) {
	sc, err := config.LoadScenario(scenarioPath)
	if err != nil {
		return Report{}, err
	}
	if err := validatePerformanceConfig(sc); err != nil {
		return Report{}, err
	}
	if err := validateStaticSchema(); err != nil {
		return Report{}, err
	}
	data, err := loadStaticData(root, sc)
	if err != nil {
		return Report{}, err
	}

	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	start := make(chan struct{})
	ready := make(chan error, sc.Performance.Workers)
	results := make(chan quoteWorkerResult, sc.Performance.Workers)
	state := new(counters)
	var measuring atomic.Bool

	for workerID := 0; workerID < sc.Performance.Workers; workerID++ {
		go runQuoteWorker(ctx, sc, data, workerID, start, ready, results, state, &measuring)
	}
	for i := 0; i < sc.Performance.Workers; i++ {
		if err := <-ready; err != nil {
			cancel()
			close(start)
			for j := 0; j < sc.Performance.Workers; j++ {
				<-results
			}
			return Report{}, err
		}
	}

	started := time.Now()
	close(start)
	go reportProgress(ctx, "quote", state, sc.Performance.ReportInterval)
	if err := waitContext(ctx, sc.Performance.Warmup); err != nil {
		return Report{}, err
	}
	baseline := state.snapshot()
	measuring.Store(true)
	measureStart := time.Now()
	if err := waitContext(ctx, sc.Performance.Duration); err != nil {
		return Report{}, err
	}
	measuring.Store(false)
	values := state.snapshot().subtract(baseline)
	measuredDuration := time.Since(measureStart)
	cancel()

	var histogram latencyHistogram
	var workerErr error
	for i := 0; i < sc.Performance.Workers; i++ {
		result := <-results
		histogram.merge(result.histogram)
		if result.err != nil && workerErr == nil {
			workerErr = result.err
		}
	}
	report := buildReport("quote", started, sc.Performance.Warmup, measuredDuration, sc.Performance.TargetTPS,
		sc.Performance.InstanceID, sc.Performance.InstanceCount, sc.Performance.Workers, values, histogram)
	if err := writeReport(summaryPath, report); err != nil {
		return report, err
	}
	return report, workerErr
}

func runQuoteWorker(ctx context.Context, sc *config.Scenario, data *staticData, workerID int, start <-chan struct{}, ready chan<- error, results chan<- quoteWorkerResult, state *counters, measuring *atomic.Bool) {
	endpoint, err := transport.EndpointURL(sc.Network.OrderEntry, transport.OrderBatchPath)
	ready <- err
	if err != nil {
		results <- quoteWorkerResult{err: err}
		return
	}
	client := transport.NewClient(sc.Performance.SocketBufferBytes)
	defer transport.CloseIdleConnections(client)
	select {
	case <-start:
	case <-ctx.Done():
		results <- quoteWorkerResult{}
		return
	}

	slots := make([]sampleSlot, sc.Performance.MaxInflight)
	globalWorker := sc.Performance.InstanceID*sc.Performance.Workers + workerID
	idPrefix := []byte(fmt.Sprintf("LT-%d-%d-", sc.Performance.InstanceID, workerID))
	participant := data.participants[globalWorker%len(data.participants)]
	rng := fastRand{state: uint64(sc.Test.RandomSeed) ^ uint64(globalWorker+1)*0x9e3779b97f4a7c15}
	batch := make([]byte, 0, sc.Performance.BatchMessages*192)
	headerScratch := make([]byte, 0, 128)
	idScratch := make([]byte, 0, 64)
	var sequence uint64
	workerTarget := quoteWorkerTarget(sc)
	var batchInterval time.Duration
	if workerTarget > 0 {
		batchInterval = time.Duration(float64(time.Second) * float64(sc.Performance.BatchMessages) / float64(workerTarget))
	}
	nextBatch := time.Now()

	var histogram latencyHistogram
	var workerErr error
	for ctx.Err() == nil {
		batch = batch[:0]
		batchNow := time.Now().UnixNano()
		for i := 0; i < sc.Performance.BatchMessages; i++ {
			sequence++
			ins := data.pickInstrument(&rng)
			batch, headerScratch, idScratch = appendQuoteFrame(batch, headerScratch, idScratch, participant, ins, idPrefix, sequence, batchNow, &rng)
			if sequence%sc.Performance.LatencySampleRate == 0 {
				slot := &slots[sequence%uint64(len(slots))]
				slot.sentNS.Store(batchNow)
				slot.sequence.Store(sequence)
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(batch))
		if err == nil {
			req.Header.Set("content-type", transport.FramesContentType)
		}
		var resp *http.Response
		if err == nil {
			resp, err = client.Do(req)
		}
		if err != nil {
			if ctx.Err() == nil {
				workerErr = fmt.Errorf("quote worker %d HTTP request: %w", workerID, err)
				state.errors.Add(1)
			}
			break
		}
		state.sent.Add(uint64(sc.Performance.BatchMessages))
		state.bytesSent.Add(uint64(len(batch)))
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			workerErr = fmt.Errorf("quote worker %d HTTP status %s: %s", workerID, resp.Status, body)
			state.errors.Add(1)
			break
		}
		if err := readQuoteResponse(resp.Body, sc, slots, state, measuring, &histogram); err != nil {
			_ = resp.Body.Close()
			if ctx.Err() == nil {
				workerErr = fmt.Errorf("quote worker %d response: %w", workerID, err)
				state.errors.Add(1)
			}
			break
		}
		_ = resp.Body.Close()
		if batchInterval > 0 {
			nextBatch = nextBatch.Add(batchInterval)
			if delay := time.Until(nextBatch); delay > 0 {
				if err := waitContext(ctx, delay); err != nil {
					break
				}
			} else if delay < -time.Second {
				nextBatch = time.Now()
			}
		}
	}
	results <- quoteWorkerResult{histogram: histogram, err: workerErr}
}

func readQuoteResponse(reader io.Reader, sc *config.Scenario, slots []sampleSlot, state *counters, measuring *atomic.Bool, histogram *latencyHistogram) error {
	codec := protocol.NewCodec()
	payload := make([]byte, 0, 512)
	for {
		frame, err := codec.DecodeFrameInto(reader, payload)
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		payload = frame.Payload
		state.received.Add(1)
		state.bytesRead.Add(uint64(protocol.HeaderLen + len(frame.Payload)))
		if frame.MessageType != protocol.TypeOrderAck {
			continue
		}
		clientID, accepted, err := decodeAck(frame.Payload)
		if err != nil {
			state.errors.Add(1)
			continue
		}
		state.validated.Add(1)
		if !accepted {
			state.rejected.Add(1)
		}
		if !measuring.Load() {
			continue
		}
		sequence, err := parseSequence(clientID)
		if err != nil || sequence%sc.Performance.LatencySampleRate != 0 {
			continue
		}
		slot := &slots[sequence%uint64(len(slots))]
		if slot.sequence.Load() == sequence {
			histogram.record(time.Duration(time.Now().UnixNano() - slot.sentNS.Load()))
		}
	}
}

func validatePerformanceConfig(sc *config.Scenario) error {
	if sc.Performance.InstanceID < 0 || sc.Performance.InstanceID >= sc.Performance.InstanceCount {
		return fmt.Errorf("performance.instance_id must be in [0, instance_count)")
	}
	if sc.Performance.Workers <= 0 || sc.Performance.BatchMessages <= 0 || sc.Performance.MaxInflight <= 0 {
		return fmt.Errorf("workers, batch_messages, and max_inflight must be positive")
	}
	return nil
}

func quoteWorkerTarget(sc *config.Scenario) int64 {
	if sc.Performance.TargetTPS <= 0 {
		return 0
	}
	instanceTarget := (sc.Performance.TargetTPS + int64(sc.Performance.InstanceCount) - 1) / int64(sc.Performance.InstanceCount)
	instanceTarget = int64(float64(instanceTarget) * (1 + sc.Performance.RateHeadroom))
	return (instanceTarget + int64(sc.Performance.Workers) - 1) / int64(sc.Performance.Workers)
}

func waitContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func reportProgress(ctx context.Context, kind string, state *counters, interval time.Duration) {
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	previous := state.snapshot()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			current := state.snapshot()
			delta := current.subtract(previous)
			previous = current
			log.Printf("perf kind=%s send_tps=%.0f receive_tps=%.0f validated_tps=%.0f errors=%d",
				kind, float64(delta.Sent)/interval.Seconds(), float64(delta.Received)/interval.Seconds(),
				float64(delta.Validated)/interval.Seconds(), current.Errors)
		}
	}
}

func parseUintBytes(value []byte) (uint64, error) {
	var out uint64
	if len(value) == 0 {
		return 0, strconv.ErrSyntax
	}
	for _, b := range value {
		if b < '0' || b > '9' {
			return 0, strconv.ErrSyntax
		}
		out = out*10 + uint64(b-'0')
	}
	return out, nil
}
