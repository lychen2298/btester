package perf

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"btester/internal/config"
	"btester/internal/protocol"
	"btester/internal/transport"
	tradingv1 "btester/proto/generated/go/trading/v1"

	"google.golang.org/protobuf/proto"
)

type mdWorkerResult struct{ err error }

// RunMarketData executes the low-allocation subscription and validation path.
// Multiple instances should subscribe to disjoint channels or instrument shards
// when aggregate TPS is reported.
func RunMarketData(parent context.Context, root, scenarioPath, summaryPath string) (Report, error) {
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
	ready := make(chan error, sc.Performance.Workers)
	start := make(chan struct{})
	results := make(chan mdWorkerResult, sc.Performance.Workers)
	state := new(counters)
	for workerID := 0; workerID < sc.Performance.Workers; workerID++ {
		go runMarketDataWorker(ctx, sc, data, workerID, start, ready, results, state)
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
	go reportProgress(ctx, "marketdata", state, sc.Performance.ReportInterval)
	if err := waitContext(ctx, sc.Performance.Warmup); err != nil {
		return Report{}, err
	}
	baseline := state.snapshot()
	measureStart := time.Now()
	if err := waitContext(ctx, sc.Performance.Duration); err != nil {
		return Report{}, err
	}
	values := state.snapshot().subtract(baseline)
	measuredDuration := time.Since(measureStart)
	cancel()

	var workerErr error
	for i := 0; i < sc.Performance.Workers; i++ {
		result := <-results
		if result.err != nil && workerErr == nil {
			workerErr = result.err
		}
	}
	report := buildReport("marketdata", started, sc.Performance.Warmup, measuredDuration, sc.Performance.TargetTPS,
		sc.Performance.InstanceID, sc.Performance.InstanceCount, sc.Performance.Workers, values, latencyHistogram{})
	if err := writeReport(summaryPath, report); err != nil {
		return report, err
	}
	return report, workerErr
}

func runMarketDataWorker(ctx context.Context, sc *config.Scenario, data *staticData, workerID int, start <-chan struct{}, ready chan<- error, results chan<- mdWorkerResult, state *counters) {
	endpoint, err := transport.EndpointURL(sc.Network.MarketData, transport.MarketDataPath)
	client := transport.NewClient(sc.Performance.SocketBufferBytes)
	if err != nil {
		ready <- err
		results <- mdWorkerResult{err: err}
		return
	}
	subscriptionPayload, err := buildSubscription(sc, data, workerID)
	var resp *http.Response
	if err == nil {
		var req *http.Request
		req, err = http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(subscriptionPayload))
		if err == nil {
			req.Header.Set("content-type", transport.ProtobufContentType)
			resp, err = client.Do(req)
		}
	}
	if err == nil && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		err = fmt.Errorf("market-data HTTP status %s: %s", resp.Status, body)
	}
	if err == nil {
		state.sent.Add(1)
		state.bytesSent.Add(uint64(len(subscriptionPayload)))
	}
	ready <- err
	if err != nil {
		transport.CloseIdleConnections(client)
		results <- mdWorkerResult{err: err}
		return
	}
	defer resp.Body.Close()
	defer transport.CloseIdleConnections(client)
	select {
	case <-start:
	case <-ctx.Done():
		results <- mdWorkerResult{}
		return
	}

	codec := protocol.NewCodec()
	payload := make([]byte, 0, 512)
	lastSequence := make([]uint64, 4096)
	lastOverflow := make(map[uint32]uint64)
	var readErr error
	for {
		frame, err := codec.DecodeFrameInto(resp.Body, payload)
		if err != nil {
			if ctx.Err() == nil && err != io.EOF {
				readErr = err
				state.errors.Add(1)
			}
			break
		}
		payload = frame.Payload
		state.received.Add(1)
		state.bytesRead.Add(uint64(protocol.HeaderLen + len(frame.Payload)))
		if frame.MessageType != protocol.TypeMarketDataUpdate {
			continue
		}
		channel, sequence, err := decodeMarketDataKey(frame.Payload)
		if err != nil {
			state.errors.Add(1)
			continue
		}
		var previous uint64
		if int(channel) < len(lastSequence) {
			previous = lastSequence[channel]
			lastSequence[channel] = sequence
		} else {
			previous = lastOverflow[channel]
			lastOverflow[channel] = sequence
		}
		if previous == sequence {
			state.duplicates.Add(1)
		} else if previous > 0 && sequence != previous+1 {
			state.gaps.Add(1)
		}
		state.validated.Add(1)
	}
	results <- mdWorkerResult{err: readErr}
}

func buildSubscription(sc *config.Scenario, data *staticData, workerID int) ([]byte, error) {
	globalWorker := sc.Performance.InstanceID*sc.Performance.Workers + workerID
	globalWorkers := sc.Performance.InstanceCount * sc.Performance.Workers
	participant := data.participants[globalWorker%len(data.participants)]
	request := &tradingv1.SubscribeRequest{
		InstitutionCode: participant.institution,
		TraderCode:      participant.trader,
		RequestId:       fmt.Sprintf("PERF-SUB-%d-%d", sc.Performance.InstanceID, workerID),
		SubscribeAll:    sc.Performance.SubscribeAll,
	}
	if !request.SubscribeAll {
		for index, instrument := range data.instruments {
			if index%globalWorkers == globalWorker {
				request.InstrumentCodes = append(request.InstrumentCodes, instrument.code)
			}
		}
		if len(request.InstrumentCodes) == 0 {
			request.InstrumentCodes = append(request.InstrumentCodes, data.instruments[globalWorker%len(data.instruments)].code)
		}
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(request)
}
