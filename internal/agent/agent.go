package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"btester/internal/config"
	"btester/internal/datasource"
	"btester/internal/protocol"
	tpl "btester/internal/template"
	"btester/internal/transport"
)

type Summary struct {
	SentQuotes      int              `json:"sent_quotes,omitempty"`
	SentCancels     int              `json:"sent_cancels,omitempty"`
	ReceivedAcks    int              `json:"received_acks,omitempty"`
	ReceivedCancels int              `json:"received_cancels,omitempty"`
	ReceivedTrades  int              `json:"received_trades,omitempty"`
	ReceivedMD      int              `json:"received_marketdata,omitempty"`
	Duplicates      int              `json:"duplicate_count,omitempty"`
	SequenceGaps    int              `json:"sequence_gap_count,omitempty"`
	Errors          []string         `json:"errors,omitempty"`
	Seeds           map[string]int64 `json:"worker_seeds,omitempty"`
}

// RunOrderAgent generates QuoteRequest messages, sends them to the order-entry
// HTTP batch endpoint, and summarizes the reports returned by the simulator.
func RunOrderAgent(scenarioPath, summaryPath string) error {
	sc, err := config.LoadScenario(scenarioPath)
	if err != nil {
		return err
	}
	reg, err := protocol.NewRegistry()
	if err != nil {
		return err
	}
	mgr, err := datasource.LoadManager(".", sc.DataSources)
	if err != nil {
		return err
	}
	quoteSpec, ok := sc.Templates["quote"]
	if !ok {
		return fmt.Errorf("scenario missing templates.quote")
	}
	// CompilePlan validates the template and mutation field paths once; the send
	// loop only fills per-message context and executes the compiled mutators.
	plan, err := tpl.CompilePlan(".", "quote", quoteSpec, reg)
	if err != nil {
		return err
	}
	endpoint, err := transport.EndpointURL(sc.Network.OrderEntry, transport.OrderBatchPath)
	if err != nil {
		return err
	}
	client := transport.NewClient(8 << 20)
	defer transport.CloseIdleConnections(client)
	worker := mgr.NewWorker(sc.Test.RandomSeed, sc.Test.AgentID, 0)
	codec := protocol.NewCodec()
	mode := tpl.RuntimeMode(sc.Agents.RuntimeMode)
	if mode == "" {
		mode = tpl.Correctness
	}
	summary := Summary{Seeds: map[string]int64{"worker-0": datasource.WorkerSeed(sc.Test.RandomSeed, sc.Test.AgentID, 0)}}
	var requestBatch bytes.Buffer
	for i := 0; i < sc.Test.Messages; i++ {
		// NewContext selects the CSV rows referenced by this specific message.
		ctx, err := plan.NewContext(worker)
		if err != nil {
			return err
		}
		// Generate returns both the protobuf payload and the dynamic message. The
		// message is used here to track generated orders for future cancel flows.
		payload, msg, err := plan.Generate(ctx, mode)
		if err != nil {
			return err
		}
		clientID := protocol.FieldString(msg.ProtoReflect(), "client_order_id")
		instrument := protocol.FieldString(msg.ProtoReflect(), "instrument_code")
		worker.Active = append(worker.Active, datasource.ActiveOrder{ClientOrderID: clientID, InstrumentCode: instrument})
		// FrameCodec provides message boundaries inside the HTTP batch body.
		frame, err := codec.EncodeFrame(protocol.Frame{MessageType: plan.MessageType, Sequence: uint64(i + 1), Payload: payload}, nil)
		if err != nil {
			return err
		}
		_, _ = requestBatch.Write(frame)
		summary.SentQuotes++
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(requestBatch.Bytes()))
	if err != nil {
		return err
	}
	req.Header.Set("content-type", transport.FramesContentType)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("order HTTP status %s: %s", resp.Status, body)
	}
	for {
		f, err := codec.DecodeFrame(resp.Body)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return err
			}
			break
		}
		// The simulator multiplexes ack, cancel ack, and trade reports on the same connection.
		switch f.MessageType {
		case protocol.TypeOrderAck:
			summary.ReceivedAcks++
		case protocol.TypeCancelAck:
			summary.ReceivedCancels++
		case protocol.TypeTradeResponse:
			summary.ReceivedTrades++
		}
	}
	return writeSummary(summaryPath, summary)
}

// RunMarketDataAgent sends one SubscribeRequest and checks the MarketDataUpdate
// stream for duplicate or skipped business sequence numbers.
func RunMarketDataAgent(scenarioPath, summaryPath string) error {
	sc, err := config.LoadScenario(scenarioPath)
	if err != nil {
		return err
	}
	reg, err := protocol.NewRegistry()
	if err != nil {
		return err
	}
	mgr, err := datasource.LoadManager(".", sc.DataSources)
	if err != nil {
		return err
	}
	spec, ok := sc.Templates["subscribe"]
	if !ok {
		return fmt.Errorf("scenario missing templates.subscribe")
	}
	plan, err := tpl.CompilePlan(".", "subscribe", spec, reg)
	if err != nil {
		return err
	}
	endpoint, err := transport.EndpointURL(sc.Network.MarketData, transport.MarketDataPath)
	if err != nil {
		return err
	}
	client := transport.NewClient(8 << 20)
	defer transport.CloseIdleConnections(client)
	worker := mgr.NewWorker(sc.Test.RandomSeed, sc.Test.AgentID, 0)
	genCtx, err := plan.NewContext(worker)
	if err != nil {
		return err
	}
	payload, _, err := plan.Generate(genCtx, tpl.Correctness)
	if err != nil {
		return err
	}
	requestCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("content-type", transport.ProtobufContentType)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("market-data HTTP status %s: %s", resp.Status, body)
	}
	codec := protocol.NewCodec()
	summary := Summary{Seeds: map[string]int64{"worker-0": datasource.WorkerSeed(sc.Test.RandomSeed, sc.Test.AgentID, 0)}}
	lastSeq := map[uint32]uint64{}
	for {
		f, err := codec.DecodeFrame(resp.Body)
		if err != nil {
			break
		}
		if f.MessageType != protocol.TypeMarketDataUpdate {
			continue
		}
		msg, err := reg.Unmarshal("trading.v1.MarketDataUpdate", f.Payload)
		if err != nil {
			summary.Errors = append(summary.Errors, err.Error())
			continue
		}
		pm := msg.ProtoReflect()
		ch := uint32(protocol.FieldUint64(pm, "channel_id"))
		seq := protocol.FieldUint64(pm, "sequence")
		// This checks MarketDataUpdate.sequence by channel, not the transport frame sequence.
		if lastSeq[ch] == seq {
			summary.Duplicates++
		} else if lastSeq[ch] > 0 && seq != lastSeq[ch]+1 {
			summary.SequenceGaps++
		}
		lastSeq[ch] = seq
		summary.ReceivedMD++
	}
	return writeSummary(summaryPath, summary)
}

func writeSummary(path string, summary Summary) error {
	if path == "" {
		path = "summary.json"
	}
	raw, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0644)
}
