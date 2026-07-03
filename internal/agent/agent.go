package agent

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"time"

	"btester/internal/config"
	"btester/internal/datasource"
	"btester/internal/protocol"
	tpl "btester/internal/template"
)

type Summary struct {
	SentQuotes      int               `json:"sent_quotes,omitempty"`
	SentCancels     int               `json:"sent_cancels,omitempty"`
	ReceivedAcks    int               `json:"received_acks,omitempty"`
	ReceivedCancels int               `json:"received_cancels,omitempty"`
	ReceivedTrades  int               `json:"received_trades,omitempty"`
	ReceivedMD      int               `json:"received_marketdata,omitempty"`
	Duplicates      int               `json:"duplicate_count,omitempty"`
	SequenceGaps    int               `json:"sequence_gap_count,omitempty"`
	Errors          []string          `json:"errors,omitempty"`
	Seeds           map[string]int64  `json:"worker_seeds,omitempty"`
}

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
	plan, err := tpl.CompilePlan(".", "quote", quoteSpec, reg)
	if err != nil {
		return err
	}
	conn, err := net.Dial("tcp", sc.Network.OrderEntry)
	if err != nil {
		return err
	}
	defer conn.Close()
	worker := mgr.NewWorker(sc.Test.RandomSeed, sc.Test.AgentID, 0)
	codec := protocol.NewCodec()
	mode := tpl.RuntimeMode(sc.Agents.RuntimeMode)
	if mode == "" {
		mode = tpl.Correctness
	}
	summary := Summary{Seeds: map[string]int64{"worker-0": datasource.WorkerSeed(sc.Test.RandomSeed, sc.Test.AgentID, 0)}}
	for i := 0; i < sc.Test.Messages; i++ {
		ctx, err := plan.NewContext(worker)
		if err != nil {
			return err
		}
		payload, msg, err := plan.Generate(ctx, mode)
		if err != nil {
			return err
		}
		clientID := protocol.FieldString(msg.ProtoReflect(), "client_order_id")
		instrument := protocol.FieldString(msg.ProtoReflect(), "instrument_code")
		worker.Active = append(worker.Active, datasource.ActiveOrder{ClientOrderID: clientID, InstrumentCode: instrument})
		frame, err := codec.EncodeFrame(protocol.Frame{MessageType: plan.MessageType, Sequence: uint64(i + 1), Payload: payload}, nil)
		if err != nil {
			return err
		}
		if _, err := conn.Write(frame); err != nil {
			return err
		}
		summary.SentQuotes++
	}
	deadline := time.Now().Add(2 * time.Second)
	_ = conn.SetReadDeadline(deadline)
	for {
		f, err := codec.DecodeFrame(conn)
		if err != nil {
			break
		}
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
	conn, err := net.Dial("tcp", sc.Network.MarketData)
	if err != nil {
		return err
	}
	defer conn.Close()
	worker := mgr.NewWorker(sc.Test.RandomSeed, sc.Test.AgentID, 0)
	ctx, err := plan.NewContext(worker)
	if err != nil {
		return err
	}
	payload, _, err := plan.Generate(ctx, tpl.Correctness)
	if err != nil {
		return err
	}
	codec := protocol.NewCodec()
	frame, err := codec.EncodeFrame(protocol.Frame{MessageType: plan.MessageType, Sequence: 1, Payload: payload}, nil)
	if err != nil {
		return err
	}
	if _, err := conn.Write(frame); err != nil {
		return err
	}
	summary := Summary{Seeds: map[string]int64{"worker-0": datasource.WorkerSeed(sc.Test.RandomSeed, sc.Test.AgentID, 0)}}
	lastSeq := map[uint32]uint64{}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		f, err := codec.DecodeFrame(conn)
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
