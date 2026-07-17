package perf

import (
	"bytes"
	"testing"

	"btester/internal/protocol"
	tradingv1 "btester/proto/generated/go/trading/v1"

	"google.golang.org/protobuf/proto"
)

func TestAppendQuoteFrameCompatibleWithGeneratedProto(t *testing.T) {
	p := participant{institution: "ORG001", trader: "TRADER001", account: "ACCOUNT001"}
	ins := instrument{code: "BOND0001", market: "IB", tickSize: 1, basePrice: 100000}
	rng := fastRand{state: 1}
	frameBytes, _, _ := appendQuoteFrame(nil, nil, nil, p, ins, []byte("LT-0-0-"), 42, 123456789, &rng)
	frame, err := protocol.NewCodec().DecodeFrame(bytes.NewReader(frameBytes))
	if err != nil {
		t.Fatal(err)
	}
	if frame.MessageType != protocol.TypeQuoteRequest || frame.Sequence != 42 {
		t.Fatalf("unexpected frame: type=%d sequence=%d", frame.MessageType, frame.Sequence)
	}
	var quote tradingv1.QuoteRequest
	if err := proto.Unmarshal(frame.Payload, &quote); err != nil {
		t.Fatal(err)
	}
	if quote.GetClientOrderId() != "LT-0-0-42" || quote.GetHeader().GetSendTimeNs() != 123456789 {
		t.Fatalf("unexpected quote: %+v", &quote)
	}
	if quote.GetInstrumentCode() != "BOND0001" || quote.GetPrice() <= 0 || quote.GetQuantity() <= 0 {
		t.Fatalf("invalid generated business fields: %+v", &quote)
	}
}

func TestStaticProjectionDecoders(t *testing.T) {
	ackPayload, err := proto.Marshal(&tradingv1.OrderAck{ClientOrderId: "LT-0-0-99", Status: tradingv1.AckStatus_ACCEPTED})
	if err != nil {
		t.Fatal(err)
	}
	clientID, accepted, err := decodeAck(ackPayload)
	if err != nil || !accepted || string(clientID) != "LT-0-0-99" {
		t.Fatalf("decode ack: id=%q accepted=%v err=%v", clientID, accepted, err)
	}
	sequence, err := parseSequence(clientID)
	if err != nil || sequence != 99 {
		t.Fatalf("parse sequence: sequence=%d err=%v", sequence, err)
	}

	mdPayload, err := proto.Marshal(&tradingv1.MarketDataUpdate{ChannelId: 7, Sequence: 123, InstrumentCode: "BOND0001"})
	if err != nil {
		t.Fatal(err)
	}
	channel, mdSequence, err := decodeMarketDataKey(mdPayload)
	if err != nil || channel != 7 || mdSequence != 123 {
		t.Fatalf("decode market data: channel=%d sequence=%d err=%v", channel, mdSequence, err)
	}
}

func BenchmarkQuoteStaticWireBatch(b *testing.B) {
	p := participant{institution: "ORG001", trader: "TRADER001", account: "ACCOUNT001"}
	ins := instrument{code: "BOND0001", market: "IB", tickSize: 1, basePrice: 100000}
	rng := fastRand{state: 1}
	batch := make([]byte, 0, 128*192)
	headerScratch := make([]byte, 0, 128)
	idScratch := make([]byte, 0, 64)
	idPrefix := []byte("LT-0-0-")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch = batch[:0]
		for j := 0; j < 128; j++ {
			seq := uint64(i*128 + j + 1)
			batch, headerScratch, idScratch = appendQuoteFrame(batch, headerScratch, idScratch, p, ins, idPrefix, seq, 123456789, &rng)
		}
	}
	b.ReportMetric(float64(b.N*128)/b.Elapsed().Seconds(), "msg/s")
}

func BenchmarkMarketDataProjection(b *testing.B) {
	payload, err := proto.Marshal(&tradingv1.MarketDataUpdate{
		ChannelId: 1, Sequence: 123, InstrumentCode: "BOND0001",
		EventType:    tradingv1.MarketDataEventType_TOP_OF_BOOK,
		BestBidPrice: 99999, BestBidQty: 1000, BestAskPrice: 100001, BestAskQty: 2000,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	for i := 0; i < b.N; i++ {
		channel, sequence, err := decodeMarketDataKey(payload)
		if err != nil || channel != 1 || sequence != 123 {
			b.Fatal(channel, sequence, err)
		}
	}
}
