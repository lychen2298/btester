package perf

import (
	"encoding/binary"
	"fmt"
	"strconv"

	"btester/internal/protocol"
	tradingv1 "btester/proto/generated/go/trading/v1"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// The performance path uses compile-time field numbers and validates them
// against generated descriptors at startup. This removes reflection from the
// per-message path while still failing fast after an incompatible proto change.
func validateStaticSchema() error {
	checks := []struct {
		md   protoreflect.MessageDescriptor
		name string
		num  protoreflect.FieldNumber
		kind protoreflect.Kind
		list bool
	}{
		{(&tradingv1.Header{}).ProtoReflect().Descriptor(), "institution_code", 1, protoreflect.StringKind, false},
		{(&tradingv1.Header{}).ProtoReflect().Descriptor(), "trader_code", 2, protoreflect.StringKind, false},
		{(&tradingv1.Header{}).ProtoReflect().Descriptor(), "send_time_ns", 3, protoreflect.Int64Kind, false},
		{(&tradingv1.Header{}).ProtoReflect().Descriptor(), "version", 4, protoreflect.Uint32Kind, false},
		{(&tradingv1.Header{}).ProtoReflect().Descriptor(), "trace_id", 5, protoreflect.StringKind, false},
		{(&tradingv1.QuoteRequest{}).ProtoReflect().Descriptor(), "header", 1, protoreflect.MessageKind, false},
		{(&tradingv1.QuoteRequest{}).ProtoReflect().Descriptor(), "account_code", 2, protoreflect.StringKind, false},
		{(&tradingv1.QuoteRequest{}).ProtoReflect().Descriptor(), "instrument_code", 3, protoreflect.StringKind, false},
		{(&tradingv1.QuoteRequest{}).ProtoReflect().Descriptor(), "market", 4, protoreflect.StringKind, false},
		{(&tradingv1.QuoteRequest{}).ProtoReflect().Descriptor(), "client_order_id", 5, protoreflect.StringKind, false},
		{(&tradingv1.QuoteRequest{}).ProtoReflect().Descriptor(), "price", 6, protoreflect.Int64Kind, false},
		{(&tradingv1.QuoteRequest{}).ProtoReflect().Descriptor(), "quantity", 7, protoreflect.Int64Kind, false},
		{(&tradingv1.QuoteRequest{}).ProtoReflect().Descriptor(), "side", 8, protoreflect.EnumKind, false},
		{(&tradingv1.SubscribeRequest{}).ProtoReflect().Descriptor(), "instrument_codes", 4, protoreflect.StringKind, true},
		{(&tradingv1.SubscribeRequest{}).ProtoReflect().Descriptor(), "subscribe_all", 5, protoreflect.BoolKind, false},
		{(&tradingv1.OrderAck{}).ProtoReflect().Descriptor(), "client_order_id", 2, protoreflect.StringKind, false},
		{(&tradingv1.OrderAck{}).ProtoReflect().Descriptor(), "status", 5, protoreflect.EnumKind, false},
		{(&tradingv1.MarketDataUpdate{}).ProtoReflect().Descriptor(), "channel_id", 1, protoreflect.Uint32Kind, false},
		{(&tradingv1.MarketDataUpdate{}).ProtoReflect().Descriptor(), "sequence", 2, protoreflect.Uint64Kind, false},
		{(&tradingv1.MarketDataUpdate{}).ProtoReflect().Descriptor(), "instrument_code", 3, protoreflect.StringKind, false},
		{(&tradingv1.MarketDataUpdate{}).ProtoReflect().Descriptor(), "event_type", 4, protoreflect.EnumKind, false},
		{(&tradingv1.MarketDataUpdate{}).ProtoReflect().Descriptor(), "best_bid_price", 5, protoreflect.Int64Kind, false},
		{(&tradingv1.MarketDataUpdate{}).ProtoReflect().Descriptor(), "best_bid_qty", 6, protoreflect.Int64Kind, false},
		{(&tradingv1.MarketDataUpdate{}).ProtoReflect().Descriptor(), "best_ask_price", 7, protoreflect.Int64Kind, false},
		{(&tradingv1.MarketDataUpdate{}).ProtoReflect().Descriptor(), "best_ask_qty", 8, protoreflect.Int64Kind, false},
	}
	for _, check := range checks {
		field := check.md.Fields().ByName(protoreflect.Name(check.name))
		if field == nil || field.Number() != check.num || field.Kind() != check.kind || field.IsList() != check.list {
			return fmt.Errorf("static codec mismatch: %s.%s must be field %d kind=%s list=%v", check.md.FullName(), check.name, check.num, check.kind, check.list)
		}
	}
	if tradingv1.AckStatus_ACCEPTED.Number() != 1 || tradingv1.MarketDataEventType_TOP_OF_BOOK.Number() != 1 {
		return fmt.Errorf("static codec mismatch: ACCEPTED and TOP_OF_BOOK must both use enum number 1")
	}
	return nil
}

func appendQuoteFrame(dst, headerScratch, idScratch []byte, p participant, ins instrument, idPrefix []byte, seq uint64, nowNS int64, rng *fastRand) ([]byte, []byte, []byte) {
	idScratch = append(idScratch[:0], idPrefix...)
	idScratch = strconv.AppendUint(idScratch, seq, 10)

	headerScratch = headerScratch[:0]
	headerScratch = appendString(headerScratch, 1, p.institution)
	headerScratch = appendString(headerScratch, 2, p.trader)
	headerScratch = protowire.AppendTag(headerScratch, 3, protowire.VarintType)
	headerScratch = protowire.AppendVarint(headerScratch, uint64(nowNS))
	headerScratch = protowire.AppendTag(headerScratch, 4, protowire.VarintType)
	headerScratch = protowire.AppendVarint(headerScratch, 1)
	headerScratch = protowire.AppendTag(headerScratch, 5, protowire.BytesType)
	headerScratch = protowire.AppendBytes(headerScratch, idScratch)

	frameStart := len(dst)
	dst = append(dst, make([]byte, protocol.HeaderLen)...)
	payloadStart := len(dst)
	dst = protowire.AppendTag(dst, 1, protowire.BytesType)
	dst = protowire.AppendBytes(dst, headerScratch)
	dst = appendString(dst, 2, p.account)
	dst = appendString(dst, 3, ins.code)
	dst = appendString(dst, 4, ins.market)
	dst = protowire.AppendTag(dst, 5, protowire.BytesType)
	dst = protowire.AppendBytes(dst, idScratch)
	dst = protowire.AppendTag(dst, 6, protowire.VarintType)
	offset := int64(rng.next()%41) - 20
	dst = protowire.AppendVarint(dst, uint64(ins.basePrice+offset*ins.tickSize))
	dst = protowire.AppendTag(dst, 7, protowire.VarintType)
	dst = protowire.AppendVarint(dst, ((rng.next()%1000)+1)*100)
	dst = protowire.AppendTag(dst, 8, protowire.VarintType)
	dst = protowire.AppendVarint(dst, (rng.next()%2)+1)

	binary.BigEndian.PutUint32(dst[frameStart:frameStart+4], uint32(len(dst)-payloadStart))
	binary.BigEndian.PutUint16(dst[frameStart+4:frameStart+6], protocol.TypeQuoteRequest)
	binary.BigEndian.PutUint64(dst[frameStart+6:frameStart+14], seq)
	return dst, headerScratch, idScratch
}

func appendString(dst []byte, field protowire.Number, value string) []byte {
	dst = protowire.AppendTag(dst, field, protowire.BytesType)
	return protowire.AppendString(dst, value)
}

func decodeAck(payload []byte) (clientID []byte, accepted bool, err error) {
	var haveID, haveStatus bool
	for len(payload) > 0 {
		num, typ, n := protowire.ConsumeTag(payload)
		if n < 0 {
			return nil, false, protowire.ParseError(n)
		}
		payload = payload[n:]
		switch {
		case num == 2 && typ == protowire.BytesType:
			clientID, n = protowire.ConsumeBytes(payload)
			haveID = n >= 0
		case num == 5 && typ == protowire.VarintType:
			var status uint64
			status, n = protowire.ConsumeVarint(payload)
			accepted = status == uint64(tradingv1.AckStatus_ACCEPTED)
			haveStatus = n >= 0
		default:
			n = protowire.ConsumeFieldValue(num, typ, payload)
		}
		if n < 0 {
			return nil, false, protowire.ParseError(n)
		}
		payload = payload[n:]
	}
	if !haveID || !haveStatus {
		return nil, false, fmt.Errorf("ack missing client_order_id or status")
	}
	return clientID, accepted, nil
}

func decodeMarketDataKey(payload []byte) (channel uint32, sequence uint64, err error) {
	var haveChannel, haveSequence bool
	for len(payload) > 0 {
		num, typ, n := protowire.ConsumeTag(payload)
		if n < 0 {
			return 0, 0, protowire.ParseError(n)
		}
		payload = payload[n:]
		switch {
		case num == 1 && typ == protowire.VarintType:
			var value uint64
			value, n = protowire.ConsumeVarint(payload)
			channel = uint32(value)
			haveChannel = n >= 0
		case num == 2 && typ == protowire.VarintType:
			sequence, n = protowire.ConsumeVarint(payload)
			haveSequence = n >= 0
		default:
			n = protowire.ConsumeFieldValue(num, typ, payload)
		}
		if n < 0 {
			return 0, 0, protowire.ParseError(n)
		}
		payload = payload[n:]
	}
	if !haveChannel || !haveSequence {
		return 0, 0, fmt.Errorf("market data missing channel_id or sequence")
	}
	return channel, sequence, nil
}

func parseSequence(clientID []byte) (uint64, error) {
	lastDash := -1
	for i := len(clientID) - 1; i >= 0; i-- {
		if clientID[i] == '-' {
			lastDash = i
			break
		}
	}
	if lastDash < 0 || lastDash == len(clientID)-1 {
		return 0, fmt.Errorf("invalid client_order_id")
	}
	return parseUintBytes(clientID[lastDash+1:])
}
