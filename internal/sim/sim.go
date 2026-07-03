package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"btester/internal/matcher"
	"btester/internal/protocol"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Config struct {
	OrderListen string
	MDListen    string
	AdminListen string
	Mode        string
	Seed        int64
	Fault       FaultConfig
}

type FaultConfig struct {
	FixedDelay             time.Duration
	RandomDelayMin         time.Duration
	RandomDelayMax         time.Duration
	RejectRatio            float64
	DropResponseRatio      float64
	DuplicateResponseRatio float64
	MarketDataGapEvery     uint64
	MarketDataDuplicateEvery uint64
	DisconnectAfterMessages uint64
}

type Exchange struct {
	cfg   Config
	reg   *protocol.Registry
	codec protocol.Codec
	rng   *rand.Rand

	mu            sync.Mutex
	books         map[string]*matcher.Book
	subs          map[*session]subscription
	systemSeq     uint64
	responseSeq   uint64
	tradeSeq      uint64
	mdSeq         uint64
	receivedQuote uint64
	receivedCancel uint64
	generatedTrades uint64
	publishedMD uint64
}

type session struct {
	conn net.Conn
	mu   sync.Mutex
}

type subscription struct {
	all         bool
	instruments map[string]struct{}
}

func New(cfg Config) (*Exchange, error) {
	if cfg.OrderListen == "" {
		cfg.OrderListen = "127.0.0.1:19001"
	}
	if cfg.MDListen == "" {
		cfg.MDListen = "127.0.0.1:19002"
	}
	if cfg.AdminListen == "" {
		cfg.AdminListen = "127.0.0.1:19090"
	}
	if cfg.Mode == "" {
		cfg.Mode = "stateful-match"
	}
	reg, err := protocol.NewRegistry()
	if err != nil {
		return nil, err
	}
	return &Exchange{
		cfg: cfg, reg: reg, codec: protocol.NewCodec(), rng: rand.New(rand.NewSource(cfg.Seed)),
		books: map[string]*matcher.Book{}, subs: map[*session]subscription{},
	}, nil
}

func (e *Exchange) Run(ctx context.Context) error {
	orderLn, err := net.Listen("tcp", e.cfg.OrderListen)
	if err != nil {
		return err
	}
	mdLn, err := net.Listen("tcp", e.cfg.MDListen)
	if err != nil {
		_ = orderLn.Close()
		return err
	}
	admin := &http.Server{Addr: e.cfg.AdminListen, Handler: e.routes()}
	errCh := make(chan error, 3)
	go acceptLoop(ctx, orderLn, errCh, e.handleOrderConn)
	go acceptLoop(ctx, mdLn, errCh, e.handleMDConn)
	go func() {
		if err := admin.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		<-ctx.Done()
		_ = orderLn.Close()
		_ = mdLn.Close()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = admin.Shutdown(shutdownCtx)
	}()
	log.Printf("exchange-simulator order=%s md=%s admin=%s mode=%s", e.cfg.OrderListen, e.cfg.MDListen, e.cfg.AdminListen, e.cfg.Mode)
	select {
	case <-ctx.Done():
		return nil
	case err := <-errCh:
		return err
	}
}

func acceptLoop(ctx context.Context, ln net.Listener, errCh chan<- error, fn func(net.Conn)) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return
			default:
				errCh <- err
				return
			}
		}
		go fn(conn)
	}
}

func (e *Exchange) handleOrderConn(conn net.Conn) {
	defer conn.Close()
	var seen uint64
	for {
		f, err := e.codec.DecodeFrame(conn)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Printf("order connection closed: %v", err)
			}
			return
		}
		seen++
		if e.cfg.Fault.DisconnectAfterMessages > 0 && seen >= e.cfg.Fault.DisconnectAfterMessages {
			return
		}
		switch f.MessageType {
		case protocol.TypeQuoteRequest:
			e.handleQuote(conn, f)
		case protocol.TypeCancelRequest:
			e.handleCancel(conn, f)
		default:
			log.Printf("unknown order frame type=%d", f.MessageType)
		}
	}
}

func (e *Exchange) handleMDConn(conn net.Conn) {
	s := &session{conn: conn}
	defer func() {
		e.mu.Lock()
		delete(e.subs, s)
		e.mu.Unlock()
		_ = conn.Close()
	}()
	for {
		f, err := e.codec.DecodeFrame(conn)
		if err != nil {
			return
		}
		if f.MessageType != protocol.TypeSubscribeRequest {
			continue
		}
		msg, err := e.reg.Unmarshal("trading.v1.SubscribeRequest", f.Payload)
		if err != nil {
			log.Printf("bad subscribe: %v", err)
			continue
		}
		instruments := map[string]struct{}{}
		for _, ins := range protocol.RepeatedStrings(msg.ProtoReflect(), "instrument_codes") {
			instruments[ins] = struct{}{}
		}
		e.mu.Lock()
	e.subs[s] = subscription{all: protocol.FieldBool(msg.ProtoReflect(), "subscribe_all"), instruments: instruments}
		e.mu.Unlock()
	}
}

func (e *Exchange) handleQuote(conn net.Conn, f protocol.Frame) {
	atomic.AddUint64(&e.receivedQuote, 1)
	msg, err := e.reg.Unmarshal("trading.v1.QuoteRequest", f.Payload)
	if err != nil {
		log.Printf("decode quote: %v", err)
		return
	}
	order := quoteToOrder(msg.ProtoReflect(), atomic.AddUint64(&e.systemSeq, 1))
	status := protoreflect.EnumNumber(1)
	reason := ""
	e.applyDelay()
	if e.cfg.Mode == "fault-injection" && e.rng.Float64() < e.cfg.Fault.RejectRatio {
		status = 2
		reason = "fault injected reject"
	}
	ack := e.newMsg("trading.v1.OrderAck")
	_ = protocol.Set(ack, "institution_code", order.InstitutionCode)
	_ = protocol.Set(ack, "client_order_id", order.ClientOrderID)
	_ = protocol.Set(ack, "system_order_id", order.SystemOrderID)
	_ = protocol.Set(ack, "instrument_code", order.InstrumentCode)
	_ = protocol.Set(ack, "status", status)
	_ = protocol.Set(ack, "reason", reason)
	_ = protocol.Set(ack, "leaves_quantity", order.Quantity)
	_ = protocol.Set(ack, "response_sequence", atomic.AddUint64(&e.responseSeq, 1))
	e.send(conn, protocol.TypeOrderAck, ack.Interface())
	if status != 1 || e.cfg.Mode == "ack-only" {
		return
	}
	var trades []matcher.Trade
	var top matcher.Top
	e.mu.Lock()
	book := e.books[order.InstrumentCode]
	if book == nil {
		book = matcher.NewBook(order.InstrumentCode)
		e.books[order.InstrumentCode] = book
	}
	trades = book.Add(order)
	top = book.Top()
	e.mu.Unlock()
	for _, tr := range trades {
		atomic.AddUint64(&e.generatedTrades, 1)
		e.sendTrade(conn, tr, order.InstrumentCode)
		e.publishMD(order.InstrumentCode, top, tr)
	}
	e.publishMD(order.InstrumentCode, top, matcher.Trade{})
}

func (e *Exchange) handleCancel(conn net.Conn, f protocol.Frame) {
	atomic.AddUint64(&e.receivedCancel, 1)
	msg, err := e.reg.Unmarshal("trading.v1.CancelRequest", f.Payload)
	if err != nil {
		log.Printf("decode cancel: %v", err)
		return
	}
	pm := msg.ProtoReflect()
	orig := protocol.FieldString(pm, "original_client_order_id")
	instrument := protocol.FieldString(pm, "instrument_code")
	status := protoreflect.EnumNumber(3)
	reason := ""
	var sysID string
	var top matcher.Top
	e.mu.Lock()
	book := e.books[instrument]
	if book == nil {
		status = 2
		reason = "instrument not found"
	} else if o, ok := book.Cancel(orig); ok {
		sysID = o.SystemOrderID
		top = book.Top()
	} else {
		status = 2
		reason = "active order not found"
	}
	e.mu.Unlock()
	ack := e.newMsg("trading.v1.CancelAck")
	_ = protocol.Set(ack, "institution_code", protocol.FieldString(pm, "header.institution_code"))
	_ = protocol.Set(ack, "client_order_id", protocol.FieldString(pm, "client_order_id"))
	_ = protocol.Set(ack, "original_client_order_id", orig)
	_ = protocol.Set(ack, "system_order_id", sysID)
	_ = protocol.Set(ack, "instrument_code", instrument)
	_ = protocol.Set(ack, "status", status)
	_ = protocol.Set(ack, "reason", reason)
	_ = protocol.Set(ack, "response_sequence", atomic.AddUint64(&e.responseSeq, 1))
	e.send(conn, protocol.TypeCancelAck, ack.Interface())
	if status == 3 {
		e.publishMD(instrument, top, matcher.Trade{})
	}
}

func quoteToOrder(msg protoreflect.Message, systemSeq uint64) *matcher.Order {
	return &matcher.Order{
		InstitutionCode: protocol.FieldString(msg, "header.institution_code"),
		TraderCode: protocol.FieldString(msg, "header.trader_code"),
		ClientOrderID: protocol.FieldString(msg, "client_order_id"),
		SystemOrderID: fmt.Sprintf("SYS%016d", systemSeq),
		InstrumentCode: protocol.FieldString(msg, "instrument_code"),
		Side: matcher.Side(protocol.FieldEnum(msg, "side")),
		Price: protocol.FieldInt64(msg, "price"),
		Quantity: protocol.FieldInt64(msg, "quantity"),
	}
}

func (e *Exchange) newMsg(name string) protoreflect.Message {
	msg, err := e.reg.NewMessage(name)
	if err != nil {
		panic(err)
	}
	return msg.ProtoReflect()
}

func (e *Exchange) sendTrade(conn net.Conn, tr matcher.Trade, instrument string) {
	for _, id := range []string{tr.BuyOrderID, tr.SellOrderID} {
		msg := e.newMsg("trading.v1.TradeResponse")
		_ = protocol.Set(msg, "client_order_id", id)
		_ = protocol.Set(msg, "instrument_code", instrument)
		_ = protocol.Set(msg, "price", tr.Price)
		_ = protocol.Set(msg, "quantity", tr.Quantity)
		_ = protocol.Set(msg, "trade_sequence", atomic.AddUint64(&e.tradeSeq, 1))
		e.send(conn, protocol.TypeTradeResponse, msg.Interface())
	}
}

func (e *Exchange) publishMD(instrument string, top matcher.Top, tr matcher.Trade) {
	seq := atomic.AddUint64(&e.mdSeq, 1)
	if e.cfg.Fault.MarketDataGapEvery > 0 && seq%e.cfg.Fault.MarketDataGapEvery == 0 {
		seq = atomic.AddUint64(&e.mdSeq, 1)
	}
	msg := e.newMsg("trading.v1.MarketDataUpdate")
	_ = protocol.Set(msg, "channel_id", uint32(1))
	_ = protocol.Set(msg, "sequence", seq)
	_ = protocol.Set(msg, "instrument_code", instrument)
	if tr.Quantity > 0 {
		_ = protocol.Set(msg, "event_type", protoreflect.EnumNumber(2))
		_ = protocol.Set(msg, "last_trade_price", tr.Price)
		_ = protocol.Set(msg, "last_trade_qty", tr.Quantity)
	} else {
		_ = protocol.Set(msg, "event_type", protoreflect.EnumNumber(1))
	}
	_ = protocol.Set(msg, "best_bid_price", top.BestBidPrice)
	_ = protocol.Set(msg, "best_bid_qty", top.BestBidQty)
	_ = protocol.Set(msg, "best_ask_price", top.BestAskPrice)
	_ = protocol.Set(msg, "best_ask_qty", top.BestAskQty)

	e.mu.Lock()
	var targets []*session
	for s, sub := range e.subs {
		if sub.all {
			targets = append(targets, s)
			continue
		}
		if _, ok := sub.instruments[instrument]; ok {
			targets = append(targets, s)
		}
	}
	e.mu.Unlock()
	for _, s := range targets {
		e.sendSession(s, protocol.TypeMarketDataUpdate, msg.Interface())
		if e.cfg.Fault.MarketDataDuplicateEvery > 0 && seq%e.cfg.Fault.MarketDataDuplicateEvery == 0 {
			e.sendSession(s, protocol.TypeMarketDataUpdate, msg.Interface())
		}
	}
	atomic.AddUint64(&e.publishedMD, uint64(len(targets)))
}

func (e *Exchange) send(conn net.Conn, typ uint16, msg proto.Message) {
	if e.cfg.Mode == "fault-injection" && e.rng.Float64() < e.cfg.Fault.DropResponseRatio {
		return
	}
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		log.Printf("marshal response: %v", err)
		return
	}
	frame, err := e.codec.EncodeFrame(protocol.Frame{MessageType: typ, Sequence: atomic.AddUint64(&e.responseSeq, 1), Payload: payload}, nil)
	if err != nil {
		log.Printf("encode response: %v", err)
		return
	}
	_, _ = conn.Write(frame)
	if e.cfg.Mode == "fault-injection" && e.rng.Float64() < e.cfg.Fault.DuplicateResponseRatio {
		_, _ = conn.Write(frame)
	}
}

func (e *Exchange) sendSession(s *session, typ uint16, msg proto.Message) {
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return
	}
	frame, err := e.codec.EncodeFrame(protocol.Frame{MessageType: typ, Sequence: atomic.AddUint64(&e.responseSeq, 1), Payload: payload}, nil)
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = s.conn.Write(frame)
}

func (e *Exchange) applyDelay() {
	if e.cfg.Fault.FixedDelay > 0 {
		time.Sleep(e.cfg.Fault.FixedDelay)
	}
	if e.cfg.Fault.RandomDelayMax > e.cfg.Fault.RandomDelayMin {
		d := e.cfg.Fault.RandomDelayMin + time.Duration(e.rng.Int63n(int64(e.cfg.Fault.RandomDelayMax-e.cfg.Fault.RandomDelayMin)))
		time.Sleep(d)
	}
}

func (e *Exchange) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, e.state())
	})
	mux.HandleFunc("/state", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, e.state())
	})
	mux.HandleFunc("/reset", func(w http.ResponseWriter, r *http.Request) {
		e.Reset()
		writeJSON(w, map[string]string{"status": "reset"})
	})
	return mux
}

func (e *Exchange) state() map[string]interface{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	activeOrders := 0
	for _, b := range e.books {
		activeOrders += len(b.OrdersByID)
	}
	return map[string]interface{}{
		"active_sessions": len(e.subs),
		"active_orders": activeOrders,
		"order_books": len(e.books),
		"received_quotes": atomic.LoadUint64(&e.receivedQuote),
		"received_cancels": atomic.LoadUint64(&e.receivedCancel),
		"generated_trades": atomic.LoadUint64(&e.generatedTrades),
		"published_marketdata": atomic.LoadUint64(&e.publishedMD),
	}
}

func (e *Exchange) Reset() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.books = map[string]*matcher.Book{}
	atomic.StoreUint64(&e.systemSeq, 0)
	atomic.StoreUint64(&e.responseSeq, 0)
	atomic.StoreUint64(&e.tradeSeq, 0)
	atomic.StoreUint64(&e.mdSeq, 0)
	atomic.StoreUint64(&e.receivedQuote, 0)
	atomic.StoreUint64(&e.receivedCancel, 0)
	atomic.StoreUint64(&e.generatedTrades, 0)
	atomic.StoreUint64(&e.publishedMD, 0)
}

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("content-type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
