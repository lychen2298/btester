package perf

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"btester/internal/protocol"
	"btester/internal/transport"

	"google.golang.org/protobuf/encoding/protowire"
)

// RunQuoteSink is an HTTP acceptance fixture. One POST contains a frame batch
// and the response body contains the corresponding ACK frame batch.
func RunQuoteSink(ctx context.Context, endpoint string, batchMessages, socketBufferBytes int) error {
	address, path, err := transport.ServerEndpoint(endpoint, transport.OrderBatchPath)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		handleQuoteSinkHTTP(w, r, batchMessages)
	})
	return serveProbeHTTP(ctx, &http.Server{Addr: address, Handler: mux})
}

func handleQuoteSinkHTTP(w http.ResponseWriter, r *http.Request, batchMessages int) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	defer r.Body.Close()
	codec := protocol.NewCodec()
	payload := make([]byte, 0, 512)
	responses := make([]byte, 0, batchMessages*96)
	for {
		frame, err := codec.DecodeFrameInto(r.Body, payload)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				http.Error(w, "invalid frame batch", http.StatusBadRequest)
				return
			}
			break
		}
		payload = frame.Payload
		if frame.MessageType != protocol.TypeQuoteRequest {
			continue
		}
		clientID, err := decodeQuoteClientID(frame.Payload)
		if err != nil {
			continue
		}
		responses = appendAckFrame(responses, clientID, frame.Sequence)
	}
	w.Header().Set("content-type", transport.FramesContentType)
	w.Header().Set("content-length", fmt.Sprint(len(responses)))
	_, _ = w.Write(responses)
}

// RunMarketDataSource streams framed market data in an HTTP response. Aggregate
// target TPS is divided by the expected number of subscription requests.
func RunMarketDataSource(ctx context.Context, endpoint string, targetTPS int64, expectedConnections, batchMessages, socketBufferBytes int) error {
	address, path, err := transport.ServerEndpoint(endpoint, transport.MarketDataPath)
	if err != nil {
		return err
	}
	if expectedConnections <= 0 {
		expectedConnections = 1
	}
	perConnectionTarget := (targetTPS + int64(expectedConnections) - 1) / int64(expectedConnections)
	var connectionID atomic.Uint32
	mux := http.NewServeMux()
	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		handleMarketDataSourceHTTP(ctx, w, r, connectionID.Add(1), perConnectionTarget, batchMessages)
	})
	return serveProbeHTTP(ctx, &http.Server{Addr: address, Handler: mux})
}

func handleMarketDataSourceHTTP(ctx context.Context, w http.ResponseWriter, r *http.Request, channel uint32, targetTPS int64, batchMessages int) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if _, err := io.Copy(io.Discard, r.Body); err != nil {
		http.Error(w, "read subscription", http.StatusBadRequest)
		return
	}
	_ = r.Body.Close()
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("content-type", transport.FramesContentType)
	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	batch := make([]byte, 0, batchMessages*96)
	var sequence uint64
	var interval time.Duration
	if targetTPS > 0 {
		interval = time.Duration(float64(time.Second) * float64(batchMessages) / float64(targetTPS))
	}
	nextBatch := time.Now()
	for ctx.Err() == nil && r.Context().Err() == nil {
		batch = batch[:0]
		for i := 0; i < batchMessages; i++ {
			sequence++
			batch = appendMarketDataFrame(batch, channel, sequence)
		}
		if _, err := w.Write(batch); err != nil {
			return
		}
		flusher.Flush()
		if interval > 0 {
			nextBatch = nextBatch.Add(interval)
			if delay := time.Until(nextBatch); delay > 0 {
				if waitContext(ctx, delay) != nil {
					return
				}
			} else if delay < -time.Second {
				nextBatch = time.Now()
			}
		}
	}
}

func serveProbeHTTP(ctx context.Context, server *http.Server) error {
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func decodeQuoteClientID(payload []byte) ([]byte, error) {
	for len(payload) > 0 {
		num, typ, n := protowire.ConsumeTag(payload)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		payload = payload[n:]
		if num == 5 && typ == protowire.BytesType {
			value, n := protowire.ConsumeBytes(payload)
			if n < 0 {
				return nil, protowire.ParseError(n)
			}
			return value, nil
		}
		n = protowire.ConsumeFieldValue(num, typ, payload)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		payload = payload[n:]
	}
	return nil, fmt.Errorf("quote missing client_order_id")
}

func appendAckFrame(dst, clientID []byte, sequence uint64) []byte {
	frameStart := len(dst)
	dst = append(dst, make([]byte, protocol.HeaderLen)...)
	payloadStart := len(dst)
	dst = protowire.AppendTag(dst, 2, protowire.BytesType)
	dst = protowire.AppendBytes(dst, clientID)
	dst = protowire.AppendTag(dst, 5, protowire.VarintType)
	dst = protowire.AppendVarint(dst, 1)
	binary.BigEndian.PutUint32(dst[frameStart:frameStart+4], uint32(len(dst)-payloadStart))
	binary.BigEndian.PutUint16(dst[frameStart+4:frameStart+6], protocol.TypeOrderAck)
	binary.BigEndian.PutUint64(dst[frameStart+6:frameStart+14], sequence)
	return dst
}

func appendMarketDataFrame(dst []byte, channel uint32, sequence uint64) []byte {
	frameStart := len(dst)
	dst = append(dst, make([]byte, protocol.HeaderLen)...)
	payloadStart := len(dst)
	dst = protowire.AppendTag(dst, 1, protowire.VarintType)
	dst = protowire.AppendVarint(dst, uint64(channel))
	dst = protowire.AppendTag(dst, 2, protowire.VarintType)
	dst = protowire.AppendVarint(dst, sequence)
	dst = appendString(dst, 3, "BOND0001")
	dst = protowire.AppendTag(dst, 4, protowire.VarintType)
	dst = protowire.AppendVarint(dst, 1)
	dst = protowire.AppendTag(dst, 5, protowire.VarintType)
	dst = protowire.AppendVarint(dst, 99999)
	dst = protowire.AppendTag(dst, 6, protowire.VarintType)
	dst = protowire.AppendVarint(dst, 1000)
	dst = protowire.AppendTag(dst, 7, protowire.VarintType)
	dst = protowire.AppendVarint(dst, 100001)
	dst = protowire.AppendTag(dst, 8, protowire.VarintType)
	dst = protowire.AppendVarint(dst, 2000)
	binary.BigEndian.PutUint32(dst[frameStart:frameStart+4], uint32(len(dst)-payloadStart))
	binary.BigEndian.PutUint16(dst[frameStart+4:frameStart+6], protocol.TypeMarketDataUpdate)
	binary.BigEndian.PutUint64(dst[frameStart+6:frameStart+14], sequence)
	return dst
}
