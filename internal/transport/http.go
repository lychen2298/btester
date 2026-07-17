package transport

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	OrderBatchPath      = "/v1/quotes:batch"
	MarketDataPath      = "/v1/marketdata:subscribe"
	FramesContentType   = "application/x-btester-frames"
	ProtobufContentType = "application/x-protobuf"
)

// EndpointURL accepts either a complete HTTP URL or the historical host:port form.
func EndpointURL(raw, defaultPath string) (string, error) {
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return "", fmt.Errorf("invalid HTTP endpoint %q", raw)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("unsupported HTTP scheme %q", parsed.Scheme)
	}
	if parsed.Path == "" || parsed.Path == "/" {
		parsed.Path = defaultPath
	}
	return parsed.String(), nil
}

func ServerEndpoint(raw, defaultPath string) (address, path string, err error) {
	endpoint, err := EndpointURL(raw, defaultPath)
	if err != nil {
		return "", "", err
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return "", "", err
	}
	if parsed.Scheme != "http" {
		return "", "", fmt.Errorf("local server endpoint must use http, got %q", parsed.Scheme)
	}
	return parsed.Host, parsed.Path, nil
}

// NewClient creates an HTTP/1.1 keep-alive client with one connection pool per worker.
func NewClient(socketBufferBytes int) *http.Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          1,
		MaxIdleConnsPerHost:   1,
		MaxConnsPerHost:       1,
		IdleConnTimeout:       90 * time.Second,
		DisableCompression:    true,
		ForceAttemptHTTP2:     false,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		if tcp, ok := conn.(*net.TCPConn); ok && socketBufferBytes > 0 {
			_ = tcp.SetReadBuffer(socketBufferBytes)
			_ = tcp.SetWriteBuffer(socketBufferBytes)
		}
		return conn, nil
	}
	return &http.Client{Transport: tr}
}

func CloseIdleConnections(client *http.Client) {
	if client != nil {
		client.CloseIdleConnections()
	}
}
