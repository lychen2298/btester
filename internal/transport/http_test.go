package transport

import "testing"

func TestEndpointURL(t *testing.T) {
	tests := []struct {
		raw  string
		path string
		want string
	}{
		{"127.0.0.1:19001", OrderBatchPath, "http://127.0.0.1:19001/v1/quotes:batch"},
		{"http://example.test:8080/custom", OrderBatchPath, "http://example.test:8080/custom"},
		{"https://example.test", MarketDataPath, "https://example.test/v1/marketdata:subscribe"},
	}
	for _, test := range tests {
		got, err := EndpointURL(test.raw, test.path)
		if err != nil {
			t.Fatalf("EndpointURL(%q): %v", test.raw, err)
		}
		if got != test.want {
			t.Fatalf("EndpointURL(%q)=%q, want %q", test.raw, got, test.want)
		}
	}
}

func TestServerEndpointRejectsHTTPS(t *testing.T) {
	if _, _, err := ServerEndpoint("https://example.test/v1/quotes:batch", OrderBatchPath); err == nil {
		t.Fatal("expected HTTPS listen endpoint to be rejected")
	}
}
