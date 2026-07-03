package protocol

import (
	"bytes"
	"testing"
)

func TestFrameCodec(t *testing.T) {
	codec := NewCodec()
	raw, err := codec.EncodeFrame(Frame{MessageType: TypeQuoteRequest, Sequence: 7, Payload: []byte("abc")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	f, err := codec.DecodeFrame(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if f.MessageType != TypeQuoteRequest || f.Sequence != 7 || string(f.Payload) != "abc" {
		t.Fatalf("bad frame: %#v", f)
	}
}
