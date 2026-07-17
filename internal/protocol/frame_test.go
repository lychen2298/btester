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

func TestDecodeFrameIntoReusesPayload(t *testing.T) {
	codec := NewCodec()
	encoded, err := codec.EncodeFrame(Frame{MessageType: 1, Sequence: 2, Payload: []byte("payload")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 0, 64)
	frame, err := codec.DecodeFrameInto(bytes.NewReader(encoded), buffer)
	if err != nil {
		t.Fatal(err)
	}
	if string(frame.Payload) != "payload" || cap(frame.Payload) != cap(buffer) {
		t.Fatalf("payload was not decoded into reusable buffer")
	}
}
