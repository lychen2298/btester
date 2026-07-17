package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
)

const HeaderLen = 14

// Frame is the message envelope used inside HTTP batch and streaming bodies.
// Payload is the serialized protobuf business message.
type Frame struct {
	MessageType uint16
	Sequence    uint64
	Payload     []byte
}

type Codec struct {
	MaxPayload int
}

func NewCodec() Codec {
	return Codec{MaxPayload: 64 << 20}
}

// EncodeFrame writes a fixed 14-byte big-endian header followed by payload:
// payload length(4) + message type(2) + frame sequence(8) + protobuf payload.
func (c Codec) EncodeFrame(frame Frame, dst []byte) ([]byte, error) {
	if len(frame.Payload) > c.MaxPayload {
		return nil, fmt.Errorf("payload too large: %d > %d", len(frame.Payload), c.MaxPayload)
	}
	need := HeaderLen + len(frame.Payload)
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	binary.BigEndian.PutUint32(dst[0:4], uint32(len(frame.Payload)))
	binary.BigEndian.PutUint16(dst[4:6], frame.MessageType)
	binary.BigEndian.PutUint64(dst[6:14], frame.Sequence)
	copy(dst[14:], frame.Payload)
	return dst, nil
}

// DecodeFrame reads exactly one framed protobuf payload from the stream.
func (c Codec) DecodeFrame(r io.Reader) (Frame, error) {
	return c.DecodeFrameInto(r, nil)
}

// DecodeFrameInto reuses payload when capacity permits. Performance readers
// keep one payload buffer per HTTP response stream to avoid one allocation per frame.
func (c Codec) DecodeFrameInto(r io.Reader, payload []byte) (Frame, error) {
	var header [HeaderLen]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Frame{}, err
	}
	payloadLen := int(binary.BigEndian.Uint32(header[0:4]))
	if payloadLen > c.MaxPayload {
		return Frame{}, fmt.Errorf("payload too large: %d > %d", payloadLen, c.MaxPayload)
	}
	if cap(payload) < payloadLen {
		payload = make([]byte, payloadLen)
	} else {
		payload = payload[:payloadLen]
	}
	if _, err := io.ReadFull(r, payload); err != nil {
		return Frame{}, err
	}
	return Frame{
		MessageType: binary.BigEndian.Uint16(header[4:6]),
		Sequence:    binary.BigEndian.Uint64(header[6:14]),
		Payload:     payload,
	}, nil
}
