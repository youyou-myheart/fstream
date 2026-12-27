package broker_test

import (
	"bytes"
	"testing"

	"github.com/youyou-myheart/fstream/internal/broker"
)

func TestBinaryFST1CodecUnit(t *testing.T) {
	in := []broker.Record{
		{Offset: 0, TimestampMS: 1001, Key: []byte("k0"), Value: []byte("hello"), Headers: map[string]string{"trace": "t1"}},
		{Offset: 1, TimestampMS: 1002, Key: nil, Value: []byte{0x00, 0x01, 0xff}},
	}
	raw := broker.EncodeRecordsBinary(in)
	out, err := broker.DecodeRecordsBinary(raw)
	if err != nil {
		t.Fatalf("DecodeRecordsBinary: %v", err)
	}
	if len(out) != 2 || out[0].Headers["trace"] != "t1" || !bytes.Equal(out[1].Value, []byte{0x00, 0x01, 0xff}) {
		t.Fatalf("mismatch: %+v", out)
	}

	// Corrupt magic & truncated buffer rejection.
	if _, err := broker.DecodeRecordsBinary([]byte("BAD!")); err != broker.ErrCorruptSegment {
		t.Fatalf("expected ErrCorruptSegment, got %v", err)
	}
	if _, err := broker.DecodeRecordsBinary(raw[:len(raw)-3]); err != broker.ErrCorruptSegment {
		t.Fatalf("expected ErrCorruptSegment on truncation, got %v", err)
	}
}
