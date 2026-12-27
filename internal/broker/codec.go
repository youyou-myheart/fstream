package broker

import (
	"encoding/binary"
	"errors"
)

const segMagic = "FST1"

var ErrCorruptSegment = errors.New("fstream: corrupt FST1 binary segment")

// EncodeRecordsBinary serializes a slice of Records into the zero-reflection FST1
// binary format (no JSON/base64 overhead).
func EncodeRecordsBinary(recs []Record) []byte {
	size := 4 + 4
	for _, r := range recs {
		size += 8 + 8 + 4 + len(r.Key) + 4 + len(r.Value) + 2
		for k, v := range r.Headers {
			size += 2 + len(k) + 2 + len(v)
		}
	}
	buf := make([]byte, size)
	copy(buf[:4], segMagic)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(recs)))
	off := 8
	for _, r := range recs {
		binary.LittleEndian.PutUint64(buf[off:], r.Offset)
		off += 8
		binary.LittleEndian.PutUint64(buf[off:], uint64(r.TimestampMS))
		off += 8
		binary.LittleEndian.PutUint32(buf[off:], uint32(len(r.Key)))
		off += 4
		off += copy(buf[off:], r.Key)
		binary.LittleEndian.PutUint32(buf[off:], uint32(len(r.Value)))
		off += 4
		off += copy(buf[off:], r.Value)
		binary.LittleEndian.PutUint16(buf[off:], uint16(len(r.Headers)))
		off += 2
		for k, v := range r.Headers {
			binary.LittleEndian.PutUint16(buf[off:], uint16(len(k)))
			off += 2
			off += copy(buf[off:], k)
			binary.LittleEndian.PutUint16(buf[off:], uint16(len(v)))
			off += 2
			off += copy(buf[off:], v)
		}
	}
	return buf
}

// DecodeRecordsBinary decodes an FST1 binary segment blob back into Records.
func DecodeRecordsBinary(data []byte) ([]Record, error) {
	if len(data) < 8 || string(data[:4]) != segMagic {
		return nil, ErrCorruptSegment
	}
	n := int(binary.LittleEndian.Uint32(data[4:8]))
	if n < 0 || n > 1<<24 {
		return nil, ErrCorruptSegment
	}
	recs := make([]Record, n)
	off := 8
	for i := 0; i < n; i++ {
		if off+20 > len(data) {
			return nil, ErrCorruptSegment
		}
		recOff := binary.LittleEndian.Uint64(data[off:])
		off += 8
		ts := int64(binary.LittleEndian.Uint64(data[off:]))
		off += 8
		kLen := int(binary.LittleEndian.Uint32(data[off:]))
		off += 4
		if off+kLen+4 > len(data) {
			return nil, ErrCorruptSegment
		}
		var key []byte
		if kLen > 0 {
			key = data[off : off+kLen]
		}
		off += kLen
		vLen := int(binary.LittleEndian.Uint32(data[off:]))
		off += 4
		if off+vLen+2 > len(data) {
			return nil, ErrCorruptSegment
		}
		var val []byte
		if vLen > 0 {
			val = data[off : off+vLen]
		}
		off += vLen
		hCount := int(binary.LittleEndian.Uint16(data[off:]))
		off += 2
		var hdrs map[string]string
		if hCount > 0 {
			hdrs = make(map[string]string, hCount)
			for j := 0; j < hCount; j++ {
				if off+2 > len(data) {
					return nil, ErrCorruptSegment
				}
				hkLen := int(binary.LittleEndian.Uint16(data[off:]))
				off += 2
				if off+hkLen+2 > len(data) {
					return nil, ErrCorruptSegment
				}
				hk := string(data[off : off+hkLen])
				off += hkLen
				hvLen := int(binary.LittleEndian.Uint16(data[off:]))
				off += 2
				if off+hvLen > len(data) {
					return nil, ErrCorruptSegment
				}
				hv := string(data[off : off+hvLen])
				off += hvLen
				hdrs[hk] = hv
			}
		}
		recs[i] = Record{Offset: recOff, TimestampMS: ts, Key: key, Value: val, Headers: hdrs}
	}
	return recs, nil
}
