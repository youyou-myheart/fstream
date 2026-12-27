package broker

import (
	"bytes"
	"compress/flate"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"sort"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

const (
	segMagic   = "FST1"
	segMagicV2 = "FST2"
)

var ErrCorruptSegment = errors.New("fstream: corrupt binary segment")

// EncodeRecordsBinary serializes a slice of Records into the zero-reflection FST1
// binary format (no JSON/base64 overhead), used on the RSM WAL produce hot path.
func EncodeRecordsBinary(recs []Record) []byte {
	size := 4 + 4
	for _, r := range recs {
		size += 8 + 8 + 8 + 4 + len(r.Key) + 4 + len(r.Value) + 2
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
		binary.LittleEndian.PutUint64(buf[off:], uint64(r.DeliverAtMS))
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
		if off+28 > len(data) {
			return nil, ErrCorruptSegment
		}
		recOff := binary.LittleEndian.Uint64(data[off:])
		off += 8
		ts := int64(binary.LittleEndian.Uint64(data[off:]))
		off += 8
		deliverAt := int64(binary.LittleEndian.Uint64(data[off:]))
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
		recs[i] = Record{Offset: recOff, TimestampMS: ts, DeliverAtMS: deliverAt, Key: key, Value: val, Headers: hdrs}
	}
	return recs, nil
}

// SparseBlockIndex describes one compressed record block inside an FST2 Cold Segment Blob.
type SparseBlockIndex struct {
	FirstOffset uint64
	LastOffset  uint64
	MinTS       int64
	MaxTS       int64
	ByteOffset  uint32
	ByteLength  uint32
}

const sparseIndexEntrySize = 8 + 8 + 8 + 8 + 4 + 4 // 40 bytes

func flateCompress(raw []byte) []byte {
	var buf bytes.Buffer
	w, _ := flate.NewWriter(&buf, flate.BestSpeed)
	_, _ = w.Write(raw)
	_ = w.Close()
	return buf.Bytes()
}

func flateDecompress(comp []byte) ([]byte, error) {
	r := flate.NewReader(bytes.NewReader(comp))
	defer r.Close()
	return io.ReadAll(r)
}

// EncodeSegmentIndexed packs Records into compressed FST2 blocks with a trailing
// Sparse Offset+Timestamp Index so cold consumers can Range-Read only the needed block(s).
// Layout: "FST2"(4B) | [compressed block bytes]... | [blockCount(4B) + SparseBlockIndex*N] | indexOffset(4B) | "FST2"(4B)
func EncodeSegmentIndexed(recs []Record, blockRecords int) []byte {
	if blockRecords <= 0 {
		blockRecords = 64
	}
	var out bytes.Buffer
	out.WriteString(segMagicV2)

	var index []SparseBlockIndex
	for start := 0; start < len(recs); start += blockRecords {
		end := start + blockRecords
		if end > len(recs) {
			end = len(recs)
		}
		chunk := recs[start:end]
		raw := EncodeRecordsBinary(chunk)
		comp := flateCompress(raw)

		minTS, maxTS := chunk[0].TimestampMS, chunk[0].TimestampMS
		for _, r := range chunk[1:] {
			if r.TimestampMS < minTS {
				minTS = r.TimestampMS
			}
			if r.TimestampMS > maxTS {
				maxTS = r.TimestampMS
			}
		}
		idxEntry := SparseBlockIndex{
			FirstOffset: chunk[0].Offset,
			LastOffset:  chunk[len(chunk)-1].Offset,
			MinTS:       minTS,
			MaxTS:       maxTS,
			ByteOffset:  uint32(out.Len()),
			ByteLength:  uint32(len(comp)),
		}
		out.Write(comp)
		index = append(index, idxEntry)
	}

	indexOff := uint32(out.Len())
	var scratch [40]byte
	binary.LittleEndian.PutUint32(scratch[:4], uint32(len(index)))
	out.Write(scratch[:4])
	for _, ie := range index {
		binary.LittleEndian.PutUint64(scratch[0:8], ie.FirstOffset)
		binary.LittleEndian.PutUint64(scratch[8:16], ie.LastOffset)
		binary.LittleEndian.PutUint64(scratch[16:24], uint64(ie.MinTS))
		binary.LittleEndian.PutUint64(scratch[24:32], uint64(ie.MaxTS))
		binary.LittleEndian.PutUint32(scratch[32:36], ie.ByteOffset)
		binary.LittleEndian.PutUint32(scratch[36:40], ie.ByteLength)
		out.Write(scratch[:40])
	}
	binary.LittleEndian.PutUint32(scratch[:4], indexOff)
	out.Write(scratch[:4])
	out.WriteString(segMagicV2)
	return out.Bytes()
}

func parseSparseIndex(idxBytes []byte) ([]SparseBlockIndex, error) {
	if len(idxBytes) < 4 {
		return nil, ErrCorruptSegment
	}
	n := int(binary.LittleEndian.Uint32(idxBytes[:4]))
	if len(idxBytes) < 4+n*sparseIndexEntrySize {
		return nil, ErrCorruptSegment
	}
	out := make([]SparseBlockIndex, n)
	off := 4
	for i := 0; i < n; i++ {
		out[i] = SparseBlockIndex{
			FirstOffset: binary.LittleEndian.Uint64(idxBytes[off : off+8]),
			LastOffset:  binary.LittleEndian.Uint64(idxBytes[off+8 : off+16]),
			MinTS:       int64(binary.LittleEndian.Uint64(idxBytes[off+16 : off+24])),
			MaxTS:       int64(binary.LittleEndian.Uint64(idxBytes[off+24 : off+32])),
			ByteOffset:  binary.LittleEndian.Uint32(idxBytes[off+32 : off+36]),
			ByteLength:  binary.LittleEndian.Uint32(idxBytes[off+36 : off+40]),
		}
		off += sparseIndexEntrySize
	}
	return out, nil
}

// DecodeSegmentIndexed decodes an entire FST2 compressed indexed segment into Records.
func DecodeSegmentIndexed(data []byte) ([]Record, error) {
	if len(data) < 12 || string(data[:4]) != segMagicV2 || string(data[len(data)-4:]) != segMagicV2 {
		return nil, ErrCorruptSegment
	}
	indexOff := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
	if int(indexOff) < 4 || int(indexOff) >= len(data)-8 {
		return nil, ErrCorruptSegment
	}
	index, err := parseSparseIndex(data[indexOff : len(data)-8])
	if err != nil {
		return nil, err
	}
	var all []Record
	for _, ie := range index {
		end := uint64(ie.ByteOffset) + uint64(ie.ByteLength)
		if end > uint64(indexOff) {
			return nil, ErrCorruptSegment
		}
		raw, err := flateDecompress(data[ie.ByteOffset:end])
		if err != nil {
			return nil, err
		}
		chunk, err := DecodeRecordsBinary(raw)
		if err != nil {
			return nil, err
		}
		all = append(all, chunk...)
	}
	return all, nil
}

// ReadSegmentRange uses the FST2 trailing Sparse Index to Range-Read only the compressed
// block(s) overlapping [targetOffset, ...), avoiding full-blob reads for large cold segments.
func ReadSegmentRange(ctx context.Context, backend storage.Backend, tier storage.Tier, seqID, blobLen, targetOffset uint64, limit int) ([]Record, bool, error) {
	if blobLen < 16 {
		return nil, false, nil
	}
	footer, err := backend.ReadBlobRange(ctx, tier, seqID, blobLen-8, 8)
	if err != nil || len(footer) != 8 || string(footer[4:8]) != segMagicV2 {
		return nil, false, err
	}
	indexOff := uint64(binary.LittleEndian.Uint32(footer[0:4]))
	if indexOff < 4 || indexOff >= blobLen-8 {
		return nil, false, ErrCorruptSegment
	}
	idxBytes, err := backend.ReadBlobRange(ctx, tier, seqID, indexOff, (blobLen-8)-indexOff)
	if err != nil {
		return nil, false, err
	}
	index, err := parseSparseIndex(idxBytes)
	if err != nil {
		return nil, false, err
	}
	startBlk := sort.Search(len(index), func(i int) bool { return index[i].LastOffset >= targetOffset })
	if startBlk >= len(index) {
		return nil, true, nil
	}
	var out []Record
	for i := startBlk; i < len(index) && len(out) < limit; i++ {
		ie := index[i]
		comp, err := backend.ReadBlobRange(ctx, tier, seqID, uint64(ie.ByteOffset), uint64(ie.ByteLength))
		if err != nil {
			return nil, false, err
		}
		raw, err := flateDecompress(comp)
		if err != nil {
			return nil, false, err
		}
		chunk, err := DecodeRecordsBinary(raw)
		if err != nil {
			return nil, false, err
		}
		pos := sort.Search(len(chunk), func(k int) bool { return chunk[k].Offset >= targetOffset })
		for ; pos < len(chunk) && len(out) < limit; pos++ {
			out = append(out, chunk[pos])
		}
	}
	return out, true, nil
}
