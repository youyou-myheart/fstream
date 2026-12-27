package broker

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func BenchmarkFST2SparseIndexRangeRead(b *testing.B) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	recs := make([]Record, 512)
	for i := range recs {
		recs[i] = Record{
			Offset:      uint64(i),
			TimestampMS: 1700000000000 + int64(i*10),
			Key:         []byte(fmt.Sprintf("k-%d", i)),
			Value:       bytes.Repeat([]byte("fstore-ec-log-payload-"), 12),
		}
	}
	raw := EncodeSegmentIndexed(recs, 64)
	seq, err := mem.PutImmutableBlob(ctx, storage.TierCold, "fst2-bench", "fst2-bench", raw)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, ok, err := ReadSegmentRange(ctx, mem, storage.TierCold, seq, uint64(len(raw)), 400, 16)
		if err != nil || !ok || len(got) != 16 {
			b.Fatalf("range read failed: len=%d ok=%v err=%v", len(got), ok, err)
		}
	}
}
