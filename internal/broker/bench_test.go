package broker_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/fstream/internal/broker"
)

func BenchmarkFStreamProduceBatch(b *testing.B) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 4 << 20, EnableCold: true})
	defer backend.Close()
	brk, err := broker.Open(ctx, broker.Options{Backend: backend, NodeID: "bench-b1"})
	if err != nil {
		b.Fatal(err)
	}
	defer brk.Close(ctx)
	_, err = brk.CreateTopic(ctx, broker.TopicConfig{Name: "bench", Partitions: 4, SealRecords: 50000, AutoTierCold: true})
	if err != nil {
		b.Fatal(err)
	}
	batch := make([]broker.Record, 16)
	for i := range batch {
		batch[i] = broker.Record{Key: []byte("k"), Value: make([]byte, 256)}
	}
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			if _, _, err := brk.Produce(ctx, "bench", int(n%4), fmt.Sprintf("p-%d", n), batch); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkFStreamConsumeColdSegment(b *testing.B) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 4 << 20, EnableCold: true})
	defer backend.Close()
	brk, err := broker.Open(ctx, broker.Options{Backend: backend, NodeID: "bench-b2"})
	if err != nil {
		b.Fatal(err)
	}
	defer brk.Close(ctx)
	_, _ = brk.CreateTopic(ctx, broker.TopicConfig{Name: "cold", Partitions: 1, SealRecords: 10000, AutoTierCold: true})
	recs := make([]broker.Record, 500)
	for i := range recs {
		recs[i] = broker.Record{Key: []byte("k"), Value: []byte(fmt.Sprintf("payload-record-%05d-abcdefghij", i))}
	}
	_, _, err = brk.Produce(ctx, "cold", 0, "seed", recs)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := brk.SealAndTierPartition(ctx, "cold", 0, true); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, _, err := brk.Consume(ctx, "cold", 0, 200, 50, 0)
		if err != nil || len(out) != 50 {
			b.Fatalf("consume got %d err=%v", len(out), err)
		}
	}
}
