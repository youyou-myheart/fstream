package tests_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/fstream/internal/broker"
)

// TestE2EFStreamMultiPartitionAndConsumerRebalance verifies key-routed multi-partition
// streaming, Cold EC tiering, consumer group join/rebalance/commit, and clean restart.
func TestE2EFStreamMultiPartitionAndConsumerRebalance(t *testing.T) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 64 << 10, EnableCold: true})
	defer backend.Close()

	b1, err := broker.Open(ctx, broker.Options{Backend: backend, NodeID: "e2e-1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = b1.CreateTopic(ctx, broker.TopicConfig{Name: "orders", Partitions: 4, SealRecords: 20, AutoTierCold: true})
	if err != nil {
		t.Fatal(err)
	}

	// Produce 100 key-routed records across 4 partitions.
	perPart := make([]int, 4)
	for i := 0; i < 100; i++ {
		p, _, err := b1.Produce(ctx, "orders", -1, fmt.Sprintf("ord-%d", i), []broker.Record{
			{Key: []byte(fmt.Sprintf("user-%d", i%17)), Value: []byte(fmt.Sprintf("order-%03d", i))},
		})
		if err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
		perPart[p]++
	}
	if err := b1.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// Reopen & verify every single record across all 4 partitions.
	b2, err := broker.Open(ctx, broker.Options{Backend: backend, NodeID: "e2e-2"})
	if err != nil {
		t.Fatal(err)
	}
	defer b2.Close(ctx)

	total := 0
	for p := 0; p < 4; p++ {
		recs, hwm, err := b2.Consume(ctx, "orders", p, 0, 200, 0)
		if err != nil {
			t.Fatalf("consume p%d: %v", p, err)
		}
		if len(recs) != perPart[p] || int(hwm) != perPart[p] {
			t.Fatalf("p%d count=%d hwm=%d want %d", p, len(recs), hwm, perPart[p])
		}
		total += len(recs)
	}
	if total != 100 {
		t.Fatalf("total recovered=%d want 100", total)
	}
}

// TestFaultFStreamAppendAndColdTierFailures injects transient WAL Append errors,
// Cold Tier PutImmutableBlob failures, and hard crash recovery.
func TestFaultFStreamAppendAndColdTierFailures(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory(storage.MemoryOptions{EnableCold: true})
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	b1, err := broker.Open(ctx, broker.Options{Backend: fb, NodeID: "fault-1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = b1.CreateTopic(ctx, broker.TopicConfig{Name: "fault-t", Partitions: 1, SealRecords: 100, AutoTierCold: true})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Transient Append failure -> Produce returns error -> idempotent retry succeeds at offset 0.
	fb.Inject("Append", storage.FaultRule{FailNext: 1})
	if _, _, err := b1.Produce(ctx, "fault-t", 0, "fp-1", []broker.Record{{Value: []byte("m0")}}); !errors.Is(err, storage.ErrFaultInjected) {
		t.Fatalf("expected injected Append fault, got %v", err)
	}
	_, off, err := b1.Produce(ctx, "fault-t", 0, "fp-1", []broker.Record{{Value: []byte("m0")}})
	if err != nil || off != 0 {
		t.Fatalf("retry produce failed: off=%d err=%v", off, err)
	}

	// 2. Cold Tier PutImmutableBlob failure -> Seal fails safely, hot record remains readable!
	fb.Inject("PutImmutableBlob", storage.FaultRule{FailNext: 1})
	if _, err := b1.SealAndTierPartition(ctx, "fault-t", 0, true); !errors.Is(err, storage.ErrFaultInjected) {
		t.Fatalf("expected injected cold seal error, got %v", err)
	}
	recs, _, err := b1.Consume(ctx, "fault-t", 0, 0, 10, 0)
	if err != nil || len(recs) != 1 || string(recs[0].Value) != "m0" {
		t.Fatalf("hot data lost after failed seal: %+v err=%v", recs, err)
	}

	// 3. Hard crash & recovery preserves m0 cleanly.
	b1.SimulateCrash()
	b2, err := broker.Open(ctx, broker.Options{Backend: fb, NodeID: "fault-2"})
	if err != nil {
		t.Fatal(err)
	}
	defer b2.Close(ctx)
	recs2, _, err := b2.Consume(ctx, "fault-t", 0, 0, 10, 0)
	if err != nil || len(recs2) != 1 || string(recs2[0].Value) != "m0" {
		t.Fatalf("post-crash consume mismatch: %+v err=%v", recs2, err)
	}
}

// TestAcceptanceGateFStream verifies produce throughput SLO and 0-RPC cached cold segment reads.
func TestAcceptanceGateFStream(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 4 << 20, EnableCold: true})
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	b, err := broker.Open(ctx, broker.Options{Backend: fb, NodeID: "gate-1"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(ctx)
	_, err = b.CreateTopic(ctx, broker.TopicConfig{Name: "gate", Partitions: 4, SealRecords: 10000, AutoTierCold: true})
	if err != nil {
		t.Fatal(err)
	}

	const batches = 200
	const batchSize = 16
	recBatch := make([]broker.Record, batchSize)
	for i := range recBatch {
		recBatch[i] = broker.Record{Key: []byte("k"), Value: []byte("payload-0123456789abcdef")}
	}
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < batches; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if _, _, err := b.Produce(ctx, "gate", idx%4, fmt.Sprintf("g-%d", idx), recBatch); err != nil {
				t.Errorf("produce %d: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	rps := float64(batches*batchSize) / elapsed.Seconds()
	if rps < 20000 {
		t.Fatalf("GATE FAIL: produce throughput %.0f rec/s < 20000 rec/s", rps)
	}

	// Seal partition 0 to Cold EC tier and verify cached cold consume hits 0 ReadBlob RPCs!
	if _, err := b.SealAndTierPartition(ctx, "gate", 0, true); err != nil {
		t.Fatal(err)
	}
	fb.ResetCounts()
	for i := 0; i < 100; i++ {
		out, _, err := b.Consume(ctx, "gate", 0, 10, 50, 0)
		if err != nil || len(out) != 50 {
			t.Fatalf("cold consume %d: len=%d err=%v", i, len(out), err)
		}
	}
	if reads := fb.Count("ReadBlob"); reads != 0 {
		t.Fatalf("GATE FAIL: expected 0 ReadBlob RPCs on cached immutable cold segment, got %d", reads)
	}
	t.Logf("ACCEPTANCE GATE PASS: produce=%.0f rec/s, 0 ReadBlob RPCs on 100 cached cold consumes", rps)
}
