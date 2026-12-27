package broker_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/fstream/internal/broker"
)

func TestFStreamProduceConsumeTieringConsumerGroupAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 8192, EnableCold: true})
	defer backend.Close()

	b1, err := broker.Open(ctx, broker.Options{Backend: backend, NodeID: "b1", Address: "127.0.0.1:9201"})
	if err != nil {
		t.Fatalf("Open b1: %v", err)
	}

	_, err = b1.CreateTopic(ctx, broker.TopicConfig{
		Name:         "ai-events",
		Partitions:   4,
		SealRecords:  10,
		AutoTierCold: true,
	})
	if err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	// Produce 15 records into partition 0 (triggers auto-seal + Cold EC tiering at 10, leaving 5 hot!).
	for i := 0; i < 15; i++ {
		_, off, err := b1.Produce(ctx, "ai-events", 0, fmt.Sprintf("prod-%d", i), []broker.Record{
			{Key: []byte("k0"), Value: []byte(fmt.Sprintf("msg-%02d", i))},
		})
		if err != nil {
			t.Fatalf("Produce %d: %v", i, err)
		}
		if off != uint64(i) {
			t.Fatalf("expected offset %d got %d", i, off)
		}
	}

	// Consume across Cold EC Segment [0..9] + Hot tail [10..14] seamlessly!
	recs, hwm, err := b1.Consume(ctx, "ai-events", 0, 0, 20, 0)
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if len(recs) != 15 || hwm != 15 {
		t.Fatalf("expected 15 records hwm=15 got %d hwm=%d", len(recs), hwm)
	}
	for i, r := range recs {
		if r.Offset != uint64(i) || string(r.Value) != fmt.Sprintf("msg-%02d", i) {
			t.Fatalf("record %d mismatch: %+v", i, r)
		}
	}

	// Test Long-Poll tailing consume.
	done := make(chan []broker.Record, 1)
	go func() {
		tail, _, err := b1.Consume(ctx, "ai-events", 0, 15, 5, 2*time.Second)
		if err == nil {
			done <- tail
		}
	}()
	time.Sleep(40 * time.Millisecond)
	_, _, err = b1.Produce(ctx, "ai-events", 0, "prod-15", []broker.Record{{Value: []byte("msg-15")}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case tail := <-done:
		if len(tail) != 1 || string(tail[0].Value) != "msg-15" {
			t.Fatalf("long-poll got unexpected %+v", tail)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("long-poll timed out")
	}

	// Consumer Group Join + Offset Commit.
	if _, err := b1.JoinGroup(ctx, "cg-train", "worker-a", "ai-events"); err != nil {
		t.Fatal(err)
	}
	cg, err := b1.JoinGroup(ctx, "cg-train", "worker-b", "ai-events")
	if err != nil {
		t.Fatal(err)
	}
	if len(cg.Assignments["worker-a"]) != 2 || len(cg.Assignments["worker-b"]) != 2 {
		t.Fatalf("expected balanced 2+2 assignment, got %+v", cg.Assignments)
	}
	if err := b1.CommitOffset(ctx, "cg-train", "ai-events", 0, 16); err != nil {
		t.Fatal(err)
	}

	// Simulate hard crash of b1, then failover to b2 and verify 100% recovery!
	b1.SimulateCrash()

	b2, err := broker.Open(ctx, broker.Options{Backend: backend, NodeID: "b2", Address: "127.0.0.1:9202"})
	if err != nil {
		t.Fatalf("Open b2 recovery: %v", err)
	}
	defer b2.Close(ctx)

	recs2, hwm2, err := b2.Consume(ctx, "ai-events", 0, 0, 30, 0)
	if err != nil {
		t.Fatalf("Consume after recovery: %v", err)
	}
	if len(recs2) != 16 || hwm2 != 16 {
		t.Fatalf("expected 16 recovered records, got %d (hwm=%d)", len(recs2), hwm2)
	}
	cg2, err := b2.GroupState(ctx, "cg-train")
	if err != nil || cg2.Offsets["ai-events:0"] != 16 {
		t.Fatalf("expected recovered offset 16, got %+v err=%v", cg2, err)
	}
}
