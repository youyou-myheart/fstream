package broker

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestFST2IndexedRangeReadRetentionDelayAndOffsetForTime(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	b, err := Open(ctx, Options{Backend: mem, NodeID: "b1", Address: "127.0.0.1:9200", SessionTimeout: 120 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(ctx)

	_, err = b.CreateTopic(ctx, TopicConfig{
		Name:           "events",
		Partitions:     2,
		SealRecords:    500,
		AutoTierCold:   true,
		RetentionBytes: 1, // aggressively trim old segments when EnforceRetention runs
	})
	if err != nil {
		t.Fatal(err)
	}

	// Produce 200 records with explicit timestamps -> Seal into FST2 Cold EC Blob (>32 KiB to exercise Range-Read!)
	recs := make([]Record, 200)
	baseTS := int64(1700000000000)
	for i := range recs {
		recs[i] = Record{
			TimestampMS: baseTS + int64(i*1000),
			Key:         []byte(fmt.Sprintf("k-%d", i)),
			Value:       bytes.Repeat([]byte(fmt.Sprintf("payload-%04d-", i)), 20),
		}
	}
	if _, _, err := b.Produce(ctx, "events", 0, "p-batch-1", recs); err != nil {
		t.Fatal(err)
	}
	seg, err := b.SealAndTierPartition(ctx, "events", 0, true)
	if err != nil || seg == nil || seg.Tier != storage.TierCold {
		t.Fatalf("seal failed: seg=%+v err=%v", seg, err)
	}

	// Evict cache to force FST2 sparse-index ReadBlobRange path!
	b.segCache.Clear()
	got, _, err := b.Consume(ctx, "events", 0, 150, 10, 0)
	if err != nil || len(got) != 10 || got[0].Offset != 150 || got[9].Offset != 159 {
		t.Fatalf("FST2 range-read consume mismatch: len=%d err=%v", len(got), err)
	}

	// OffsetForTime
	offAt, err := b.OffsetForTime(ctx, "events", 0, baseTS+120*1000)
	if err != nil || offAt != 120 {
		t.Fatalf("OffsetForTime expected 120, got %d err=%v", offAt, err)
	}

	// Delayed message + DLQ
	futureMS := time.Now().Add(80 * time.Millisecond).UnixMilli()
	if _, _, err := b.Produce(ctx, "events", 1, "", []Record{{Value: []byte("delayed"), DeliverAtMS: futureMS}}); err != nil {
		t.Fatal(err)
	}
	early, _, _ := b.Consume(ctx, "events", 1, 0, 10, 0)
	if len(early) != 0 {
		t.Fatalf("delayed record delivered early: %+v", early)
	}
	time.Sleep(100 * time.Millisecond)
	ready, _, _ := b.Consume(ctx, "events", 1, 0, 10, 0)
	if len(ready) != 1 || string(ready[0].Value) != "delayed" {
		t.Fatalf("delayed record not delivered on time: %+v", ready)
	}
	if _, err := b.SendToDLQ(ctx, "events", ready[0], "parse_failed"); err != nil {
		t.Fatal(err)
	}
	dlqRecs, _, err := b.Consume(ctx, "events.dlq", 0, 0, 10, 0)
	if err != nil || len(dlqRecs) != 1 || dlqRecs[0].Headers["x-dlq-reason"] != "parse_failed" {
		t.Fatalf("DLQ consume failed: %+v err=%v", dlqRecs, err)
	}

	// Retention physical GC drops the sealed blob
	trimmed, err := b.EnforceRetention(ctx, "events", 0)
	if err != nil || trimmed != 1 {
		t.Fatalf("expected 1 trimmed segment, got %d err=%v", trimmed, err)
	}
	if _, err := mem.ReadBlob(ctx, storage.TierCold, seg.BlobSeqID); err == nil {
		t.Fatalf("expected trimmed cold blob to be physically deleted")
	}
}

func TestStickyConsumerGroupHeartbeatLeaveAndOffsets(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	b, err := Open(ctx, Options{Backend: mem, NodeID: "b1", SessionTimeout: 80 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(ctx)
	_, _ = b.CreateTopic(ctx, TopicConfig{Name: "orders", Partitions: 4})

	st1, err := b.JoinGroup(ctx, "cg1", "m1", "orders")
	if err != nil || len(st1.Assignments["m1"]) != 4 {
		t.Fatalf("m1 join failed: %+v err=%v", st1, err)
	}
	st2, err := b.JoinGroup(ctx, "cg1", "m2", "orders")
	if err != nil || len(st2.Assignments["m1"]) != 2 || len(st2.Assignments["m2"]) != 2 {
		t.Fatalf("m2 sticky rebalance failed: %+v err=%v", st2, err)
	}
	// Concurrent per-partition offset commits (separate sub-keys, zero CAS contention)
	if err := b.CommitOffset(ctx, "cg1", "orders", 0, 42); err != nil {
		t.Fatal(err)
	}
	if err := b.CommitOffset(ctx, "cg1", "orders", 1, 99); err != nil {
		t.Fatal(err)
	}
	// Let m2 expire while m1 sends Heartbeat -> m1 reclaims all 4 partitions!
	time.Sleep(100 * time.Millisecond)
	st3, err := b.Heartbeat(ctx, "cg1", "m1")
	if err != nil || len(st3.Assignments["m1"]) != 4 || st3.Offsets["orders:0"] != 42 || st3.Offsets["orders:1"] != 99 {
		t.Fatalf("heartbeat expiry rebalance failed: %+v err=%v", st3, err)
	}
	// Explicit LeaveGroup
	st4, err := b.LeaveGroup(ctx, "cg1", "m1")
	if err != nil || len(st4.Members) != 0 {
		t.Fatalf("leave failed: %+v err=%v", st4, err)
	}
}

func TestLeader307RedirectAndSSE(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	b1, err := Open(ctx, Options{Backend: mem, NodeID: "b1", Address: "127.0.0.1:9201"})
	if err != nil {
		t.Fatal(err)
	}
	defer b1.Close(ctx)
	_, _ = b1.CreateTopic(ctx, TopicConfig{Name: "stream1", Partitions: 1})
	_, _, _ = b1.Produce(ctx, "stream1", 0, "", []Record{{Value: []byte("sse-hello")}})

	// SSE subscribe test on active leader
	req := httptest.NewRequest(http.MethodGet, "/v1/topics/stream1/partitions/0/subscribe?offset=0&max_events=1", nil)
	rec := httptest.NewRecorder()
	b1.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "id: 0") {
		t.Fatalf("SSE failed: code=%d body=%q", rec.Code, rec.Body.String())
	}

	// b2 takes over leadership for stream1 -> b1 HTTP produce returns 307 Temporary Redirect to b2!
	b2, err := Open(ctx, Options{Backend: mem, NodeID: "b2", Address: "127.0.0.1:9202"})
	if err != nil {
		t.Fatal(err)
	}
	defer b2.Close(ctx)

	preq := httptest.NewRequest(http.MethodPost, "/v1/topics/stream1/produce", strings.NewReader(`{"partition":0,"records":[{"value":"aGk="}]}`))
	prec := httptest.NewRecorder()
	b1.Handler().ServeHTTP(prec, preq)
	if prec.Code != http.StatusTemporaryRedirect || prec.Header().Get("X-FStream-Leader") != "127.0.0.1:9202" {
		t.Fatalf("expected 307 redirect to 127.0.0.1:9202, got code=%d hdr=%q body=%q", prec.Code, prec.Header().Get("X-FStream-Leader"), prec.Body.String())
	}
}

func kafkaRoundTrip(t *testing.T, conn net.Conn, apiKey, apiVer int16, corrID int32, body []byte) []byte {
	t.Helper()
	var req bytes.Buffer
	_ = binary.Write(&req, binary.BigEndian, apiKey)
	_ = binary.Write(&req, binary.BigEndian, apiVer)
	_ = binary.Write(&req, binary.BigEndian, corrID)
	writeKafkaString(&req, "test-client")
	req.Write(body)
	frame := make([]byte, 4+req.Len())
	binary.BigEndian.PutUint32(frame[:4], uint32(req.Len()))
	copy(frame[4:], req.Bytes())
	if _, err := conn.Write(frame); err != nil {
		t.Fatal(err)
	}
	var hdr [8]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		t.Fatal(err)
	}
	sz := int(binary.BigEndian.Uint32(hdr[:4]))
	gotCorr := int32(binary.BigEndian.Uint32(hdr[4:8]))
	if gotCorr != corrID {
		t.Fatalf("corr mismatch: got %d want %d", gotCorr, corrID)
	}
	out := make([]byte, sz-4)
	if _, err := io.ReadFull(conn, out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestKafkaWireProtocolRoundTrip(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mem := storage.NewMemory()
	defer mem.Close()

	b, err := Open(ctx, Options{Backend: mem, NodeID: "k1"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(ctx)
	_, _ = b.CreateTopic(ctx, TopicConfig{Name: "ktopic", Partitions: 1})

	ks, err := StartKafkaServer(ctx, "127.0.0.1:0", b)
	if err != nil {
		t.Fatal(err)
	}
	defer ks.Close()

	conn, err := net.Dial("tcp", ks.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. ApiVersions
	av := kafkaRoundTrip(t, conn, KafkaAPIApiVersions, 0, 1, nil)
	if len(av) < 6 || binary.BigEndian.Uint16(av[:2]) != 0 {
		t.Fatalf("ApiVersions failed: %x", av)
	}

	// 2. Metadata
	var metaReq bytes.Buffer
	_ = binary.Write(&metaReq, binary.BigEndian, int32(1))
	writeKafkaString(&metaReq, "ktopic")
	metaResp := kafkaRoundTrip(t, conn, KafkaAPIMetadata, 0, 2, metaReq.Bytes())
	if !bytes.Contains(metaResp, []byte("ktopic")) {
		t.Fatalf("Metadata missing ktopic")
	}

	// 3. Produce
	var prodReq bytes.Buffer
	_ = binary.Write(&prodReq, binary.BigEndian, int16(1))    // acks
	_ = binary.Write(&prodReq, binary.BigEndian, int32(1000)) // timeout
	_ = binary.Write(&prodReq, binary.BigEndian, int32(1))    // 1 topic
	writeKafkaString(&prodReq, "ktopic")
	_ = binary.Write(&prodReq, binary.BigEndian, int32(1)) // 1 partition
	_ = binary.Write(&prodReq, binary.BigEndian, int32(0)) // partition 0
	msgSet := encodeKafkaMessageSet([]Record{{Key: []byte("k1"), Value: []byte("kafka-wire-hello")}})
	writeKafkaBytes(&prodReq, msgSet)
	_ = kafkaRoundTrip(t, conn, KafkaAPIProduce, 0, 3, prodReq.Bytes())

	// 4. Fetch
	var fetchReq bytes.Buffer
	_ = binary.Write(&fetchReq, binary.BigEndian, int32(-1))    // replica
	_ = binary.Write(&fetchReq, binary.BigEndian, int32(100))   // max wait
	_ = binary.Write(&fetchReq, binary.BigEndian, int32(1))     // min bytes
	_ = binary.Write(&fetchReq, binary.BigEndian, int32(1))     // 1 topic
	writeKafkaString(&fetchReq, "ktopic")
	_ = binary.Write(&fetchReq, binary.BigEndian, int32(1))     // 1 partition
	_ = binary.Write(&fetchReq, binary.BigEndian, int32(0))     // partition 0
	_ = binary.Write(&fetchReq, binary.BigEndian, int64(0))     // offset 0
	_ = binary.Write(&fetchReq, binary.BigEndian, int32(65536)) // max bytes
	fetchResp := kafkaRoundTrip(t, conn, KafkaAPIFetch, 0, 4, fetchReq.Bytes())
	if !bytes.Contains(fetchResp, []byte("kafka-wire-hello")) {
		t.Fatalf("Kafka Fetch did not return produced payload: %x", fetchResp)
	}

	// 5. OffsetCommit + OffsetFetch
	var ocReq bytes.Buffer
	writeKafkaString(&ocReq, "kgrp")
	_ = binary.Write(&ocReq, binary.BigEndian, int32(1))
	writeKafkaString(&ocReq, "ktopic")
	_ = binary.Write(&ocReq, binary.BigEndian, int32(1))
	_ = binary.Write(&ocReq, binary.BigEndian, int32(0))
	_ = binary.Write(&ocReq, binary.BigEndian, int64(7))
	writeKafkaString(&ocReq, "")
	_ = kafkaRoundTrip(t, conn, KafkaAPIOffsetCommit, 0, 5, ocReq.Bytes())

	var ofReq bytes.Buffer
	writeKafkaString(&ofReq, "kgrp")
	_ = binary.Write(&ofReq, binary.BigEndian, int32(1))
	writeKafkaString(&ofReq, "ktopic")
	_ = binary.Write(&ofReq, binary.BigEndian, int32(1))
	_ = binary.Write(&ofReq, binary.BigEndian, int32(0))
	ofResp := kafkaRoundTrip(t, conn, KafkaAPIOffsetFetch, 0, 6, ofReq.Bytes())
	r := bytes.NewReader(ofResp)
	var tc, pc, p int32
	var off int64
	_ = binary.Read(r, binary.BigEndian, &tc)
	_, _ = readKafkaString(r)
	_ = binary.Read(r, binary.BigEndian, &pc)
	_ = binary.Read(r, binary.BigEndian, &p)
	_ = binary.Read(r, binary.BigEndian, &off)
	if off != 7 {
		t.Fatalf("OffsetFetch expected 7, got %d", off)
	}
}
