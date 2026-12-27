package broker

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestMultiBrokerClusterPlacementProxyAndFailover(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	// Spin up two real HTTP servers backed by two ClusterMode brokers sharing FStore!
	var b1, b2 *Broker
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b1.Handler().ServeHTTP(w, r)
	}))
	defer srv1.Close()
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b2.Handler().ServeHTTP(w, r)
	}))
	defer srv2.Close()

	var err error
	b1, err = Open(ctx, Options{
		Backend:       mem,
		NodeID:        "broker-1",
		Address:       srv1.URL,
		ClusterMode:   true,
		ProxyToLeader: true,
		BrokerTTL:     2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b1.Close(ctx)

	b2, err = Open(ctx, Options{
		Backend:       mem,
		NodeID:        "broker-2",
		Address:       srv2.URL,
		ClusterMode:   true,
		ProxyToLeader: true,
		BrokerTTL:     2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b2.Close(ctx)

	if _, err := b1.CreateTopic(ctx, TopicConfig{Name: "clustered", Partitions: 6}); err != nil {
		t.Fatal(err)
	}
	if err := b1.ReconcileCluster(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b2.ReconcileCluster(ctx); err != nil {
		t.Fatal(err)
	}

	pm, err := b1.PlacementMap(ctx)
	if err != nil || len(pm) != 6 {
		t.Fatalf("unexpected placement map: %+v err=%v", pm, err)
	}

	// Send Produce for EVERY partition to srv1: partitions owned by b2 must transparently proxy to srv2!
	proxied := 0
	for p := 0; p < 6; p++ {
		body := `{"partition":` + string(rune('0'+p)) + `,"records":[{"value":"aGVsbG8="}]}`
		resp, err := http.Post(srv1.URL+"/v1/topics/clustered/produce", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("partition %d produce failed: HTTP %d", p, resp.StatusCode)
		}
		if resp.Header.Get("X-FStream-Proxied-To") != "" {
			proxied++
		}
		_ = resp.Body.Close()
	}
	if proxied == 0 {
		t.Fatalf("expected at least 1 partition to be owned by broker-2 and transparently proxied")
	}

	// Graceful shutdown of b2 -> b1 reconciles and claims all 6 partitions!
	_ = b2.Close(ctx)
	if err := b1.ReconcileCluster(ctx); err != nil {
		t.Fatal(err)
	}
	for p := 0; p < 6; p++ {
		recs, _, err := b1.Consume(ctx, "clustered", p, 0, 10, 0)
		if err != nil || len(recs) != 1 || string(recs[0].Value) != "hello" {
			t.Fatalf("after b2 shutdown, b1 consume p=%d failed: recs=%+v err=%v", p, recs, err)
		}
	}
}

func TestKafkaConsumerGroupWireProtocol(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mem := storage.NewMemory()
	defer mem.Close()

	b, err := Open(ctx, Options{Backend: mem, NodeID: "kg1"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(ctx)
	_, _ = b.CreateTopic(ctx, TopicConfig{Name: "events", Partitions: 3})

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

	// 1. FindCoordinator (10)
	var fcReq bytes.Buffer
	writeKafkaString(&fcReq, "cg-wire")
	fcResp := kafkaRoundTrip(t, conn, KafkaAPIFindCoordinator, 0, 10, fcReq.Bytes())
	if len(fcResp) < 6 || binary.BigEndian.Uint16(fcResp[:2]) != 0 {
		t.Fatalf("FindCoordinator failed: %x", fcResp)
	}

	// 2. JoinGroup (11)
	var subMeta bytes.Buffer
	_ = binary.Write(&subMeta, binary.BigEndian, int16(0))
	_ = binary.Write(&subMeta, binary.BigEndian, int32(1))
	writeKafkaString(&subMeta, "events")
	var jgReq bytes.Buffer
	writeKafkaString(&jgReq, "cg-wire")
	_ = binary.Write(&jgReq, binary.BigEndian, int32(10000))
	writeKafkaString(&jgReq, "member-1")
	writeKafkaString(&jgReq, "consumer")
	_ = binary.Write(&jgReq, binary.BigEndian, int32(1))
	writeKafkaString(&jgReq, "sticky")
	writeKafkaBytes(&jgReq, subMeta.Bytes())
	jgResp := kafkaRoundTrip(t, conn, KafkaAPIJoinGroup, 0, 11, jgReq.Bytes())
	if len(jgResp) < 6 || binary.BigEndian.Uint16(jgResp[:2]) != 0 {
		t.Fatalf("JoinGroup failed: %x", jgResp)
	}

	// 3. SyncGroup (14) -> returns assigned partitions [0, 1, 2]
	var sgReq bytes.Buffer
	writeKafkaString(&sgReq, "cg-wire")
	_ = binary.Write(&sgReq, binary.BigEndian, int32(1))
	writeKafkaString(&sgReq, "member-1")
	sgResp := kafkaRoundTrip(t, conn, KafkaAPISyncGroup, 0, 12, sgReq.Bytes())
	if len(sgResp) < 6 || binary.BigEndian.Uint16(sgResp[:2]) != 0 || !bytes.Contains(sgResp, []byte("events")) {
		t.Fatalf("SyncGroup failed: %x", sgResp)
	}

	// 4. Heartbeat (12)
	var hbReq bytes.Buffer
	writeKafkaString(&hbReq, "cg-wire")
	_ = binary.Write(&hbReq, binary.BigEndian, int32(1))
	writeKafkaString(&hbReq, "member-1")
	hbResp := kafkaRoundTrip(t, conn, KafkaAPIHeartbeat, 0, 13, hbReq.Bytes())
	if len(hbResp) < 2 || binary.BigEndian.Uint16(hbResp[:2]) != 0 {
		t.Fatalf("Heartbeat failed: %x", hbResp)
	}

	// 5. LeaveGroup (13)
	var lgReq bytes.Buffer
	writeKafkaString(&lgReq, "cg-wire")
	writeKafkaString(&lgReq, "member-1")
	lgResp := kafkaRoundTrip(t, conn, KafkaAPILeaveGroup, 0, 14, lgReq.Bytes())
	if len(lgResp) < 2 || binary.BigEndian.Uint16(lgResp[:2]) != 0 {
		t.Fatalf("LeaveGroup failed: %x", lgResp)
	}
}
