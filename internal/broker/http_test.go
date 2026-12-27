package broker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/fstream/internal/broker"
)

func TestFStreamHTTPAPI(t *testing.T) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{EnableCold: true})
	defer backend.Close()

	b, err := broker.Open(ctx, broker.Options{Backend: backend, NodeID: "http-n1"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(ctx)

	ts := httptest.NewServer(b.Handler())
	defer ts.Close()

	do := func(method, path string, body any) *http.Response {
		t.Helper()
		var r *bytes.Reader
		if body != nil {
			raw, _ := json.Marshal(body)
			r = bytes.NewReader(raw)
		} else {
			r = bytes.NewReader(nil)
		}
		req, err := http.NewRequest(method, ts.URL+path, r)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	resp := do(http.MethodPost, "/v1/topics", map[string]any{"name": "logs", "partitions": 2, "seal_records": 50, "auto_tier_cold": true})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create topic status=%d", resp.StatusCode)
	}
	resp.Body.Close()

	p0 := 0
	resp = do(http.MethodPost, "/v1/topics/logs/produce", map[string]any{
		"partition":  &p0,
		"request_id": "http-p1",
		"records":    []map[string]any{{"value": []byte("event-a")}, {"value": []byte("event-b")}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("produce status=%d", resp.StatusCode)
	}
	resp.Body.Close()

	resp = do(http.MethodPost, "/v1/topics/logs/partitions/0/tier?cold=true", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("tier status=%d", resp.StatusCode)
	}
	resp.Body.Close()

	resp = do(http.MethodGet, "/v1/topics/logs/partitions/0/consume?offset=0&limit=10", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("consume status=%d", resp.StatusCode)
	}
	var out struct {
		Records       []broker.Record `json:"records"`
		HighWatermark uint64          `json:"high_watermark"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	if len(out.Records) != 2 || out.HighWatermark != 2 {
		t.Fatalf("unexpected consume output: %+v", out)
	}
}
