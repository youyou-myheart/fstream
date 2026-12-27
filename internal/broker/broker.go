package broker

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

// Record is one immutable message stored in an FStream topic partition.
type Record struct {
	Offset      uint64            `json:"offset"`
	TimestampMS int64             `json:"timestamp_ms"`
	Key         []byte            `json:"key,omitempty"`
	Value       []byte            `json:"value"`
	Headers     map[string]string `json:"headers,omitempty"`
}

// SealedSegment points to an immutable historical segment Blob in FStore (Hot or Cold EC).
type SealedSegment struct {
	BaseOffset  uint64       `json:"base_offset"`
	EndOffset   uint64       `json:"end_offset"` // inclusive
	BlobSeqID   uint64       `json:"blob_seq_id"`
	Tier        storage.Tier `json:"tier"`
	ByteLength  uint64       `json:"byte_length"`
	RecordCount int          `json:"record_count"`
}

type TopicConfig struct {
	Name          string `json:"name"`
	Partitions    int    `json:"partitions"`
	SealRecords   int    `json:"seal_records,omitempty"` // seal hot records into immutable segment blob
	AutoTierCold  bool   `json:"auto_tier_cold,omitempty"`
	CreatedUnixMS int64  `json:"created_unix_ms"`
}

// ConsumerGroupState tracks membership, generation, partition assignment, and committed offsets.
type ConsumerGroupState struct {
	Group       string            `json:"group"`
	Generation  uint64            `json:"generation"`
	Members     map[string]int64  `json:"members"`     // memberID -> last heartbeat unix ms
	Assignments map[string][]int  `json:"assignments"` // memberID -> partition IDs
	Offsets     map[string]uint64 `json:"offsets"`     // "topic:partition" -> next offset to consume
}

type partOp struct {
	Kind    string         `json:"kind"` // "append" | "seal"
	Records []Record       `json:"records,omitempty"`
	Segment *SealedSegment `json:"segment,omitempty"`
}

type partSnapshot struct {
	NextOffset uint64          `json:"next_offset"`
	Hot        []Record        `json:"hot"`
	Segments   []SealedSegment `json:"segments"`
}

// partitionFSM is the deterministic rsm.StateMachine for a single (topic, partition).
type partitionFSM struct {
	mu         sync.RWMutex
	nextOffset uint64
	hot        []Record
	segments   []SealedSegment
	notifyCh   chan struct{}
}

func newPartitionFSM() *partitionFSM {
	return &partitionFSM{notifyCh: make(chan struct{})}
}

func (f *partitionFSM) broadcastLocked() {
	close(f.notifyCh)
	f.notifyCh = make(chan struct{})
}

func (f *partitionFSM) Apply(_ uint64, payload []byte) ([]byte, error) {
	// Fast-path binary FST1 append payload (avoids JSON+base64 overhead on produce hot path).
	if len(payload) >= 4 && string(payload[:4]) == segMagic {
		recs, err := DecodeRecordsBinary(payload)
		if err != nil {
			return nil, err
		}
		f.mu.Lock()
		base := f.nextOffset
		now := time.Now().UnixMilli()
		for _, rec := range recs {
			rec.Offset = f.nextOffset
			if rec.TimestampMS == 0 {
				rec.TimestampMS = now
			}
			f.hot = append(f.hot, rec)
			f.nextOffset++
		}
		f.broadcastLocked()
		f.mu.Unlock()
		var out [8]byte
		binary.LittleEndian.PutUint64(out[:], base)
		return out[:], nil
	}

	var op partOp
	if err := json.Unmarshal(payload, &op); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	switch op.Kind {
	case "append":
		base := f.nextOffset
		now := time.Now().UnixMilli()
		for _, rec := range op.Records {
			rec.Offset = f.nextOffset
			if rec.TimestampMS == 0 {
				rec.TimestampMS = now
			}
			f.hot = append(f.hot, rec)
			f.nextOffset++
		}
		f.broadcastLocked()
		var out [8]byte
		binary.LittleEndian.PutUint64(out[:], base)
		return out[:], nil

	case "seal":
		if op.Segment == nil {
			return nil, errors.New("missing segment")
		}
		seg := *op.Segment
		f.segments = append(f.segments, seg)
		// Drop sealed records from hot RAM ring (they are now served from FStore Frozen/EC Blob).
		cut := 0
		for cut < len(f.hot) && f.hot[cut].Offset <= seg.EndOffset {
			cut++
		}
		if cut > 0 {
			f.hot = append([]Record(nil), f.hot[cut:]...)
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("unknown partition op %q", op.Kind)
	}
}

func (f *partitionFSM) Snapshot() ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return json.Marshal(partSnapshot{
		NextOffset: f.nextOffset,
		Hot:        f.hot,
		Segments:   f.segments,
	})
}

func (f *partitionFSM) Restore(_ uint64, snap []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextOffset = 0
	f.hot = nil
	f.segments = nil
	if len(snap) == 0 {
		return nil
	}
	var st partSnapshot
	if err := json.Unmarshal(snap, &st); err != nil {
		return err
	}
	f.nextOffset = st.NextOffset
	f.hot = st.Hot
	f.segments = st.Segments
	return nil
}

type partitionHandle struct {
	topic  string
	id     int
	cfg    TopicConfig
	fsm    *partitionFSM
	engine *rsm.Engine
}

// Broker manages Topics, Partitions (each backed by an independent fstore-rsm Engine),
// Hot-to-Cold EC Segment Tiering, and FMeta Consumer Groups.
type Broker struct {
	backend      storage.Backend
	catalogGroup storage.Group
	nodeID       string
	address      string
	authFactory  func(domain string) (authority.Authority, error)

	mu            sync.RWMutex
	topics        map[string]TopicConfig
	partitions    map[string][]*partitionHandle
	segCacheMu    sync.RWMutex
	segCache      map[uint64][]Record // immutable BlobSeqID -> decoded records
	segCacheMax   int
	reqSeq        atomic.Uint64
	totalProduced atomic.Uint64
	totalConsumed atomic.Uint64
	totalTiered   atomic.Uint64
}

type Options struct {
	Backend     storage.Backend
	NodeID      string
	Address     string
	AuthFactory func(domain string) (authority.Authority, error) // optional custom FHA factory
}

func Open(ctx context.Context, o Options) (*Broker, error) {
	if o.Backend == nil {
		return nil, errors.New("fstream: Backend is required")
	}
	if o.NodeID == "" {
		o.NodeID = "fstream-node-1"
	}
	if o.Address == "" {
		o.Address = "127.0.0.1:9200"
	}
	b := &Broker{
		backend:      o.Backend,
		catalogGroup: o.Backend.Group([]byte("fstream-catalog")),
		nodeID:       o.NodeID,
		address:      o.Address,
		authFactory:  o.AuthFactory,
		topics:       make(map[string]TopicConfig),
		partitions:   make(map[string][]*partitionHandle),
		segCache:     make(map[uint64][]Record),
		segCacheMax:  128,
	}
	if err := b.recoverCatalog(ctx); err != nil {
		return nil, err
	}
	return b, nil
}

func (b *Broker) nextReq(op string) string {
	return fmt.Sprintf("fs-%s-%d-%d", op, time.Now().UnixNano(), b.reqSeq.Add(1))
}

func (b *Broker) recoverCatalog(ctx context.Context) error {
	rows, err := b.catalogGroup.Scan(ctx, storage.ScanOptions{Prefix: []byte("topic/"), Limit: 1000})
	if err != nil {
		return err
	}
	for _, r := range rows {
		var cfg TopicConfig
		if err := json.Unmarshal(r.Value, &cfg); err != nil {
			continue
		}
		if err := b.openTopicPartitions(ctx, cfg); err != nil {
			return err
		}
	}
	return nil
}

func (b *Broker) openTopicPartitions(ctx context.Context, cfg TopicConfig) error {
	handles := make([]*partitionHandle, cfg.Partitions)
	for p := 0; p < cfg.Partitions; p++ {
		domain := fmt.Sprintf("fstream-%s-p%d", cfg.Name, p)
		var auth authority.Authority
		var err error
		if b.authFactory != nil {
			auth, err = b.authFactory(domain)
			if err != nil {
				return err
			}
		} else {
			auth = authority.NewKV(authority.KVOptions{
				Backend: b.backend,
				Domain:  domain,
				OwnerID: b.nodeID,
				Address: b.address,
			})
		}
		fsm := newPartitionFSM()
		eng, err := rsm.Open(ctx, rsm.Options{
			Domain:          domain,
			Backend:         b.backend,
			Authority:       auth,
			StateMachine:    fsm,
			MaxBatchOps:     512,
			SegmentMaxBytes: 16 << 20,
			ColdCheckpoints: cfg.AutoTierCold,
		})
		if err != nil {
			return err
		}
		handles[p] = &partitionHandle{
			topic:  cfg.Name,
			id:     p,
			cfg:    cfg,
			fsm:    fsm,
			engine: eng,
		}
	}
	b.mu.Lock()
	b.topics[cfg.Name] = cfg
	b.partitions[cfg.Name] = handles
	b.mu.Unlock()
	return nil
}

func (b *Broker) CreateTopic(ctx context.Context, cfg TopicConfig) (TopicConfig, error) {
	if cfg.Name == "" || strings.Contains(cfg.Name, "/") {
		return TopicConfig{}, errors.New("invalid topic name")
	}
	if cfg.Partitions <= 0 {
		cfg.Partitions = 1
	}
	if cfg.SealRecords <= 0 {
		cfg.SealRecords = 1024
	}
	cfg.CreatedUnixMS = time.Now().UnixMilli()

	b.mu.RLock()
	if existing, ok := b.topics[cfg.Name]; ok {
		b.mu.RUnlock()
		return existing, nil
	}
	b.mu.RUnlock()

	raw, _ := json.Marshal(cfg)
	if _, err := b.catalogGroup.Write(ctx, b.nextReq("topic"), []storage.Mutation{
		{Key: []byte("topic/" + cfg.Name), Value: raw},
	}); err != nil {
		return TopicConfig{}, err
	}
	if err := b.openTopicPartitions(ctx, cfg); err != nil {
		return TopicConfig{}, err
	}
	return cfg, nil
}

func (b *Broker) ListTopics() []TopicConfig {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]TopicConfig, 0, len(b.topics))
	for _, t := range b.topics {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (b *Broker) getPartition(topic string, partition int) (*partitionHandle, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	parts, ok := b.partitions[topic]
	if !ok {
		return nil, storage.ErrNotFound
	}
	if partition < 0 || partition >= len(parts) {
		return nil, fmt.Errorf("partition %d out of range [0,%d)", partition, len(parts))
	}
	return parts[partition], nil
}

func routePartition(key []byte, n int) int {
	if n <= 1 || len(key) == 0 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write(key)
	return int(h.Sum32() % uint32(n))
}

// Produce appends a batch of records to a topic partition (or key-routed partition when partition < 0).
func (b *Broker) Produce(ctx context.Context, topic string, partition int, requestID string, records []Record) (int, uint64, error) {
	if len(records) == 0 {
		return 0, 0, errors.New("empty produce batch")
	}
	b.mu.RLock()
	parts, ok := b.partitions[topic]
	b.mu.RUnlock()
	if !ok {
		return 0, 0, storage.ErrNotFound
	}
	if partition < 0 {
		partition = routePartition(records[0].Key, len(parts))
	}
	ph, err := b.getPartition(topic, partition)
	if err != nil {
		return 0, 0, err
	}

	payload := EncodeRecordsBinary(records)
	_, reply, err := ph.engine.Submit(ctx, requestID, payload)
	if err != nil {
		return 0, 0, err
	}
	var baseOffset uint64
	if len(reply) == 8 {
		baseOffset = binary.LittleEndian.Uint64(reply)
	}
	b.totalProduced.Add(uint64(len(records)))

	// Auto-seal hot ring into immutable Frozen/EC Segment Blob once threshold is reached.
	ph.fsm.mu.RLock()
	hotCount := len(ph.fsm.hot)
	ph.fsm.mu.RUnlock()
	if ph.cfg.SealRecords > 0 && hotCount >= ph.cfg.SealRecords {
		_, _ = b.SealAndTierPartition(ctx, topic, partition, ph.cfg.AutoTierCold)
	}
	return partition, baseOffset, nil
}

// SealAndTierPartition flushes currently buffered hot records into an immutable FStore Blob
// (in Cold RS EC Space if coldTier==true and backend supports it), checkpoints RSM metadata,
// and evicts the sealed records from hot RAM.
func (b *Broker) SealAndTierPartition(ctx context.Context, topic string, partition int, coldTier bool) (*SealedSegment, error) {
	ph, err := b.getPartition(topic, partition)
	if err != nil {
		return nil, err
	}
	ph.fsm.mu.RLock()
	if len(ph.fsm.hot) == 0 {
		ph.fsm.mu.RUnlock()
		return nil, nil
	}
	snapshotHot := append([]Record(nil), ph.fsm.hot...)
	ph.fsm.mu.RUnlock()

	raw := EncodeRecordsBinary(snapshotHot)
	tier := storage.TierHot
	if coldTier && b.backend.HasColdTier() {
		tier = storage.TierCold
	}
	segName := fmt.Sprintf("fstream-seg-%s-p%d-%d-%d-%d",
		topic, partition, snapshotHot[0].Offset, snapshotHot[len(snapshotHot)-1].Offset, time.Now().UnixNano())
	seqID, err := b.backend.PutImmutableBlob(ctx, tier, segName, segName, raw)
	if err != nil {
		return nil, err
	}
	b.putSegCache(seqID, snapshotHot)

	seg := SealedSegment{
		BaseOffset:  snapshotHot[0].Offset,
		EndOffset:   snapshotHot[len(snapshotHot)-1].Offset,
		BlobSeqID:   seqID,
		Tier:        tier,
		ByteLength:  uint64(len(raw)),
		RecordCount: len(snapshotHot),
	}
	opRaw, _ := json.Marshal(partOp{Kind: "seal", Segment: &seg})
	if _, _, err := ph.engine.Submit(ctx, b.nextReq("seal"), opRaw); err != nil {
		_ = b.backend.DeleteBlob(ctx, tier, seqID)
		return nil, err
	}
	_, _ = ph.engine.Checkpoint(ctx)
	if tier == storage.TierCold {
		b.totalTiered.Add(1)
	}
	return &seg, nil
}

// Consume fetches up to limit records starting at offset, transparently bridging sealed
// historical FStore/EC Segment Blobs and live hot records, with optional long-poll tailing.
func (b *Broker) Consume(ctx context.Context, topic string, partition int, offset uint64, limit int, wait time.Duration) ([]Record, uint64, error) {
	if limit <= 0 {
		limit = 100
	}
	ph, err := b.getPartition(topic, partition)
	if err != nil {
		return nil, 0, err
	}
	deadline := time.Now().Add(wait)
	for {
		var out []Record
		var nextOffset uint64
		var segs []SealedSegment
		var waitCh chan struct{}

		err := ph.engine.Read(ctx, func() error {
			ph.fsm.mu.RLock()
			defer ph.fsm.mu.RUnlock()
			nextOffset = ph.fsm.nextOffset
			waitCh = ph.fsm.notifyCh
			for _, seg := range ph.fsm.segments {
				if seg.EndOffset >= offset {
					segs = append(segs, seg)
				}
			}
			// Collect hot records if offset reaches hot tail.
			for _, rec := range ph.fsm.hot {
				if rec.Offset >= offset {
					out = append(out, rec)
					if len(out) >= limit {
						break
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, 0, err
		}

		// Read historical sealed segments from immutable cache or FStore (Hot or Cold EC Blobs).
		if len(segs) > 0 {
			var hist []Record
			for _, seg := range segs {
				segRecs, rerr := b.loadSealedSegment(ctx, seg)
				if rerr != nil {
					return nil, 0, fmt.Errorf("read sealed segment blob %d (%s): %w", seg.BlobSeqID, seg.Tier, rerr)
				}
				// Binary search first record with Offset >= offset (O(log N)).
				idx := sort.Search(len(segRecs), func(i int) bool { return segRecs[i].Offset >= offset })
				if idx < len(segRecs) {
					take := len(segRecs) - idx
					if len(hist)+take > limit {
						take = limit - len(hist)
					}
					hist = append(hist, segRecs[idx:idx+take]...)
				}
				if len(hist) >= limit {
					break
				}
			}
			if len(hist) < limit && len(out) > 0 {
				need := limit - len(hist)
				if need > len(out) {
					need = len(out)
				}
				hist = append(hist, out[:need]...)
			}
			out = hist
		}

		if len(out) > 0 || wait <= 0 || time.Now().After(deadline) {
			b.totalConsumed.Add(uint64(len(out)))
			return out, nextOffset, nil
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			return nil, nextOffset, nil
		}
		timer := time.NewTimer(rem)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, nextOffset, ctx.Err()
		case <-waitCh:
			timer.Stop()
		case <-timer.C:
			return nil, nextOffset, nil
		}
	}
}

func (b *Broker) putSegCache(seqID uint64, recs []Record) {
	b.segCacheMu.Lock()
	if len(b.segCache) >= b.segCacheMax {
		clear(b.segCache)
	}
	b.segCache[seqID] = recs
	b.segCacheMu.Unlock()
}

func (b *Broker) loadSealedSegment(ctx context.Context, seg SealedSegment) ([]Record, error) {
	b.segCacheMu.RLock()
	if recs, ok := b.segCache[seg.BlobSeqID]; ok {
		b.segCacheMu.RUnlock()
		return recs, nil
	}
	b.segCacheMu.RUnlock()

	raw, err := b.backend.ReadBlob(ctx, seg.Tier, seg.BlobSeqID)
	if err != nil {
		return nil, err
	}
	var recs []Record
	if len(raw) >= 4 && string(raw[:4]) == segMagic {
		recs, err = DecodeRecordsBinary(raw)
	} else {
		err = json.Unmarshal(raw, &recs)
	}
	if err != nil {
		return nil, err
	}
	b.putSegCache(seg.BlobSeqID, recs)
	return recs, nil
}

func (b *Broker) cgGroup(group string) storage.Group {
	return b.backend.Group([]byte("fstream-cg:" + group))
}

// JoinGroup registers a consumer member and computes a deterministic round-robin partition assignment.
func (b *Broker) JoinGroup(ctx context.Context, group, memberID, topic string) (ConsumerGroupState, error) {
	if group == "" || memberID == "" || topic == "" {
		return ConsumerGroupState{}, errors.New("group, member_id, and topic are required")
	}
	b.mu.RLock()
	tcfg, ok := b.topics[topic]
	b.mu.RUnlock()
	if !ok {
		return ConsumerGroupState{}, storage.ErrNotFound
	}
	g := b.cgGroup(group)
	key := []byte("state")
	for attempt := 0; attempt < 5; attempt++ {
		raw, exists, err := g.Get(ctx, key)
		if err != nil {
			return ConsumerGroupState{}, err
		}
		st := ConsumerGroupState{
			Group:       group,
			Members:     make(map[string]int64),
			Assignments: make(map[string][]int),
			Offsets:     make(map[string]uint64),
		}
		cmp := storage.Compare{Key: key}
		if exists {
			_ = json.Unmarshal(raw, &st)
			cmp.Exists = storage.BoolPtr(true)
			cmp.Value = raw
			cmp.CompareValue = true
		} else {
			cmp.Exists = storage.BoolPtr(false)
		}
		st.Generation++
		if st.Members == nil {
			st.Members = make(map[string]int64)
		}
		st.Members[memberID] = time.Now().UnixMilli()
		members := make([]string, 0, len(st.Members))
		for m := range st.Members {
			members = append(members, m)
		}
		sort.Strings(members)
		st.Assignments = make(map[string][]int, len(members))
		for p := 0; p < tcfg.Partitions; p++ {
			owner := members[p%len(members)]
			st.Assignments[owner] = append(st.Assignments[owner], p)
		}
		nextRaw, _ := json.Marshal(st)
		res, err := g.ConditionalWrite(ctx, b.nextReq("cg-join"),
			[]storage.Compare{cmp},
			[]storage.Mutation{{Key: key, Value: nextRaw}},
			nil,
		)
		if err != nil {
			return ConsumerGroupState{}, err
		}
		if res.Matched {
			return st, nil
		}
	}
	return ConsumerGroupState{}, storage.ErrConflict
}

func (b *Broker) CommitOffset(ctx context.Context, group, topic string, partition int, nextOffset uint64) error {
	g := b.cgGroup(group)
	key := []byte("state")
	offsetKey := fmt.Sprintf("%s:%d", topic, partition)
	for attempt := 0; attempt < 5; attempt++ {
		raw, exists, err := g.Get(ctx, key)
		if err != nil {
			return err
		}
		st := ConsumerGroupState{
			Group:   group,
			Members: make(map[string]int64),
			Offsets: make(map[string]uint64),
		}
		cmp := storage.Compare{Key: key}
		if exists {
			_ = json.Unmarshal(raw, &st)
			cmp.Exists = storage.BoolPtr(true)
			cmp.Value = raw
			cmp.CompareValue = true
		} else {
			cmp.Exists = storage.BoolPtr(false)
		}
		if st.Offsets == nil {
			st.Offsets = make(map[string]uint64)
		}
		st.Offsets[offsetKey] = nextOffset
		nextRaw, _ := json.Marshal(st)
		res, err := g.ConditionalWrite(ctx, b.nextReq("cg-commit"),
			[]storage.Compare{cmp},
			[]storage.Mutation{{Key: key, Value: nextRaw}},
			nil,
		)
		if err != nil {
			return err
		}
		if res.Matched {
			return nil
		}
	}
	return storage.ErrConflict
}

func (b *Broker) GroupState(ctx context.Context, group string) (ConsumerGroupState, error) {
	raw, ok, err := b.cgGroup(group).Get(ctx, []byte("state"))
	if err != nil {
		return ConsumerGroupState{}, err
	}
	if !ok {
		return ConsumerGroupState{}, storage.ErrNotFound
	}
	var st ConsumerGroupState
	if err := json.Unmarshal(raw, &st); err != nil {
		return ConsumerGroupState{}, err
	}
	return st, nil
}

func (b *Broker) Close(ctx context.Context) error {
	b.mu.Lock()
	all := make([]*partitionHandle, 0)
	for _, parts := range b.partitions {
		all = append(all, parts...)
	}
	b.mu.Unlock()
	var firstErr error
	for _, ph := range all {
		if err := ph.engine.Close(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// SimulateCrash abruptly drops all partition engines without flushing close, for failover tests.
func (b *Broker) SimulateCrash() {
	b.mu.Lock()
	all := make([]*partitionHandle, 0)
	for _, parts := range b.partitions {
		all = append(all, parts...)
	}
	b.mu.Unlock()
	for _, ph := range all {
		ph.engine.SimulateCrash()
	}
}

func (b *Broker) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","service":"fstream-broker"}`))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "fstream_produced_records_total %d\n", b.totalProduced.Load())
		fmt.Fprintf(w, "fstream_consumed_records_total %d\n", b.totalConsumed.Load())
		fmt.Fprintf(w, "fstream_cold_tiered_segments_total %d\n", b.totalTiered.Load())
	})
	mux.HandleFunc("GET /v1/topics", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"topics": b.ListTopics()})
	})
	mux.HandleFunc("POST /v1/topics", func(w http.ResponseWriter, r *http.Request) {
		var cfg TopicConfig
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		out, err := b.CreateTopic(r.Context(), cfg)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("POST /v1/topics/{topic}/produce", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Partition *int     `json:"partition,omitempty"`
			RequestID string   `json:"request_id,omitempty"`
			Records   []Record `json:"records"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		p := -1
		if req.Partition != nil {
			p = *req.Partition
		}
		part, base, err := b.Produce(r.Context(), r.PathValue("topic"), p, req.RequestID, req.Records)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"topic":       r.PathValue("topic"),
			"partition":   part,
			"base_offset": base,
			"count":       len(req.Records),
		})
	})
	mux.HandleFunc("GET /v1/topics/{topic}/partitions/{p}/consume", func(w http.ResponseWriter, r *http.Request) {
		p, err := strconv.Atoi(r.PathValue("p"))
		if err != nil {
			http.Error(w, "invalid partition", http.StatusBadRequest)
			return
		}
		off, _ := strconv.ParseUint(r.URL.Query().Get("offset"), 10, 64)
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		waitMS, _ := strconv.Atoi(r.URL.Query().Get("wait_ms"))
		recs, highWatermark, err := b.Consume(r.Context(), r.PathValue("topic"), p, off, limit, time.Duration(waitMS)*time.Millisecond)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"records":        recs,
			"high_watermark": highWatermark,
		})
	})
	mux.HandleFunc("POST /v1/topics/{topic}/partitions/{p}/tier", func(w http.ResponseWriter, r *http.Request) {
		p, err := strconv.Atoi(r.PathValue("p"))
		if err != nil {
			http.Error(w, "invalid partition", http.StatusBadRequest)
			return
		}
		cold := r.URL.Query().Get("cold") != "false"
		seg, err := b.SealAndTierPartition(r.Context(), r.PathValue("topic"), p, cold)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"segment": seg})
	})
	mux.HandleFunc("POST /v1/groups/{group}/join", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			MemberID string `json:"member_id"`
			Topic    string `json:"topic"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		st, err := b.JoinGroup(r.Context(), r.PathValue("group"), req.MemberID, req.Topic)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("POST /v1/groups/{group}/commit", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Topic      string `json:"topic"`
			Partition  int    `json:"partition"`
			NextOffset uint64 `json:"next_offset"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := b.CommitOffset(r.Context(), r.PathValue("group"), req.Topic, req.Partition, req.NextOffset); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"committed": true})
	})
	mux.HandleFunc("GET /v1/groups/{group}/offsets", func(w http.ResponseWriter, r *http.Request) {
		st, err := b.GroupState(r.Context(), r.PathValue("group"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(st)
	})
	return mux
}
