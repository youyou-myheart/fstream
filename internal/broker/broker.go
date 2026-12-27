package broker

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/httpx"
	"github.com/youyou-myheart/fstore-rsm/pkg/lru"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

// Record is one immutable message stored in an FStream topic partition.
type Record struct {
	Offset      uint64            `json:"offset"`
	TimestampMS int64             `json:"timestamp_ms"`
	DeliverAtMS int64             `json:"deliver_at_ms,omitempty"` // optional delayed visibility timestamp
	Key         []byte            `json:"key,omitempty"`
	Value       []byte            `json:"value"`
	Headers     map[string]string `json:"headers,omitempty"`
}

// SealedSegment points to an immutable historical segment Blob in FStore (Hot or Cold EC).
type SealedSegment struct {
	BaseOffset    uint64       `json:"base_offset"`
	EndOffset     uint64       `json:"end_offset"` // inclusive
	MinTS         int64        `json:"min_ts,omitempty"`
	MaxTS         int64        `json:"max_ts,omitempty"`
	BlobSeqID     uint64       `json:"blob_seq_id"`
	Tier          storage.Tier `json:"tier"`
	ByteLength    uint64       `json:"byte_length"`
	RecordCount   int          `json:"record_count"`
	SealedUnixMS  int64        `json:"sealed_unix_ms,omitempty"`
}

type TopicConfig struct {
	Name           string `json:"name"`
	Partitions     int    `json:"partitions"`
	SealRecords    int    `json:"seal_records,omitempty"`    // trigger async hot->cold segment sealing
	AutoTierCold   bool   `json:"auto_tier_cold,omitempty"`
	RetentionMS    int64  `json:"retention_ms,omitempty"`    // drop sealed segments older than TTL (0=forever)
	RetentionBytes int64  `json:"retention_bytes,omitempty"` // drop oldest sealed segments exceeding cap (0=unlimited)
	CreatedUnixMS  int64  `json:"created_unix_ms"`
}

// ConsumerGroupState tracks membership, generation, sticky partition assignment, and committed offsets.
type ConsumerGroupState struct {
	Group            string            `json:"group"`
	Topic            string            `json:"topic,omitempty"`
	Generation       uint64            `json:"generation"`
	SessionTimeoutMS int64             `json:"session_timeout_ms,omitempty"`
	Members          map[string]int64  `json:"members"`     // memberID -> last heartbeat unix ms
	Assignments      map[string][]int  `json:"assignments"` // memberID -> partition IDs
	Offsets          map[string]uint64 `json:"offsets"`     // "topic:partition" -> next offset to consume
}

type partOp struct {
	Kind           string         `json:"kind"` // "append" | "seal" | "trim"
	Records        []Record       `json:"records,omitempty"`
	Segment        *SealedSegment `json:"segment,omitempty"`
	TrimBeforeBlob []uint64       `json:"trim_blobs,omitempty"`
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
		cut := 0
		for cut < len(f.hot) && f.hot[cut].Offset <= seg.EndOffset {
			cut++
		}
		if cut > 0 {
			f.hot = append([]Record(nil), f.hot[cut:]...)
		}
		return nil, nil

	case "trim":
		drop := make(map[uint64]bool, len(op.TrimBeforeBlob))
		for _, id := range op.TrimBeforeBlob {
			drop[id] = true
		}
		kept := f.segments[:0]
		for _, seg := range f.segments {
			if !drop[seg.BlobSeqID] {
				kept = append(kept, seg)
			}
		}
		f.segments = append([]SealedSegment(nil), kept...)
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
	topic   string
	id      int
	cfg     TopicConfig
	fsm     *partitionFSM
	engine  *rsm.Engine
	sealing atomic.Bool // deduplicates async background seal requests
}

type sealTask struct {
	topic     string
	partition int
	coldTier  bool
}

// Broker manages Topics, Partitions (each backed by an independent fstore-rsm Engine),
// Async Hot-to-Cold EC Segment Tiering, TTL/Byte Retention GC, Sticky Consumer Groups,
// Multi-Broker Leader Redirects, and FST2 Indexed Cold Segment Reads.
type Broker struct {
	backend       storage.Backend
	catalogGroup  storage.Group
	nodeID        string
	address       string
	authFactory   func(domain string) (authority.Authority, error)
	sessionTTLMS  int64
	clusterMode   bool
	proxyToLeader bool
	brokerTTLMS   int64
	mw            *httpx.Middleware

	mu            sync.RWMutex
	topics        map[string]TopicConfig
	partitions    map[string][]*partitionHandle
	segCache      *lru.Cache[uint64, []Record]
	sealCh        chan sealTask
	stopCh        chan struct{}
	wg            sync.WaitGroup
	reqSeq        atomic.Uint64
	totalProduced atomic.Uint64
	totalConsumed atomic.Uint64
	totalTiered   atomic.Uint64
	totalTrimmed  atomic.Uint64
}

type Options struct {
	Backend                storage.Backend
	NodeID                 string
	Address                string
	AuthFactory            func(domain string) (authority.Authority, error) // optional custom FHA factory
	SegCacheMaxItems       int                                              // default 128
	SegCacheMaxBytes       int64                                            // default 64 MiB
	SessionTimeout         time.Duration                                    // consumer group heartbeat TTL (default 30s)
	RetentionSweepInterval time.Duration                                    // periodic retention GC (0 = manual)
	ClusterMode            bool                                             // enable multi-broker Rendezvous partition ownership
	ProxyToLeader          bool                                             // transparently reverse-proxy non-leader HTTP calls instead of 307
	BrokerTTL              time.Duration                                    // cluster broker heartbeat TTL (default 15s)
	ReconcileInterval      time.Duration                                    // cluster rebalance poll interval (default 2s in ClusterMode)
	HTTPConfig             httpx.Config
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
	if o.SegCacheMaxItems <= 0 {
		o.SegCacheMaxItems = 128
	}
	if o.SegCacheMaxBytes <= 0 {
		o.SegCacheMaxBytes = 64 << 20
	}
	if o.SessionTimeout <= 0 {
		o.SessionTimeout = 30 * time.Second
	}
	if o.BrokerTTL <= 0 {
		o.BrokerTTL = 15 * time.Second
	}
	if o.HTTPConfig.Service == "" {
		o.HTTPConfig.Service = "fstream_broker"
	}
	b := &Broker{
		backend:       o.Backend,
		catalogGroup:  o.Backend.Group([]byte("fstream-catalog")),
		nodeID:        o.NodeID,
		address:       o.Address,
		authFactory:   o.AuthFactory,
		sessionTTLMS:  o.SessionTimeout.Milliseconds(),
		clusterMode:   o.ClusterMode,
		proxyToLeader: o.ProxyToLeader,
		brokerTTLMS:   o.BrokerTTL.Milliseconds(),
		mw:            httpx.NewMiddleware(o.HTTPConfig),
		topics:        make(map[string]TopicConfig),
		partitions:    make(map[string][]*partitionHandle),
		segCache:      lru.New[uint64, []Record](o.SegCacheMaxItems, o.SegCacheMaxBytes),
		sealCh:        make(chan sealTask, 256),
		stopCh:        make(chan struct{}),
	}
	if o.ClusterMode {
		if err := b.ReconcileCluster(ctx); err != nil {
			return nil, err
		}
		interval := o.ReconcileInterval
		if interval <= 0 {
			interval = 2 * time.Second
		}
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			t := time.NewTicker(interval)
			defer t.Stop()
			for {
				select {
				case <-b.stopCh:
					return
				case <-t.C:
					rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_ = b.ReconcileCluster(rctx)
					cancel()
				}
			}
		}()
	} else {
		if err := b.recoverCatalog(ctx); err != nil {
			return nil, err
		}
	}
	b.wg.Add(1)
	go b.asyncSealLoop()
	if o.RetentionSweepInterval > 0 {
		b.wg.Add(1)
		go b.retentionLoop(o.RetentionSweepInterval)
	}
	return b, nil
}

func (b *Broker) asyncSealLoop() {
	defer b.wg.Done()
	for {
		select {
		case <-b.stopCh:
			return
		case task := <-b.sealCh:
			sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			_, _ = b.SealAndTierPartition(sctx, task.topic, task.partition, task.coldTier)
			cancel()
			if ph, err := b.getPartition(task.topic, task.partition); err == nil {
				ph.sealing.Store(false)
			}
		}
	}
}

func (b *Broker) retentionLoop(interval time.Duration) {
	defer b.wg.Done()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-b.stopCh:
			return
		case <-t.C:
			rctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			for _, tc := range b.ListTopics() {
				if tc.RetentionMS <= 0 && tc.RetentionBytes <= 0 {
					continue
				}
				for p := 0; p < tc.Partitions; p++ {
					_, _ = b.EnforceRetention(rctx, tc.Name, p)
				}
			}
			cancel()
		}
	}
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
	if b.clusterMode {
		return b.ReconcileCluster(ctx)
	}
	handles := make([]*partitionHandle, cfg.Partitions)
	for p := 0; p < cfg.Partitions; p++ {
		ph, err := b.openSinglePartition(ctx, cfg, p)
		if err != nil {
			return err
		}
		handles[p] = ph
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
	if parts[partition] == nil {
		return nil, authority.ErrNotLeader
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
// Auto-sealing into Cold EC Segment Blobs is dispatched asynchronously so Produce tail latency stays flat.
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

	// Trigger non-blocking async background sealing once hot ring crosses threshold!
	ph.fsm.mu.RLock()
	hotCount := len(ph.fsm.hot)
	ph.fsm.mu.RUnlock()
	if ph.cfg.SealRecords > 0 && hotCount >= ph.cfg.SealRecords {
		if ph.sealing.CompareAndSwap(false, true) {
			select {
			case b.sealCh <- sealTask{topic: topic, partition: partition, coldTier: ph.cfg.AutoTierCold}:
			default:
				ph.sealing.Store(false)
			}
		}
	}
	return partition, baseOffset, nil
}

// SendToDLQ routes a failed record to "<sourceTopic>.dlq" (auto-creating the DLQ topic if absent).
func (b *Broker) SendToDLQ(ctx context.Context, sourceTopic string, rec Record, reason string) (uint64, error) {
	dlqTopic := sourceTopic + ".dlq"
	if _, err := b.CreateTopic(ctx, TopicConfig{Name: dlqTopic, Partitions: 1, SealRecords: 1024, AutoTierCold: true}); err != nil {
		return 0, err
	}
	hdrs := make(map[string]string, len(rec.Headers)+2)
	for k, v := range rec.Headers {
		hdrs[k] = v
	}
	hdrs["x-dlq-source-topic"] = sourceTopic
	hdrs["x-dlq-reason"] = reason
	rec.Headers = hdrs
	rec.DeliverAtMS = 0
	_, off, err := b.Produce(ctx, dlqTopic, 0, "", []Record{rec})
	return off, err
}

// SealAndTierPartition flushes currently buffered hot records into a compressed FST2
// indexed immutable FStore Blob (in Cold RS EC Space if coldTier==true and backend supports it),
// checkpoints RSM metadata, and evicts the sealed records from hot RAM.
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

	raw := EncodeSegmentIndexed(snapshotHot, 64)
	tier := storage.TierHot
	if coldTier && b.backend.HasColdTier() {
		tier = storage.TierCold
	}
	minTS, maxTS := snapshotHot[0].TimestampMS, snapshotHot[0].TimestampMS
	for _, r := range snapshotHot[1:] {
		if r.TimestampMS < minTS {
			minTS = r.TimestampMS
		}
		if r.TimestampMS > maxTS {
			maxTS = r.TimestampMS
		}
	}
	segName := fmt.Sprintf("fstream-seg-%s-p%d-%d-%d-%d",
		topic, partition, snapshotHot[0].Offset, snapshotHot[len(snapshotHot)-1].Offset, time.Now().UnixNano())
	seqID, err := b.backend.PutImmutableBlob(ctx, tier, segName, segName, raw)
	if err != nil {
		return nil, err
	}
	b.segCache.Put(seqID, snapshotHot, estimateRecordsBytes(snapshotHot))

	seg := SealedSegment{
		BaseOffset:   snapshotHot[0].Offset,
		EndOffset:    snapshotHot[len(snapshotHot)-1].Offset,
		MinTS:        minTS,
		MaxTS:        maxTS,
		BlobSeqID:    seqID,
		Tier:         tier,
		ByteLength:   uint64(len(raw)),
		RecordCount:  len(snapshotHot),
		SealedUnixMS: time.Now().UnixMilli(),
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

// EnforceRetention trims sealed segments violating the topic's RetentionMS or RetentionBytes
// and physically deletes the reclaimed FStore Hot/Cold Segment Blobs.
func (b *Broker) EnforceRetention(ctx context.Context, topic string, partition int) (int, error) {
	ph, err := b.getPartition(topic, partition)
	if err != nil {
		return 0, err
	}
	cfg := ph.cfg
	if cfg.RetentionMS <= 0 && cfg.RetentionBytes <= 0 {
		return 0, nil
	}
	nowMS := time.Now().UnixMilli()

	ph.fsm.mu.RLock()
	segs := append([]SealedSegment(nil), ph.fsm.segments...)
	ph.fsm.mu.RUnlock()
	if len(segs) == 0 {
		return 0, nil
	}

	var toDrop []SealedSegment
	var totalBytes int64
	for _, s := range segs {
		totalBytes += int64(s.ByteLength)
	}
	for _, s := range segs {
		expiredTTL := cfg.RetentionMS > 0 && s.SealedUnixMS > 0 && (nowMS-s.SealedUnixMS) >= cfg.RetentionMS
		overBytes := cfg.RetentionBytes > 0 && totalBytes > cfg.RetentionBytes
		if expiredTTL || overBytes {
			toDrop = append(toDrop, s)
			totalBytes -= int64(s.ByteLength)
		}
	}
	if len(toDrop) == 0 {
		return 0, nil
	}
	dropIDs := make([]uint64, len(toDrop))
	for i, s := range toDrop {
		dropIDs[i] = s.BlobSeqID
	}
	opRaw, _ := json.Marshal(partOp{Kind: "trim", TrimBeforeBlob: dropIDs})
	if _, _, err := ph.engine.Submit(ctx, b.nextReq("trim"), opRaw); err != nil {
		return 0, err
	}
	for _, s := range toDrop {
		b.segCache.Delete(s.BlobSeqID)
		_ = b.backend.DeleteBlob(ctx, s.Tier, s.BlobSeqID)
	}
	b.totalTrimmed.Add(uint64(len(toDrop)))
	return len(toDrop), nil
}

// OffsetForTime returns the earliest offset in (topic, partition) whose TimestampMS >= tsMS.
func (b *Broker) OffsetForTime(ctx context.Context, topic string, partition int, tsMS int64) (uint64, error) {
	ph, err := b.getPartition(topic, partition)
	if err != nil {
		return 0, err
	}
	var segs []SealedSegment
	var hot []Record
	var nextOff uint64
	if err := ph.engine.Read(ctx, func() error {
		ph.fsm.mu.RLock()
		defer ph.fsm.mu.RUnlock()
		nextOff = ph.fsm.nextOffset
		segs = append(segs, ph.fsm.segments...)
		hot = append(hot, ph.fsm.hot...)
		return nil
	}); err != nil {
		return 0, err
	}
	for _, seg := range segs {
		if seg.MaxTS > 0 && seg.MaxTS < tsMS {
			continue
		}
		recs, err := b.loadSealedSegment(ctx, seg)
		if err != nil {
			return 0, err
		}
		for _, r := range recs {
			if r.TimestampMS >= tsMS {
				return r.Offset, nil
			}
		}
	}
	for _, r := range hot {
		if r.TimestampMS >= tsMS {
			return r.Offset, nil
		}
	}
	return nextOff, nil
}

// PartitionOffsets returns (earliestOffset, latestNextOffset) for Kafka ListOffsets / diagnostics.
func (b *Broker) PartitionOffsets(ctx context.Context, topic string, partition int) (uint64, uint64, error) {
	ph, err := b.getPartition(topic, partition)
	if err != nil {
		return 0, 0, err
	}
	var earliest, latest uint64
	err = ph.engine.Read(ctx, func() error {
		ph.fsm.mu.RLock()
		defer ph.fsm.mu.RUnlock()
		latest = ph.fsm.nextOffset
		if len(ph.fsm.segments) > 0 {
			earliest = ph.fsm.segments[0].BaseOffset
		} else if len(ph.fsm.hot) > 0 {
			earliest = ph.fsm.hot[0].Offset
		} else {
			earliest = latest
		}
		return nil
	})
	return earliest, latest, err
}

// Consume fetches up to limit visible records starting at offset, transparently bridging
// sealed FST2 indexed Cold EC Blobs (via LRU cache or sparse-index Range-Read) and live hot records.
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
		nowMS := time.Now().UnixMilli()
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
			for _, rec := range ph.fsm.hot {
				if rec.Offset >= offset && (rec.DeliverAtMS == 0 || rec.DeliverAtMS <= nowMS) {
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

		if len(segs) > 0 {
			var hist []Record
			for _, seg := range segs {
				need := limit - len(hist)
				if need <= 0 {
					break
				}
				// Fast path 1: LRU cache hit
				if cached, ok := b.segCache.Get(seg.BlobSeqID); ok {
					idx := sort.Search(len(cached), func(i int) bool { return cached[i].Offset >= offset })
					for ; idx < len(cached) && len(hist) < limit; idx++ {
						r := cached[idx]
						if r.DeliverAtMS == 0 || r.DeliverAtMS <= nowMS {
							hist = append(hist, r)
						}
					}
					continue
				}
				// Fast path 2: FST2 sparse-index Range-Read (avoids reading whole large Cold EC Blob!)
				if seg.ByteLength > 32<<10 {
					if partRecs, usedIndex, rerr := ReadSegmentRange(ctx, b.backend, seg.Tier, seg.BlobSeqID, seg.ByteLength, offset, need); rerr == nil && usedIndex {
						for _, r := range partRecs {
							if r.DeliverAtMS == 0 || r.DeliverAtMS <= nowMS {
								hist = append(hist, r)
							}
						}
						continue
					}
				}
				segRecs, rerr := b.loadSealedSegment(ctx, seg)
				if rerr != nil {
					return nil, 0, fmt.Errorf("read sealed segment blob %d (%s): %w", seg.BlobSeqID, seg.Tier, rerr)
				}
				idx := sort.Search(len(segRecs), func(i int) bool { return segRecs[i].Offset >= offset })
				for ; idx < len(segRecs) && len(hist) < limit; idx++ {
					r := segRecs[idx]
					if r.DeliverAtMS == 0 || r.DeliverAtMS <= nowMS {
						hist = append(hist, r)
					}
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

func estimateRecordsBytes(recs []Record) int64 {
	var total int64 = 64
	for _, r := range recs {
		total += int64(48 + len(r.Key) + len(r.Value))
	}
	return total
}

func (b *Broker) loadSealedSegment(ctx context.Context, seg SealedSegment) ([]Record, error) {
	if recs, ok := b.segCache.Get(seg.BlobSeqID); ok {
		return recs, nil
	}
	raw, err := b.backend.ReadBlob(ctx, seg.Tier, seg.BlobSeqID)
	if err != nil {
		return nil, err
	}
	var recs []Record
	switch {
	case len(raw) >= 4 && string(raw[:4]) == segMagicV2:
		recs, err = DecodeSegmentIndexed(raw)
	case len(raw) >= 4 && string(raw[:4]) == segMagic:
		recs, err = DecodeRecordsBinary(raw)
	default:
		err = json.Unmarshal(raw, &recs)
	}
	if err != nil {
		return nil, err
	}
	b.segCache.Put(seg.BlobSeqID, recs, estimateRecordsBytes(recs))
	return recs, nil
}

func (b *Broker) cgGroup(group string) storage.Group {
	return b.backend.Group([]byte("fstream-cg:" + group))
}

// stickyRebalance preserves existing partition ownership for surviving members
// and balances remaining partitions evenly to minimize consumer churn.
func stickyRebalance(members []string, numPartitions int, prev map[string][]int) map[string][]int {
	sort.Strings(members)
	out := make(map[string][]int, len(members))
	if len(members) == 0 {
		return out
	}
	memberSet := make(map[string]bool, len(members))
	for _, m := range members {
		memberSet[m] = true
		out[m] = nil
	}
	targetMax := (numPartitions + len(members) - 1) / len(members)
	assigned := make([]bool, numPartitions)
	for _, m := range members {
		for _, p := range prev[m] {
			if p >= 0 && p < numPartitions && !assigned[p] && len(out[m]) < targetMax {
				out[m] = append(out[m], p)
				assigned[p] = true
			}
		}
	}
	for p := 0; p < numPartitions; p++ {
		if assigned[p] {
			continue
		}
		// Pick member with fewest partitions so far
		best := members[0]
		for _, m := range members[1:] {
			if len(out[m]) < len(out[best]) {
				best = m
			}
		}
		out[best] = append(out[best], p)
	}
	for m := range out {
		sort.Ints(out[m])
	}
	return out
}

func (b *Broker) pruneExpiredMembers(st *ConsumerGroupState, nowMS int64) bool {
	ttl := st.SessionTimeoutMS
	if ttl <= 0 {
		ttl = b.sessionTTLMS
	}
	changed := false
	for m, last := range st.Members {
		if nowMS-last > ttl {
			delete(st.Members, m)
			changed = true
		}
	}
	return changed
}

// JoinGroup registers a consumer member, prunes expired sessions, and runs Sticky Rebalance.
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
	for attempt := 0; attempt < 6; attempt++ {
		raw, exists, err := g.Get(ctx, key)
		if err != nil {
			return ConsumerGroupState{}, err
		}
		st := ConsumerGroupState{
			Group:            group,
			Topic:            topic,
			SessionTimeoutMS: b.sessionTTLMS,
			Members:          make(map[string]int64),
			Assignments:      make(map[string][]int),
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
		nowMS := time.Now().UnixMilli()
		if st.Members == nil {
			st.Members = make(map[string]int64)
		}
		b.pruneExpiredMembers(&st, nowMS)
		st.Topic = topic
		st.SessionTimeoutMS = b.sessionTTLMS
		st.Generation++
		st.Members[memberID] = nowMS

		members := make([]string, 0, len(st.Members))
		for m := range st.Members {
			members = append(members, m)
		}
		st.Assignments = stickyRebalance(members, tcfg.Partitions, st.Assignments)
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
			return b.attachGroupOffsets(ctx, group, st)
		}
	}
	return ConsumerGroupState{}, storage.ErrConflict
}

// Heartbeat refreshes a consumer member's liveness timestamp and rebalances if peers expired.
func (b *Broker) Heartbeat(ctx context.Context, group, memberID string) (ConsumerGroupState, error) {
	g := b.cgGroup(group)
	key := []byte("state")
	for attempt := 0; attempt < 6; attempt++ {
		raw, exists, err := g.Get(ctx, key)
		if err != nil {
			return ConsumerGroupState{}, err
		}
		if !exists {
			return ConsumerGroupState{}, storage.ErrNotFound
		}
		var st ConsumerGroupState
		if err := json.Unmarshal(raw, &st); err != nil {
			return ConsumerGroupState{}, err
		}
		nowMS := time.Now().UnixMilli()
		if st.Members == nil {
			st.Members = make(map[string]int64)
		}
		st.Members[memberID] = nowMS
		pruned := b.pruneExpiredMembers(&st, nowMS)
		if pruned {
			st.Generation++
			b.mu.RLock()
			tcfg, ok := b.topics[st.Topic]
			b.mu.RUnlock()
			if ok {
				members := make([]string, 0, len(st.Members))
				for m := range st.Members {
					members = append(members, m)
				}
				st.Assignments = stickyRebalance(members, tcfg.Partitions, st.Assignments)
			}
		}
		nextRaw, _ := json.Marshal(st)
		res, err := g.ConditionalWrite(ctx, b.nextReq("cg-hb"),
			[]storage.Compare{{Key: key, Exists: storage.BoolPtr(true), Value: raw, CompareValue: true}},
			[]storage.Mutation{{Key: key, Value: nextRaw}},
			nil,
		)
		if err != nil {
			return ConsumerGroupState{}, err
		}
		if res.Matched {
			return b.attachGroupOffsets(ctx, group, st)
		}
	}
	return ConsumerGroupState{}, storage.ErrConflict
}

// LeaveGroup explicitly removes a consumer member and immediately triggers sticky rebalance.
func (b *Broker) LeaveGroup(ctx context.Context, group, memberID string) (ConsumerGroupState, error) {
	g := b.cgGroup(group)
	key := []byte("state")
	for attempt := 0; attempt < 6; attempt++ {
		raw, exists, err := g.Get(ctx, key)
		if err != nil {
			return ConsumerGroupState{}, err
		}
		if !exists {
			return ConsumerGroupState{}, storage.ErrNotFound
		}
		var st ConsumerGroupState
		if err := json.Unmarshal(raw, &st); err != nil {
			return ConsumerGroupState{}, err
		}
		delete(st.Members, memberID)
		st.Generation++
		b.mu.RLock()
		tcfg, ok := b.topics[st.Topic]
		b.mu.RUnlock()
		if ok {
			members := make([]string, 0, len(st.Members))
			for m := range st.Members {
				members = append(members, m)
			}
			st.Assignments = stickyRebalance(members, tcfg.Partitions, st.Assignments)
		}
		nextRaw, _ := json.Marshal(st)
		res, err := g.ConditionalWrite(ctx, b.nextReq("cg-leave"),
			[]storage.Compare{{Key: key, Exists: storage.BoolPtr(true), Value: raw, CompareValue: true}},
			[]storage.Mutation{{Key: key, Value: nextRaw}},
			nil,
		)
		if err != nil {
			return ConsumerGroupState{}, err
		}
		if res.Matched {
			return b.attachGroupOffsets(ctx, group, st)
		}
	}
	return ConsumerGroupState{}, storage.ErrConflict
}

// CommitOffset writes each partition's offset to its own FMeta sub-key ("offset/<topic>/<partition>")
// so concurrent consumers across partitions never contend on a single group state CAS key!
func (b *Broker) CommitOffset(ctx context.Context, group, topic string, partition int, nextOffset uint64) error {
	g := b.cgGroup(group)
	key := []byte(fmt.Sprintf("offset/%s/%d", topic, partition))
	_, err := g.Write(ctx, b.nextReq("cg-commit"), []storage.Mutation{
		{Key: key, Value: []byte(strconv.FormatUint(nextOffset, 10))},
	})
	return err
}

func (b *Broker) attachGroupOffsets(ctx context.Context, group string, st ConsumerGroupState) (ConsumerGroupState, error) {
	if st.Offsets == nil {
		st.Offsets = make(map[string]uint64)
	}
	rows, err := b.cgGroup(group).Scan(ctx, storage.ScanOptions{Prefix: []byte("offset/"), Limit: 1024})
	if err != nil {
		return st, err
	}
	for _, r := range rows {
		rest := strings.TrimPrefix(string(r.Key), "offset/")
		if idx := strings.LastIndexByte(rest, '/'); idx > 0 {
			topic := rest[:idx]
			part := rest[idx+1:]
			if v, perr := strconv.ParseUint(string(r.Value), 10, 64); perr == nil {
				st.Offsets[topic+":"+part] = v
			}
		}
	}
	return st, nil
}

func (b *Broker) GroupState(ctx context.Context, group string) (ConsumerGroupState, error) {
	raw, ok, err := b.cgGroup(group).Get(ctx, []byte("state"))
	if err != nil {
		return ConsumerGroupState{}, err
	}
	st := ConsumerGroupState{
		Group:       group,
		Members:     make(map[string]int64),
		Assignments: make(map[string][]int),
		Offsets:     make(map[string]uint64),
	}
	if ok {
		if err := json.Unmarshal(raw, &st); err != nil {
			return ConsumerGroupState{}, err
		}
	}
	st, err = b.attachGroupOffsets(ctx, group, st)
	if err != nil {
		return ConsumerGroupState{}, err
	}
	if !ok && len(st.Offsets) == 0 {
		return ConsumerGroupState{}, storage.ErrNotFound
	}
	return st, nil
}

func (b *Broker) Close(ctx context.Context) error {
	select {
	case <-b.stopCh:
	default:
		close(b.stopCh)
	}
	b.wg.Wait()

	b.mu.Lock()
	all := make([]*partitionHandle, 0)
	for _, parts := range b.partitions {
		for _, ph := range parts {
			if ph != nil {
				all = append(all, ph)
			}
		}
	}
	b.mu.Unlock()
	if b.clusterMode {
		_ = b.DeregisterBroker(ctx)
	}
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
	select {
	case <-b.stopCh:
	default:
		close(b.stopCh)
	}
	b.wg.Wait()

	b.mu.Lock()
	all := make([]*partitionHandle, 0)
	for _, parts := range b.partitions {
		for _, ph := range parts {
			if ph != nil {
				all = append(all, ph)
			}
		}
	}
	b.mu.Unlock()
	for _, ph := range all {
		ph.engine.SimulateCrash()
	}
}

func (b *Broker) writeLeaderRedirectOrError(w http.ResponseWriter, r *http.Request, topic string, p int, err error, fallbackCode int, bodyBytes []byte) {
	if errors.Is(err, authority.ErrNotLeader) || errors.Is(err, authority.ErrStaleTerm) || errors.Is(err, storage.ErrConflict) {
		leaderAddr := b.findLeaderAddress(r.Context(), topic, p)
		if leaderAddr != "" && leaderAddr != b.address {
			if b.proxyToLeader && r.Header.Get("X-FStream-Forwarded-By") == "" {
				if b.proxyHTTPRequest(w, r, leaderAddr, bodyBytes) {
					return
				}
			}
			target := leaderAddr
			if !strings.HasPrefix(target, "http://") && !strings.HasPrefix(target, "https://") {
				target = "http://" + target
			}
			w.Header().Set("X-FStream-Leader", leaderAddr)
			w.Header().Set("Location", target+r.URL.RequestURI())
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
	}
	http.Error(w, err.Error(), fallbackCode)
}

func (b *Broker) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","service":"fstream-broker"}`))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		cs := b.segCache.Stats()
		fmt.Fprintf(w, "fstream_produced_records_total %d\n", b.totalProduced.Load())
		fmt.Fprintf(w, "fstream_consumed_records_total %d\n", b.totalConsumed.Load())
		fmt.Fprintf(w, "fstream_cold_tiered_segments_total %d\n", b.totalTiered.Load())
		fmt.Fprintf(w, "fstream_retention_trimmed_segments_total %d\n", b.totalTrimmed.Load())
		fmt.Fprintf(w, "fstream_seg_cache_hits_total %d\n", cs.Hits)
		fmt.Fprintf(w, "fstream_seg_cache_misses_total %d\n", cs.Misses)
		fmt.Fprintf(w, "fstream_seg_cache_bytes %d\n", cs.Bytes)
		b.mw.WritePrometheusMetrics(w)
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
	mux.HandleFunc("GET /v1/cluster/brokers", func(w http.ResponseWriter, r *http.Request) {
		live, err := b.LiveBrokers(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"brokers": live})
	})
	mux.HandleFunc("GET /v1/cluster/placement", func(w http.ResponseWriter, r *http.Request) {
		pm, err := b.PlacementMap(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"placement": pm})
	})
	mux.HandleFunc("POST /v1/topics/{topic}/produce", func(w http.ResponseWriter, r *http.Request) {
		rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var req struct {
			Partition *int     `json:"partition,omitempty"`
			RequestID string   `json:"request_id,omitempty"`
			Records   []Record `json:"records"`
		}
		if err := json.Unmarshal(rawBody, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		p := -1
		if req.Partition != nil {
			p = *req.Partition
		}
		topic := r.PathValue("topic")
		part, base, err := b.Produce(r.Context(), topic, p, req.RequestID, req.Records)
		if err != nil {
			rp := p
			if rp < 0 && len(req.Records) > 0 {
				b.mu.RLock()
				n := len(b.partitions[topic])
				b.mu.RUnlock()
				rp = routePartition(req.Records[0].Key, n)
			}
			if rp < 0 {
				rp = 0
			}
			b.writeLeaderRedirectOrError(w, r, topic, rp, err, http.StatusBadRequest, rawBody)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"topic":       topic,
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
		topic := r.PathValue("topic")
		recs, highWatermark, err := b.Consume(r.Context(), topic, p, off, limit, time.Duration(waitMS)*time.Millisecond)
		if err != nil {
			b.writeLeaderRedirectOrError(w, r, topic, p, err, http.StatusNotFound, nil)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"records":        recs,
			"high_watermark": highWatermark,
		})
	})
	mux.HandleFunc("GET /v1/topics/{topic}/partitions/{p}/subscribe", func(w http.ResponseWriter, r *http.Request) {
		p, err := strconv.Atoi(r.PathValue("p"))
		if err != nil {
			http.Error(w, "invalid partition", http.StatusBadRequest)
			return
		}
		off, _ := strconv.ParseUint(r.URL.Query().Get("offset"), 10, 64)
		maxEvents, _ := strconv.Atoi(r.URL.Query().Get("max_events"))
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		flusher, _ := w.(http.Flusher)
		sent := 0
		for {
			recs, _, cerr := b.Consume(r.Context(), r.PathValue("topic"), p, off, 64, 1500*time.Millisecond)
			if cerr != nil {
				return
			}
			for _, rec := range recs {
				raw, _ := json.Marshal(rec)
				fmt.Fprintf(w, "id: %d\ndata: %s\n\n", rec.Offset, raw)
				off = rec.Offset + 1
				sent++
				if maxEvents > 0 && sent >= maxEvents {
					if flusher != nil {
						flusher.Flush()
					}
					return
				}
			}
			if flusher != nil {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
				return
			default:
			}
		}
	})
	mux.HandleFunc("GET /v1/topics/{topic}/partitions/{p}/offset-for-time", func(w http.ResponseWriter, r *http.Request) {
		p, err := strconv.Atoi(r.PathValue("p"))
		if err != nil {
			http.Error(w, "invalid partition", http.StatusBadRequest)
			return
		}
		tsMS, _ := strconv.ParseInt(r.URL.Query().Get("ts_ms"), 10, 64)
		off, err := b.OffsetForTime(r.Context(), r.PathValue("topic"), p, tsMS)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"offset": off})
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
	mux.HandleFunc("POST /v1/topics/{topic}/partitions/{p}/retention", func(w http.ResponseWriter, r *http.Request) {
		p, err := strconv.Atoi(r.PathValue("p"))
		if err != nil {
			http.Error(w, "invalid partition", http.StatusBadRequest)
			return
		}
		trimmed, err := b.EnforceRetention(r.Context(), r.PathValue("topic"), p)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"trimmed_segments": trimmed})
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
	mux.HandleFunc("POST /v1/groups/{group}/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			MemberID string `json:"member_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		st, err := b.Heartbeat(r.Context(), r.PathValue("group"), req.MemberID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("POST /v1/groups/{group}/leave", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			MemberID string `json:"member_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		st, err := b.LeaveGroup(r.Context(), r.PathValue("group"), req.MemberID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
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
	return b.mw.Wrap(mux)
}
