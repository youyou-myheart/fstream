package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

// BrokerNode represents a registered broker in the multi-node FStream cluster.
type BrokerNode struct {
	NodeID     string `json:"node_id"`
	Address    string `json:"address"`
	LastSeenMS int64  `json:"last_seen_ms"`
}

func (b *Broker) clusterGroup() storage.Group {
	return b.backend.Group([]byte("fstream-cluster"))
}

// RegisterBroker publishes/refreshes this broker's heartbeat in FMeta cluster membership.
func (b *Broker) RegisterBroker(ctx context.Context) error {
	node := BrokerNode{
		NodeID:     b.nodeID,
		Address:    b.address,
		LastSeenMS: time.Now().UnixMilli(),
	}
	raw, _ := json.Marshal(node)
	_, err := b.clusterGroup().Write(ctx, b.nextReq("broker-hb"), []storage.Mutation{
		{Key: []byte("broker/" + b.nodeID), Value: raw},
	})
	return err
}

// DeregisterBroker removes this broker from cluster membership on graceful shutdown.
func (b *Broker) DeregisterBroker(ctx context.Context) error {
	_, err := b.clusterGroup().Write(ctx, b.nextReq("broker-bye"), []storage.Mutation{
		{Key: []byte("broker/" + b.nodeID), Delete: true},
	})
	return err
}

// LiveBrokers returns all healthy brokers whose last heartbeat is within brokerTTLMS.
func (b *Broker) LiveBrokers(ctx context.Context) ([]BrokerNode, error) {
	rows, err := b.clusterGroup().Scan(ctx, storage.ScanOptions{Prefix: []byte("broker/"), Limit: 256})
	if err != nil {
		return nil, err
	}
	nowMS := time.Now().UnixMilli()
	ttl := b.brokerTTLMS
	if ttl <= 0 {
		ttl = 15000
	}
	var live []BrokerNode
	for _, r := range rows {
		var n BrokerNode
		if json.Unmarshal(r.Value, &n) == nil && n.NodeID != "" && (nowMS-n.LastSeenMS) <= ttl {
			live = append(live, n)
		}
	}
	sort.Slice(live, func(i, j int) bool { return live[i].NodeID < live[j].NodeID })
	return live, nil
}

// RendezvousOwner deterministically assigns (topic, partition) to one live broker
// using Highest Random Weight (Rendezvous) hashing so broker joins/leaves minimize movement.
func RendezvousOwner(topic string, partition int, brokers []BrokerNode) (BrokerNode, bool) {
	if len(brokers) == 0 {
		return BrokerNode{}, false
	}
	var best BrokerNode
	var bestScore uint64
	for i, br := range brokers {
		h := fnv.New64a()
		_, _ = fmt.Fprintf(h, "%s:%d:%s", topic, partition, br.NodeID)
		score := h.Sum64()
		if i == 0 || score > bestScore {
			bestScore = score
			best = br
		}
	}
	return best, true
}

// PlacementMap returns the current deterministic partition->owner map across all topics.
func (b *Broker) PlacementMap(ctx context.Context) (map[string]BrokerNode, error) {
	live, err := b.LiveBrokers(ctx)
	if err != nil {
		return nil, err
	}
	if len(live) == 0 {
		live = []BrokerNode{{NodeID: b.nodeID, Address: b.address}}
	}
	out := make(map[string]BrokerNode)
	for _, tc := range b.ListTopics() {
		for p := 0; p < tc.Partitions; p++ {
			if owner, ok := RendezvousOwner(tc.Name, p, live); ok {
				out[fmt.Sprintf("%s:%d", tc.Name, p)] = owner
			}
		}
	}
	return out, nil
}

// ReconcileCluster refreshes this broker's registration, scans the topic catalog,
// opens RSM engines ONLY for partitions assigned to this broker, and steps down from
// partitions now owned by another live broker.
func (b *Broker) ReconcileCluster(ctx context.Context) error {
	if err := b.RegisterBroker(ctx); err != nil {
		return err
	}
	live, err := b.LiveBrokers(ctx)
	if err != nil {
		return err
	}
	if len(live) == 0 {
		live = []BrokerNode{{NodeID: b.nodeID, Address: b.address}}
	}
	rows, err := b.catalogGroup.Scan(ctx, storage.ScanOptions{Prefix: []byte("topic/"), Limit: 1000})
	if err != nil {
		return err
	}
	for _, r := range rows {
		var cfg TopicConfig
		if json.Unmarshal(r.Value, &cfg) != nil {
			continue
		}
		b.mu.Lock()
		b.topics[cfg.Name] = cfg
		handles := b.partitions[cfg.Name]
		if len(handles) < cfg.Partitions {
			expanded := make([]*partitionHandle, cfg.Partitions)
			copy(expanded, handles)
			handles = expanded
			b.partitions[cfg.Name] = handles
		}
		b.mu.Unlock()

		for p := 0; p < cfg.Partitions; p++ {
			owner, ok := RendezvousOwner(cfg.Name, p, live)
			shouldOwn := !ok || owner.NodeID == b.nodeID

			b.mu.RLock()
			cur := b.partitions[cfg.Name][p]
			b.mu.RUnlock()

			if shouldOwn && cur == nil {
				ph, oerr := b.openSinglePartition(ctx, cfg, p)
				if oerr != nil {
					return oerr
				}
				b.mu.Lock()
				b.partitions[cfg.Name][p] = ph
				b.mu.Unlock()
			} else if !shouldOwn && cur != nil {
				b.mu.Lock()
				b.partitions[cfg.Name][p] = nil
				b.mu.Unlock()
				_ = cur.engine.Close(ctx)
			}
		}
	}
	return nil
}

func (b *Broker) openSinglePartition(ctx context.Context, cfg TopicConfig, p int) (*partitionHandle, error) {
	domain := fmt.Sprintf("fstream-%s-p%d", cfg.Name, p)
	var auth authority.Authority
	var err error
	if b.authFactory != nil {
		auth, err = b.authFactory(domain)
		if err != nil {
			return nil, err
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
		return nil, err
	}
	return &partitionHandle{
		topic:  cfg.Name,
		id:     p,
		cfg:    cfg,
		fsm:    fsm,
		engine: eng,
	}, nil
}

func (b *Broker) findLeaderAddress(ctx context.Context, topic string, p int) string {
	// 1. Check RSM Authority RootRecord directly for the partition domain
	domain := fmt.Sprintf("fstream-%s-p%d", topic, p)
	tmpAuth := authority.NewKV(authority.KVOptions{Backend: b.backend, Domain: domain, OwnerID: b.nodeID, Address: b.address})
	if rec, ok, err := tmpAuth.CurrentRoot(ctx, domain); err == nil && ok && rec.Address != "" && rec.Address != b.address {
		return rec.Address
	}
	// 2. Fallback to Rendezvous placement owner
	if live, err := b.LiveBrokers(ctx); err == nil {
		if owner, ok := RendezvousOwner(topic, p, live); ok && owner.Address != "" && owner.Address != b.address {
			return owner.Address
		}
	}
	return ""
}

func (b *Broker) proxyHTTPRequest(w http.ResponseWriter, r *http.Request, leaderAddr string, bodyBytes []byte) bool {
	target := leaderAddr
	if !strings.HasPrefix(target, "http://") && !strings.HasPrefix(target, "https://") {
		target = "http://" + target
	}
	var bodyReader io.Reader
	if len(bodyBytes) > 0 {
		bodyReader = strings.NewReader(string(bodyBytes))
	}
	preq, err := http.NewRequestWithContext(r.Context(), r.Method, target+r.URL.RequestURI(), bodyReader)
	if err != nil {
		return false
	}
	for k, vals := range r.Header {
		for _, v := range vals {
			preq.Header.Add(k, v)
		}
	}
	preq.Header.Set("X-FStream-Forwarded-By", b.nodeID)
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(preq)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("X-FStream-Proxied-To", leaderAddr)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
	return true
}
