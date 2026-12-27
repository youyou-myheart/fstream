package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/httpx"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/fstream/internal/broker"
)

func main() {
	listen := flag.String("listen", ":9200", "HTTP listen address")
	kafkaListen := flag.String("kafka-listen", "", "optional Kafka wire protocol TCP listen address (e.g. :9092)")
	nodeID := flag.String("node-id", "fstream-1", "broker node ID")
	master := flag.String("fstore-master", os.Getenv("FSTORE_MASTER"), "FStore FMaster endpoint (empty = memory backend)")
	hotPool := flag.String("fstore-hot-pool", os.Getenv("FSTORE_HOT_POOL"), "FStore hot pool name")
	coldPool := flag.String("fstore-cold-pool", os.Getenv("FSTORE_COLD_POOL"), "optional FStore cold EC pool name")
	authMode := flag.String("authority", "kv", "RSM authority mode: kv | fha")
	fhaShard := flag.Uint("fha-shard", 101, "FHA shard ID when --authority=fha")
	fhaVoters := flag.String("fha-voters", "", "comma-separated 5 FHA voter IDs when --authority=fha")
	fhaBootstrap := flag.Bool("fha-bootstrap", false, "bootstrap FHA group on startup")
	retentionSweep := flag.Duration("retention-sweep", 30*time.Second, "retention GC sweep interval")
	sessionTTL := flag.Duration("session-timeout", 30*time.Second, "consumer group heartbeat session timeout")
	clusterMode := flag.Bool("cluster-mode", false, "enable multi-broker Rendezvous partition placement controller")
	proxyToLeader := flag.Bool("proxy-to-leader", false, "transparently proxy non-leader HTTP requests to active leader")
	authToken := flag.String("auth-token", os.Getenv("API_AUTH_TOKEN"), "optional Bearer/API-Key auth token")
	rateRPS := flag.Float64("rate-limit-rps", 0, "optional per-tenant RPS rate limit (0=disabled)")
	tlsCert := flag.String("tls-cert", "", "optional TLS cert file")
	tlsKey := flag.String("tls-key", "", "optional TLS key file")
	flag.Parse()

	var backend storage.Backend
	var err error
	if *master != "" {
		backend, err = storage.OpenFStore(storage.FStoreOptions{
			Master:   *master,
			HotPool:  *hotPool,
			ColdPool: *coldPool,
		})
		if err != nil {
			log.Fatalf("open fstore backend: %v", err)
		}
	} else {
		backend = storage.NewMemory()
	}
	defer backend.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var authFactory func(domain string) (authority.Authority, error)
	if *authMode == "fha" {
		parts := strings.Split(*fhaVoters, ",")
		if len(parts) != 5 {
			log.Fatalf("--fha-voters requires 5 comma-separated voter IDs")
		}
		var voters [5]string
		copy(voters[:], parts)
		authFactory = func(domain string) (authority.Authority, error) {
			return authority.NewFHA(ctx, authority.FHAOptions{
				Master:                 *master,
				ShardID:                uint32(*fhaShard),
				Provision:              true,
				Bootstrap:              *fhaBootstrap,
				Group:                  fmt.Sprintf("fstream-%s", domain),
				NodeID:                 *nodeID,
				Address:                *listen,
				Voters:                 voters,
				AutoElection:           true,
				AutoCheckpointInterval: 60 * time.Second,
			})
		}
	}

	b, err := broker.Open(ctx, broker.Options{
		Backend:                backend,
		NodeID:                 *nodeID,
		Address:                *listen,
		AuthFactory:            authFactory,
		SessionTimeout:         *sessionTTL,
		RetentionSweepInterval: *retentionSweep,
		ClusterMode:            *clusterMode,
		ProxyToLeader:          *proxyToLeader,
		HTTPConfig: httpx.Config{
			Service:      "fstream_broker",
			AuthToken:    *authToken,
			RateLimitRPS: *rateRPS,
		},
	})
	if err != nil {
		log.Fatalf("open fstream broker: %v", err)
	}
	defer b.Close(context.Background())

	if *kafkaListen != "" {
		ks, err := broker.StartKafkaServer(ctx, *kafkaListen, b)
		if err != nil {
			log.Fatalf("start kafka wire server: %v", err)
		}
		defer ks.Close()
		log.Printf("fstream-broker Kafka wire gateway listening on %s", ks.Addr())
	}

	log.Printf("fstream-broker (%s) listening on %s (fstore-master=%q authority=%s)", *nodeID, *listen, *master, *authMode)
	if err := httpx.ListenAndServe(ctx, *listen, b.Handler(), *tlsCert, *tlsKey); err != nil {
		log.Fatal(err)
	}
}
