package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/fstream/internal/broker"
)

func main() {
	listen := flag.String("listen", ":9200", "HTTP listen address")
	nodeID := flag.String("node-id", "fstream-1", "broker node ID")
	master := flag.String("fstore-master", os.Getenv("FSTORE_MASTER"), "FStore FMaster endpoint (empty = memory backend)")
	hotPool := flag.String("fstore-hot-pool", os.Getenv("FSTORE_HOT_POOL"), "FStore hot pool name")
	coldPool := flag.String("fstore-cold-pool", os.Getenv("FSTORE_COLD_POOL"), "optional FStore cold EC pool name")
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

	b, err := broker.Open(ctx, broker.Options{
		Backend: backend,
		NodeID:  *nodeID,
		Address: *listen,
	})
	if err != nil {
		log.Fatalf("open fstream broker: %v", err)
	}
	defer b.Close(context.Background())

	srv := &http.Server{Addr: *listen, Handler: b.Handler()}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	log.Printf("fstream-broker (%s) listening on %s (fstore-master=%q)", *nodeID, *listen, *master)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
