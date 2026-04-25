package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"raftkv/internal/httpapi"
	"raftkv/internal/raft"
	"raftkv/internal/storage"
	"raftkv/internal/transport"
)

func main() {
	var (
		id       = flag.String("id", "", "node ID (e.g. n1)")
		apiAddr  = flag.String("api", "", "client HTTP bind address (e.g. 127.0.0.1:8081)")
		raftAddr = flag.String("raft", "", "raft RPC HTTP bind address (e.g. 127.0.0.1:9081)")
		peersStr = flag.String("peers", "", "comma-separated id=host:port raft addresses")
		dataDir  = flag.String("data", "", "data directory for node (e.g. data/n1)")
	)
	flag.Parse()

	if *id == "" || *apiAddr == "" || *raftAddr == "" || *peersStr == "" || *dataDir == "" {
		flag.Usage()
		os.Exit(2)
	}

	peers := map[string]string{}
	for _, part := range strings.Split(*peersStr, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			log.Fatalf("invalid --peers entry: %q", part)
		}
		peers[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
	}

	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		log.Fatalf("mkdir data dir: %v", err)
	}

	meta := storage.NewFileMetaStore(*dataDir)
	wal := storage.NewFileWAL(*dataDir)

	logStore, err := wal.Load()
	if err != nil {
		log.Fatalf("load wal: %v", err)
	}

	rpcClient := transport.NewHTTPClient(3 * time.Second)
	node := raft.NewNode(raft.Config{
		ID:            *id,
		Peers:         peers,
		Meta:          meta,
		Log:           logStore,
		RPC:           rpcClient,
		ElectionMin:   300 * time.Millisecond,
		ElectionMax:   600 * time.Millisecond,
		Heartbeat:     100 * time.Millisecond,
		ApplyTimeout:  5 * time.Second,
		LeaderAPIAddr: *apiAddr,
	})

	rpcHandler := transport.NewHTTPHandler(node)
	apiHandler := httpapi.NewHandler(node)

	raftSrv := &http.Server{
		Addr:              *raftAddr,
		Handler:           rpcHandler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	apiSrv := &http.Server{
		Addr:              *apiAddr,
		Handler:           apiHandler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	go func() {
		if err := node.Run(ctx); err != nil {
			log.Printf("raft node stopped: %v", err)
		}
	}()

	go func() {
		log.Printf("raft rpc listening on %s", *raftAddr)
		if err := raftSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("raft rpc server: %v", err)
		}
	}()

	go func() {
		log.Printf("client api listening on %s", *apiAddr)
		if err := apiSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("client api server: %v", err)
		}
	}()

	<-ctx.Done()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	_ = raftSrv.Shutdown(shutdownCtx)
	_ = apiSrv.Shutdown(shutdownCtx)
}

