package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/odvcencio/deltadb/raft"
	"github.com/odvcencio/deltadb/server"
)

func run() (runErr error) {
	var cfg server.Config
	flag.StringVar(&cfg.DataDir, "data-dir", "./deltadb-data", "WAL directory")
	flag.StringVar(&cfg.PGAddr, "pg-addr", "127.0.0.1:5432", "PostgreSQL listen address (empty disables)")
	flag.StringVar(&cfg.RESPAddr, "resp-addr", "127.0.0.1:6379", "RESP listen address (empty disables)")
	id := flag.Uint64("raft-id", 0, "Raft node ID (0 runs standalone)")
	addr := flag.String("raft-addr", "", "Raft listen address")
	peers := flag.String("peers", "", "comma-separated Raft peers id=host:port")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *id != 0 {
		members := make(map[uint64]string)
		if *peers != "" {
			for _, item := range strings.Split(*peers, ",") {
				key, value, ok := strings.Cut(strings.TrimSpace(item), "=")
				peer, err := strconv.ParseUint(key, 10, 64)
				_, _, addrErr := net.SplitHostPort(value)
				if !ok || err != nil || peer == 0 || addrErr != nil || members[peer] != "" {
					return fmt.Errorf("invalid or duplicate peer %q", item)
				}
				members[peer] = value
			}
		}
		if *addr == "" {
			*addr = members[*id]
		}
		node, err := raft.NewNode(raft.NodeConfig{ID: *id, Addr: *addr, Peers: members, DataDir: cfg.DataDir})
		if err != nil {
			return err
		}
		defer func() { runErr = errors.Join(runErr, node.Stop()) }()
		if err = node.Start(); err != nil {
			return err
		}
		cfg.Raft = node
	}
	s, err := server.Open(cfg)
	if err != nil {
		return err
	}
	if err = s.Start(); err != nil {
		s.Close()
		return err
	}
	fmt.Printf("DeltaDB (δDB) listening pg=%s resp=%s backend=%s durable_lsn=%d\n", s.PGAddr(), s.RESPAddr(), s.BackendMode(), s.DurableLSN())
	<-ctx.Done()
	return s.Close()
}
func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
