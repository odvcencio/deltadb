package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"m31labs.dev/deltadb/server"
)

func run() error {
	var cfg server.Config
	flag.StringVar(&cfg.DataDir, "data-dir", "./deltadb-data", "WAL directory")
	flag.StringVar(&cfg.PGAddr, "pg-addr", "127.0.0.1:5432", "PostgreSQL listen address (empty disables)")
	flag.StringVar(&cfg.RESPAddr, "resp-addr", "127.0.0.1:6379", "RESP listen address (empty disables)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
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
