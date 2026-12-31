// Standalone HTTP server binary hosting the durable SQLite job queue, DAG engine, metrics API, and lease reaper.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"s6-durable-job-queue/internal/api"
	"s6-durable-job-queue/internal/store"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "HTTP listen address")
	dbPath := flag.String("db", "queue.db", "SQLite database file path")
	pgDSN := flag.String("pg-dsn", "", "PostgreSQL DSN (uses PostgreSQL FOR UPDATE SKIP LOCKED instead of SQLite when set)")
	reaperInterval := flag.Duration("reaper-interval", 250*time.Millisecond, "interval to reclaim expired worker leases")
	baseBackoff := flag.Duration("base-backoff", 100*time.Millisecond, "base retry backoff duration")
	maxBackoff := flag.Duration("max-backoff", 30*time.Second, "maximum retry backoff duration")
	flag.Parse()

	var repo store.Repository
	var err error
	backendLabel := "sqlite(" + *dbPath + ")"
	if *pgDSN != "" {
		backendLabel = "postgres"
		repo, err = store.NewPostgresStore(store.PostgresConfig{
			DSN:         *pgDSN,
			BaseBackoff: *baseBackoff,
			MaxBackoff:  *maxBackoff,
		})
	} else {
		repo, err = store.NewSQLiteStore(store.SQLiteConfig{
			Path:        *dbPath,
			BaseBackoff: *baseBackoff,
			MaxBackoff:  *maxBackoff,
		})
	}
	if err != nil {
		log.Fatalf("failed to initialize %s store: %v", backendLabel, err)
	}
	defer func() {
		if closeErr := repo.Close(); closeErr != nil {
			log.Printf("error closing store: %v", closeErr)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := api.NewServer(repo)
	srv.StartReaper(ctx, *reaperInterval)

	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("server listening on %s (backend=%s, reaper=%s)", *addr, backendLabel, *reaperInterval)
		errCh <- httpServer.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		log.Printf("shutting down server")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			log.Printf("server shutdown error: %v", err)
		}
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}
}
