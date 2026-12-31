// Standalone worker OS process binary that polls the queue server over HTTP with configurable goroutine concurrency.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"s6-durable-job-queue/internal/api"
	"s6-durable-job-queue/internal/worker"
)

func main() {
	defaultID := fmt.Sprintf("worker-%d", os.Getpid())
	serverURL := flag.String("server", "http://127.0.0.1:8080", "queue server base URL")
	workerID := flag.String("id", defaultID, "unique worker process ID")
	concurrency := flag.Int("concurrency", 4, "number of concurrent job goroutines")
	batchSize := flag.Int("batch-size", 0, "max jobs claimed per transaction (0 matches concurrency)")
	pollInterval := flag.Duration("poll-interval", 25*time.Millisecond, "poll interval fallback on errors or non-long-poll backends")
	longPollWait := flag.Duration("long-poll", 500*time.Millisecond, "server-side long-poll wait duration when queue is empty")
	leaseDuration := flag.Duration("lease", 2*time.Second, "job lease duration")
	heartbeatInterval := flag.Duration("heartbeat", 500*time.Millisecond, "lease heartbeat renewal interval")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "graceful drain timeout for in-flight jobs on SIGINT/SIGTERM")
	flag.Parse()

	client := api.NewClient(*serverURL)
	runner, err := worker.NewRunner(worker.Config{
		WorkerID:          *workerID,
		Concurrency:       *concurrency,
		BatchSize:         *batchSize,
		PollInterval:      *pollInterval,
		LongPollWait:      *longPollWait,
		LeaseDuration:     *leaseDuration,
		HeartbeatInterval: *heartbeatInterval,
		ShutdownTimeout:   *shutdownTimeout,
		Backend:           client,
	})
	if err != nil {
		log.Fatalf("failed to initialize worker runner: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("worker %s starting (server=%s, concurrency=%d, lease=%s, heartbeat=%s)", *workerID, *serverURL, *concurrency, *leaseDuration, *heartbeatInterval)
	if err := runner.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("worker stopped with error: %v", err)
	}
	log.Printf("worker %s stopped cleanly", *workerID)
}
