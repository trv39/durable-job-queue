// Race-detector tests verifying demand-driven batch claiming and batch-size limits in the worker runner.
package worker

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
	"s6-durable-job-queue/internal/store"
)

type spyBatchBackend struct {
	*store.SQLiteStore
	maxRequested atomic.Int64
	batchCalls   atomic.Int64
}

func (b *spyBatchBackend) ClaimJobsBatchWait(ctx context.Context, workerID string, leaseDuration time.Duration, limit int, wait time.Duration) ([]*domain.Job, error) {
	b.batchCalls.Add(1)
	for {
		prev := b.maxRequested.Load()
		if int64(limit) <= prev || b.maxRequested.CompareAndSwap(prev, int64(limit)) {
			break
		}
	}
	jobs, err := b.SQLiteStore.ClaimJobsBatch(ctx, workerID, leaseDuration, limit)
	if err == nil && len(jobs) == 0 {
		_ = sleepWithContext(ctx, 10*time.Millisecond)
	}
	return jobs, err
}

func TestWorkerBatchClaimingRespectsBatchSizeAndExecutesAll(t *testing.T) {
	s := newWorkerTestStore(t)
	spy := &spyBatchBackend{SQLiteStore: s}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const total = 12
	for i := 0; i < total; i++ {
		if _, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
			Type:    "sleep",
			Payload: json.RawMessage(`{"ms":15}`),
		}); err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}

	runner, err := NewRunner(Config{
		WorkerID:     "w-batch",
		Concurrency:  4,
		BatchSize:    3,
		LongPollWait: 100 * time.Millisecond,
		Backend:      spy,
	})
	if err != nil {
		t.Fatalf("NewRunner failed: %v", err)
	}

	done := make(chan struct{})
	go func() {
		_ = runner.Run(ctx)
		close(done)
	}()

	waitUntil(t, 3*time.Second, func() bool {
		stats, statsErr := s.GetStats(context.Background())
		return statsErr == nil && stats.Succeeded == total
	})

	cancel()
	<-done

	if gotMax := spy.maxRequested.Load(); gotMax != 3 {
		t.Fatalf("expected max batch request of 3, got %d", gotMax)
	}
	if calls := spy.batchCalls.Load(); calls == 0 {
		t.Fatalf("expected ClaimJobsBatchWait to be called")
	}
}
