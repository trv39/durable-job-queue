// Unit and race-detector tests covering WAL mode, idempotency, priority/delay, concurrent claims, retries/DLQ, and lease recovery.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestStore(t *testing.T, clk *fakeClock) *SQLiteStore {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "queue.db")
	cfg := SQLiteConfig{
		Path:        dbPath,
		BaseBackoff: 50 * time.Millisecond,
		MaxBackoff:  1 * time.Second,
	}
	if clk != nil {
		cfg.Now = clk.Now
	}
	s, err := NewSQLiteStore(cfg)
	if err != nil {
		t.Fatalf("NewSQLiteStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = s.Close()
	})
	return s
}

func TestWALModeAndIdempotency(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, nil)

	mode, err := s.JournalMode(ctx)
	if err != nil {
		t.Fatalf("JournalMode failed: %v", err)
	}
	if mode != "wal" {
		t.Fatalf("expected journal_mode wal, got %q", mode)
	}

	j1, created1, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
		IdempotencyKey: "order-123",
		Type:           "sleep",
		Payload:        json.RawMessage(`{"ms":10}`),
	})
	if err != nil {
		t.Fatalf("first enqueue failed: %v", err)
	}
	if !created1 {
		t.Fatalf("expected created=true on first submit")
	}

	j2, created2, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
		IdempotencyKey: "order-123",
		Type:           "sleep",
		Payload:        json.RawMessage(`{"ms":10}`),
	})
	if err != nil {
		t.Fatalf("second enqueue failed: %v", err)
	}
	if created2 {
		t.Fatalf("expected created=false on duplicate idempotency key")
	}
	if j1.ID != j2.ID {
		t.Fatalf("expected same job ID %s, got %s", j1.ID, j2.ID)
	}

	j3, created3, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "sleep"})
	if err != nil || !created3 {
		t.Fatalf("empty idempotency key job 1 failed: %v", err)
	}
	j4, created4, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "sleep"})
	if err != nil || !created4 {
		t.Fatalf("empty idempotency key job 2 failed: %v", err)
	}
	if j3.ID == j4.ID {
		t.Fatalf("expected distinct IDs when idempotency key is empty")
	}
}

func TestPriorityAndDelayedScheduling(t *testing.T) {
	ctx := context.Background()
	clk := &fakeClock{now: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := newTestStore(t, clk)

	low, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "sleep", Priority: 1})
	if err != nil {
		t.Fatalf("enqueue low failed: %v", err)
	}
	high, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "sleep", Priority: 10})
	if err != nil {
		t.Fatalf("enqueue high failed: %v", err)
	}
	delayed, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "sleep", Priority: 100, DelaySeconds: 30})
	if err != nil {
		t.Fatalf("enqueue delayed failed: %v", err)
	}

	c1, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || c1 == nil || c1.ID != high.ID {
		t.Fatalf("expected high priority job %s, got %+v (err=%v)", high.ID, c1, err)
	}
	c2, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || c2 == nil || c2.ID != low.ID {
		t.Fatalf("expected low priority job %s, got %+v (err=%v)", low.ID, c2, err)
	}
	c3, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || c3 != nil {
		t.Fatalf("expected no claimable job before delay elapses, got %+v (err=%v)", c3, err)
	}

	clk.Advance(31 * time.Second)
	c4, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || c4 == nil || c4.ID != delayed.ID {
		t.Fatalf("expected delayed job %s after advance, got %+v (err=%v)", delayed.ID, c4, err)
	}
}

func TestConcurrentClaimNoDuplicates(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, nil)

	const totalJobs = 20
	for i := 0; i < totalJobs; i++ {
		if _, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "cpu_hash"}); err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}

	var mu sync.Mutex
	claimed := make(map[string]int)
	var wg sync.WaitGroup
	errCh := make(chan error, 8)

	for w := 0; w < 8; w++ {
		workerID := fmt.Sprintf("worker-%d", w)
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			for {
				job, err := s.ClaimNextJob(ctx, id, 10*time.Second)
				if err != nil {
					errCh <- err
					return
				}
				if job == nil {
					return
				}
				mu.Lock()
				claimed[job.ID]++
				mu.Unlock()
			}
		}(workerID)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent claim error: %v", err)
	}
	if len(claimed) != totalJobs {
		t.Fatalf("expected %d unique jobs claimed, got %d", totalJobs, len(claimed))
	}
	for id, count := range claimed {
		if count != 1 {
			t.Fatalf("job %s claimed %d times", id, count)
		}
	}
}

func TestRetryBackoffDLQAndReplay(t *testing.T) {
	ctx := context.Background()
	clk := &fakeClock{now: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := newTestStore(t, clk)

	job, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "flaky", MaxAttempts: 2})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	c1, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || c1 == nil || c1.Attempt != 1 {
		t.Fatalf("claim 1 failed: %+v err=%v", c1, err)
	}

	f1, err := s.FailJob(ctx, c1.ID, "w1", c1.LeaseToken, "transient error")
	if err != nil {
		t.Fatalf("fail 1 failed: %v", err)
	}
	if f1.Status != domain.StatusRetrying {
		t.Fatalf("expected retrying status, got %s", f1.Status)
	}
	if !f1.RunAt.After(clk.Now()) {
		t.Fatalf("expected backoff run_at in the future, got %v <= %v", f1.RunAt, clk.Now())
	}

	early, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || early != nil {
		t.Fatalf("expected no claim during backoff, got %+v err=%v", early, err)
	}

	clk.Advance(2 * time.Second)
	c2, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || c2 == nil || c2.Attempt != 2 {
		t.Fatalf("claim 2 failed: %+v err=%v", c2, err)
	}

	f2, err := s.FailJob(ctx, c2.ID, "w1", c2.LeaseToken, "permanent error")
	if err != nil {
		t.Fatalf("fail 2 failed: %v", err)
	}
	if f2.Status != domain.StatusDLQ {
		t.Fatalf("expected dlq status, got %s", f2.Status)
	}

	replayed, err := s.ReplayDLQJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("replay dlq failed: %v", err)
	}
	if replayed.Status != domain.StatusQueued || replayed.Attempt != 0 {
		t.Fatalf("expected queued with attempt 0 after replay, got %s attempt=%d", replayed.Status, replayed.Attempt)
	}

	c3, err := s.ClaimNextJob(ctx, "w2", 5*time.Second)
	if err != nil || c3 == nil || c3.ID != job.ID {
		t.Fatalf("claim after replay failed: %+v err=%v", c3, err)
	}
	if err := s.CompleteJob(ctx, c3.ID, "w2", c3.LeaseToken, json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatalf("complete after replay failed: %v", err)
	}

	stats, err := s.GetStats(ctx)
	if err != nil {
		t.Fatalf("GetStats failed: %v", err)
	}
	if stats.Succeeded != 1 || stats.DLQ != 0 || stats.Total != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestHeartbeatAndLeaseExpirationRecovery(t *testing.T) {
	ctx := context.Background()
	clk := &fakeClock{now: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := newTestStore(t, clk)

	job, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "sleep", MaxAttempts: 2})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	c1, err := s.ClaimNextJob(ctx, "worker-a", 5*time.Second)
	if err != nil || c1 == nil {
		t.Fatalf("claim 1 failed: %v", err)
	}
	if err := s.MarkRunning(ctx, c1.ID, "worker-a", c1.LeaseToken); err != nil {
		t.Fatalf("MarkRunning failed: %v", err)
	}

	clk.Advance(3 * time.Second)
	if err := s.Heartbeat(ctx, c1.ID, "worker-a", c1.LeaseToken, 5*time.Second); err != nil {
		t.Fatalf("Heartbeat failed: %v", err)
	}

	clk.Advance(3 * time.Second)
	n, err := s.ReclaimExpiredLeases(ctx)
	if err != nil || n != 0 {
		t.Fatalf("expected 0 reclaimed while heartbeat active, got %d err=%v", n, err)
	}

	clk.Advance(3 * time.Second)
	n, err = s.ReclaimExpiredLeases(ctx)
	if err != nil || n != 1 {
		t.Fatalf("expected 1 reclaimed after expiry, got %d err=%v", n, err)
	}

	if err := s.CompleteJob(ctx, c1.ID, "worker-a", c1.LeaseToken, json.RawMessage(`{}`)); !errors.Is(err, domain.ErrInvalidLease) {
		t.Fatalf("expected ErrInvalidLease for stale worker, got %v", err)
	}

	c2, err := s.ClaimNextJob(ctx, "worker-b", 5*time.Second)
	if err != nil || c2 == nil || c2.ID != job.ID || c2.Attempt != 2 {
		t.Fatalf("worker-b reclaim failed: %+v err=%v", c2, err)
	}
	if err := s.CompleteJob(ctx, c2.ID, "worker-b", c2.LeaseToken, json.RawMessage(`{"recovered":true}`)); err != nil {
		t.Fatalf("worker-b complete failed: %v", err)
	}

	finalJob, err := s.GetJob(ctx, job.ID)
	if err != nil || finalJob.Status != domain.StatusSucceeded {
		t.Fatalf("expected succeeded final job, got %+v err=%v", finalJob, err)
	}
}
