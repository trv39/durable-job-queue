// Unit tests verifying job_attempts history across failure, lease expiration, DLQ replay, and eventual success.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
)

func TestJobAttemptsFullLifecycleHistory(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s, err := NewSQLiteStore(SQLiteConfig{
		Path:        filepath.Join(t.TempDir(), "attempts.db"),
		BaseBackoff: 20 * time.Millisecond,
		MaxBackoff:  100 * time.Millisecond,
		Now:         func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSQLiteStore failed: %v", err)
	}
	defer s.Close()

	if _, err := s.ListJobAttempts(ctx, "missing-job"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown job, got %v", err)
	}

	job, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
		Type:        "flaky",
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	batch, err := s.ClaimJobsBatch(ctx, "worker-1", 5*time.Second, 1)
	if err != nil || len(batch) != 1 {
		t.Fatalf("batch claim failed: %v len=%d", err, len(batch))
	}
	if err := s.MarkRunning(ctx, job.ID, "worker-1", batch[0].LeaseToken); err != nil {
		t.Fatalf("MarkRunning failed: %v", err)
	}
	if _, err := s.FailJob(ctx, job.ID, "worker-1", batch[0].LeaseToken, "first failure"); err != nil {
		t.Fatalf("FailJob failed: %v", err)
	}

	now = now.Add(2 * time.Second)
	c2, err := s.ClaimNextJob(ctx, "worker-2", 1*time.Second)
	if err != nil || c2 == nil {
		t.Fatalf("claim 2 failed: %v job=%+v", err, c2)
	}
	now = now.Add(2 * time.Second)
	reclaimed, err := s.ReclaimExpiredLeases(ctx)
	if err != nil || reclaimed != 1 {
		t.Fatalf("expected 1 reclaimed lease, got %d err=%v", reclaimed, err)
	}

	if _, err := s.ReplayDLQJob(ctx, job.ID); err != nil {
		t.Fatalf("ReplayDLQJob failed: %v", err)
	}
	c3, err := s.ClaimNextJob(ctx, "worker-3", 5*time.Second)
	if err != nil || c3 == nil {
		t.Fatalf("claim 3 failed: %v job=%+v", err, c3)
	}
	if err := s.MarkRunning(ctx, job.ID, "worker-3", c3.LeaseToken); err != nil {
		t.Fatalf("MarkRunning 3 failed: %v", err)
	}
	if err := s.CompleteJob(ctx, job.ID, "worker-3", c3.LeaseToken, json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatalf("CompleteJob 3 failed: %v", err)
	}

	history, err := s.ListJobAttempts(ctx, job.ID)
	if err != nil {
		t.Fatalf("ListJobAttempts failed: %v", err)
	}
	if len(history) != 3 {
		t.Fatalf("expected 3 attempt records, got %d", len(history))
	}
	if history[0].WorkerID != "worker-1" || history[0].Status != domain.AttemptFailed || history[0].Error != "first failure" || history[0].StartedAt == nil || history[0].FinishedAt == nil {
		t.Fatalf("unexpected attempt 1 record: %+v", history[0])
	}
	if history[1].WorkerID != "worker-2" || history[1].Status != domain.AttemptExpired || history[1].FinishedAt == nil {
		t.Fatalf("unexpected attempt 2 record: %+v", history[1])
	}
	if history[2].WorkerID != "worker-3" || history[2].Status != domain.AttemptSucceeded || string(history[2].Result) != `{"ok":true}` || history[2].StartedAt == nil || history[2].FinishedAt == nil {
		t.Fatalf("unexpected attempt 3 record: %+v", history[2])
	}
}
