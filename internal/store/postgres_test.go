// Race-detector integration tests for PostgresStore verifying SKIP LOCKED batch claiming, attempts, DLQ replay, and DAGs.
// Set POSTGRES_TEST_DSN to execute against a live PostgreSQL instance.
package store

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
)

func newTestPostgresStore(t *testing.T, nowFn func() time.Time) *PostgresStore {
	t.Helper()
	dsn := os.Getenv("POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_TEST_DSN not set")
	}
	if err := ResetPostgres(context.Background(), dsn); err != nil {
		t.Fatalf("ResetPostgres failed: %v", err)
	}
	s, err := NewPostgresStore(PostgresConfig{
		DSN:         dsn,
		BaseBackoff: 20 * time.Millisecond,
		MaxBackoff:  100 * time.Millisecond,
		Now:         nowFn,
	})
	if err != nil {
		t.Fatalf("NewPostgresStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = s.Close()
	})
	return s
}

func TestPostgresConcurrentSkipLockedAndLifecycle(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	s := newTestPostgresStore(t, func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	})

	// 1. Concurrent SKIP LOCKED batch claiming across 8 goroutines.
	const totalJobs = 60
	for i := 0; i < totalJobs; i++ {
		if _, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
			IdempotencyKey: fmt.Sprintf("pg-job-%d", i),
			Type:           "cpu_hash",
			Priority:       i % 5,
		}); err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}
	// Verify idempotency returns created=false.
	if _, created, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
		IdempotencyKey: "pg-job-0",
		Type:           "cpu_hash",
	}); err != nil || created {
		t.Fatalf("expected idempotent hit with created=false, got created=%v err=%v", created, err)
	}

	var mu sync.Mutex
	claimed := make(map[string]int)
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := 0; w < 8; w++ {
		wID := fmt.Sprintf("pg-worker-%d", w)
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			for {
				jobs, err := s.ClaimJobsBatch(ctx, id, 10*time.Second, 4)
				if err != nil {
					errCh <- err
					return
				}
				if len(jobs) == 0 {
					return
				}
				mu.Lock()
				for _, j := range jobs {
					claimed[j.ID]++
				}
				mu.Unlock()
			}
		}(wID)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent PG batch claim error: %v", err)
	}
	if len(claimed) != totalJobs {
		t.Fatalf("expected %d unique jobs claimed, got %d", totalJobs, len(claimed))
	}
	for id, cnt := range claimed {
		if cnt != 1 {
			t.Fatalf("job %s claimed %d times", id, cnt)
		}
	}

	// 2. Retry, lease expiration, DLQ replay, and attempt history.
	if err := ResetPostgres(ctx, os.Getenv("POSTGRES_TEST_DSN")); err != nil {
		t.Fatalf("reset failed: %v", err)
	}
	job, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "flaky", MaxAttempts: 2})
	if err != nil {
		t.Fatalf("enqueue flaky failed: %v", err)
	}
	c1, err := s.ClaimNextJob(ctx, "pg-w1", 2*time.Second)
	if err != nil || c1 == nil {
		t.Fatalf("claim 1 failed: %v", err)
	}
	if err := s.MarkRunning(ctx, c1.ID, "pg-w1", c1.LeaseToken); err != nil {
		t.Fatalf("MarkRunning failed: %v", err)
	}
	if _, err := s.FailJob(ctx, c1.ID, "pg-w1", c1.LeaseToken, "err1"); err != nil {
		t.Fatalf("FailJob failed: %v", err)
	}

	clockMu.Lock()
	now = now.Add(2 * time.Second)
	clockMu.Unlock()
	c2, err := s.ClaimNextJob(ctx, "pg-w2", 1*time.Second)
	if err != nil || c2 == nil {
		t.Fatalf("claim 2 failed: %v", err)
	}
	clockMu.Lock()
	now = now.Add(2 * time.Second)
	clockMu.Unlock()
	if n, err := s.ReclaimExpiredLeases(ctx); err != nil || n != 1 {
		t.Fatalf("expected 1 reclaimed lease, got %d err=%v", n, err)
	}
	if _, err := s.ReplayDLQJob(ctx, job.ID); err != nil {
		t.Fatalf("ReplayDLQJob failed: %v", err)
	}
	c3, err := s.ClaimNextJob(ctx, "pg-w3", 5*time.Second)
	if err != nil || c3 == nil {
		t.Fatalf("claim 3 failed: %v", err)
	}
	if err := s.CompleteJob(ctx, c3.ID, "pg-w3", c3.LeaseToken, json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatalf("CompleteJob failed: %v", err)
	}
	attempts, err := s.ListJobAttempts(ctx, job.ID)
	if err != nil || len(attempts) != 3 || attempts[0].Status != domain.AttemptFailed || attempts[1].Status != domain.AttemptExpired || attempts[2].Status != domain.AttemptSucceeded {
		t.Fatalf("unexpected PG attempt history: %+v err=%v", attempts, err)
	}

	// 3. Diamond DAG fan-out/fan-in unlocking and ListWorkflows.
	wf, created, err := s.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name: "pg-diamond",
		Steps: []domain.WorkflowStepSpec{
			{Key: "extract", Type: "dag_step"},
			{Key: "left", Type: "dag_step", DependsOn: []string{"extract"}},
			{Key: "right", Type: "dag_step", DependsOn: []string{"extract"}},
			{Key: "join", Type: "dag_step", DependsOn: []string{"left", "right"}},
		},
	})
	if err != nil || !created {
		t.Fatalf("SubmitWorkflow failed: created=%v err=%v", created, err)
	}
	wfs, err := s.ListWorkflows(ctx, 10)
	if err != nil || len(wfs) != 1 {
		t.Fatalf("ListWorkflows failed: %+v err=%v", wfs, err)
	}
	for stepCount := 0; stepCount < 4; stepCount++ {
		j, err := s.ClaimNextJob(ctx, "pg-dag-w", 5*time.Second)
		if err != nil || j == nil {
			t.Fatalf("DAG step %d claim failed: %v", stepCount, err)
		}
		if err := s.CompleteJob(ctx, j.ID, "pg-dag-w", j.LeaseToken, json.RawMessage(`{}`)); err != nil {
			t.Fatalf("DAG step %d complete failed: %v", stepCount, err)
		}
	}
	doneWF, err := s.GetWorkflow(ctx, wf.Workflow.ID)
	if err != nil || doneWF.Workflow.Status != domain.WorkflowSucceeded {
		t.Fatalf("expected PG workflow succeeded, got %+v err=%v", doneWF, err)
	}
}
