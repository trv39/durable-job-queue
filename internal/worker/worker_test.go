// Race-detector tests verifying worker execution, heartbeats, flaky retries/DLQ, diamond DAG completion, and cancellation.
package worker

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
	"s6-durable-job-queue/internal/store"
)

func newWorkerTestStore(t *testing.T) *store.SQLiteStore {
	t.Helper()
	s, err := store.NewSQLiteStore(store.SQLiteConfig{
		Path:        filepath.Join(t.TempDir(), "worker.db"),
		BaseBackoff: 20 * time.Millisecond,
		MaxBackoff:  100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSQLiteStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = s.Close()
	})
	return s
}

func waitUntil(t *testing.T, timeout time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("condition not satisfied within %v", timeout)
}

func TestWorkerHeartbeatKeepsLongJobAlive(t *testing.T) {
	s := newWorkerTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	job, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
		Type:        "sleep",
		Payload:     json.RawMessage(`{"ms":350}`),
		MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	runner, err := NewRunner(Config{
		WorkerID:          "w-hb",
		Concurrency:       1,
		PollInterval:      10 * time.Millisecond,
		LeaseDuration:     150 * time.Millisecond,
		HeartbeatInterval: 40 * time.Millisecond,
		Backend:           s,
	})
	if err != nil {
		t.Fatalf("NewRunner failed: %v", err)
	}

	done := make(chan struct{})
	go func() {
		_ = runner.Run(ctx)
		close(done)
	}()

	reaperStop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-reaperStop:
				return
			case <-ticker.C:
				_, _ = s.ReclaimExpiredLeases(context.Background())
			}
		}
	}()

	waitUntil(t, 3*time.Second, func() bool {
		j, err := s.GetJob(context.Background(), job.ID)
		return err == nil && j.Status == domain.StatusSucceeded
	})

	close(reaperStop)
	cancel()
	<-done

	finalJob, err := s.GetJob(context.Background(), job.ID)
	if err != nil || finalJob.Attempt != 1 {
		t.Fatalf("expected 1 attempt without lease expiry, got %+v err=%v", finalJob, err)
	}
}

func TestWorkerFlakyRetryAndDLQ(t *testing.T) {
	s := newWorkerTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	recoverable, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
		Type:        "flaky",
		Payload:     json.RawMessage(`{"fail_attempts":1}`),
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("enqueue recoverable failed: %v", err)
	}

	fatal, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
		Type:        "flaky",
		Payload:     json.RawMessage(`{"always_fail":true}`),
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("enqueue fatal failed: %v", err)
	}

	runner, err := NewRunner(Config{
		WorkerID:     "w-flaky",
		Concurrency:  2,
		PollInterval: 10 * time.Millisecond,
		Backend:      s,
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
		j1, err1 := s.GetJob(context.Background(), recoverable.ID)
		j2, err2 := s.GetJob(context.Background(), fatal.ID)
		return err1 == nil && err2 == nil && j1.Status == domain.StatusSucceeded && j2.Status == domain.StatusDLQ
	})

	cancel()
	<-done

	j1, _ := s.GetJob(context.Background(), recoverable.ID)
	if j1.Attempt != 2 {
		t.Fatalf("expected recoverable job to succeed on attempt 2, got %d", j1.Attempt)
	}
}

func TestWorkerExecutesDiamondDAGAndCancelsRunningWorkflow(t *testing.T) {
	s := newWorkerTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wf, _, err := s.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name: "worker-diamond",
		Steps: []domain.WorkflowStepSpec{
			{Key: "extract", Type: "dag_step", Payload: json.RawMessage(`{"stage":"extract","ms":15}`)},
			{Key: "transform_a", Type: "dag_step", Payload: json.RawMessage(`{"stage":"transform_a","ms":15}`), DependsOn: []string{"extract"}},
			{Key: "transform_b", Type: "dag_step", Payload: json.RawMessage(`{"stage":"transform_b","ms":15}`), DependsOn: []string{"extract"}},
			{Key: "aggregate", Type: "dag_step", Payload: json.RawMessage(`{"stage":"aggregate","ms":15}`), DependsOn: []string{"transform_a", "transform_b"}},
		},
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow failed: %v", err)
	}

	var cancelObserved atomic.Bool
	reg := NewDefaultRegistry()
	reg.Register("wait_cancel", func(jobCtx context.Context, job *domain.Job) (json.RawMessage, error) {
		<-jobCtx.Done()
		cancelObserved.Store(true)
		return nil, jobCtx.Err()
	})

	cancelWF, _, err := s.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name: "cancel-in-flight",
		Steps: []domain.WorkflowStepSpec{
			{Key: "long_step", Type: "wait_cancel"},
			{Key: "next_step", Type: "dag_step", DependsOn: []string{"long_step"}},
		},
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow cancel-in-flight failed: %v", err)
	}

	runner, err := NewRunner(Config{
		WorkerID:          "w-dag",
		Concurrency:       4,
		PollInterval:      10 * time.Millisecond,
		LeaseDuration:     200 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond,
		Backend:           s,
		Registry:          reg,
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
		d, err := s.GetWorkflow(context.Background(), wf.Workflow.ID)
		return err == nil && d.Workflow.Status == domain.WorkflowSucceeded
	})

	waitUntil(t, 3*time.Second, func() bool {
		d, err := s.GetWorkflow(context.Background(), cancelWF.Workflow.ID)
		if err != nil {
			return false
		}
		for _, j := range d.Jobs {
			if j.StepKey == "long_step" && j.Status == domain.StatusRunning {
				return true
			}
		}
		return false
	})

	if _, err := s.CancelWorkflow(context.Background(), cancelWF.Workflow.ID); err != nil {
		t.Fatalf("CancelWorkflow failed: %v", err)
	}

	waitUntil(t, 3*time.Second, func() bool {
		return cancelObserved.Load()
	})

	cancel()
	<-done
}
