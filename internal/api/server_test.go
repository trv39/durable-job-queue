// End-to-end HTTP tests verifying job idempotency, DLQ replay, DAG cycle rejection, metrics, and remote worker execution.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
	"s6-durable-job-queue/internal/store"
	"s6-durable-job-queue/internal/worker"
)

var _ worker.Backend = (*Client)(nil)

func newTestAPIServer(t *testing.T) (*Server, *Client) {
	t.Helper()
	repo, err := store.NewSQLiteStore(store.SQLiteConfig{
		Path:        filepath.Join(t.TempDir(), "api.db"),
		BaseBackoff: 20 * time.Millisecond,
		MaxBackoff:  100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSQLiteStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = repo.Close()
	})

	srv := NewServer(repo)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	return srv, NewClient(ts.URL)
}

func TestAPIJobIdempotencyAndCycleRejection(t *testing.T) {
	ctx := context.Background()
	_, client := newTestAPIServer(t)

	if err := client.Health(ctx); err != nil {
		t.Fatalf("Health failed: %v", err)
	}

	j1, created1, err := client.SubmitJob(ctx, domain.SubmitJobRequest{
		IdempotencyKey: "http-idem-1",
		Type:           "sleep",
		Payload:        json.RawMessage(`{"ms":5}`),
	})
	if err != nil || !created1 {
		t.Fatalf("first submit failed: created=%v err=%v", created1, err)
	}
	j2, created2, err := client.SubmitJob(ctx, domain.SubmitJobRequest{
		IdempotencyKey: "http-idem-1",
		Type:           "sleep",
		Payload:        json.RawMessage(`{"ms":5}`),
	})
	if err != nil || created2 || j1.ID != j2.ID {
		t.Fatalf("idempotent submit mismatch: created=%v id1=%s id2=%s err=%v", created2, j1.ID, j2.ID, err)
	}

	_, _, err = client.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name: "bad-cycle",
		Steps: []domain.WorkflowStepSpec{
			{Key: "a", Type: "dag_step", DependsOn: []string{"b"}},
			{Key: "b", Type: "dag_step", DependsOn: []string{"a"}},
		},
	})
	if !errors.Is(err, domain.ErrCycleDetected) {
		t.Fatalf("expected ErrCycleDetected over HTTP, got %v", err)
	}
}

func TestAPIRemoteWorkerDAGAndDLQReplay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv, client := newTestAPIServer(t)
	srv.StartReaper(ctx, 50*time.Millisecond)

	wf, created, err := client.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name: "http-diamond",
		Steps: []domain.WorkflowStepSpec{
			{Key: "extract", Type: "dag_step", Payload: json.RawMessage(`{"ms":10}`)},
			{Key: "branch_1", Type: "dag_step", Payload: json.RawMessage(`{"ms":10}`), DependsOn: []string{"extract"}},
			{Key: "branch_2", Type: "dag_step", Payload: json.RawMessage(`{"ms":10}`), DependsOn: []string{"extract"}},
			{Key: "join", Type: "dag_step", Payload: json.RawMessage(`{"ms":10}`), DependsOn: []string{"branch_1", "branch_2"}},
		},
	})
	if err != nil || !created {
		t.Fatalf("SubmitWorkflow failed: created=%v err=%v", created, err)
	}

	dlqJob, _, err := client.SubmitJob(ctx, domain.SubmitJobRequest{
		Type:        "flaky",
		Payload:     json.RawMessage(`{"always_fail":true}`),
		MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("SubmitJob flaky failed: %v", err)
	}

	runner, err := worker.NewRunner(worker.Config{
		WorkerID:          "http-worker-1",
		Concurrency:       4,
		PollInterval:      10 * time.Millisecond,
		LeaseDuration:     300 * time.Millisecond,
		HeartbeatInterval: 80 * time.Millisecond,
		Backend:           client,
	})
	if err != nil {
		t.Fatalf("NewRunner failed: %v", err)
	}

	done := make(chan struct{})
	go func() {
		_ = runner.Run(ctx)
		close(done)
	}()

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		wDetail, err1 := client.GetWorkflow(ctx, wf.Workflow.ID)
		fJob, err2 := client.GetJob(ctx, dlqJob.ID)
		if err1 == nil && err2 == nil && wDetail.Workflow.Status == domain.WorkflowSucceeded && fJob.Status == domain.StatusDLQ {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	<-done

	wDetail, err := client.GetWorkflow(context.Background(), wf.Workflow.ID)
	if err != nil || wDetail.Workflow.Status != domain.WorkflowSucceeded {
		t.Fatalf("expected workflow succeeded over HTTP, got %+v err=%v", wDetail, err)
	}

	replayed, err := client.ReplayDLQJob(context.Background(), dlqJob.ID)
	if err != nil || replayed.Status != domain.StatusQueued {
		t.Fatalf("expected DLQ replay to requeue job, got %+v err=%v", replayed, err)
	}

	metrics, err := client.GetMetrics(context.Background())
	if err != nil {
		t.Fatalf("GetMetrics failed: %v", err)
	}
	if metrics.Stats.Succeeded != 4 || metrics.Stats.Queued != 1 || metrics.ClaimsTotal < 5 {
		t.Fatalf("unexpected HTTP metrics: %+v", metrics)
	}
}
