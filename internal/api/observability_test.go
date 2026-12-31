// HTTP tests verifying GET /jobs/{id}/attempts, GET /workflows, and GET /metrics/prometheus.
package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
	"s6-durable-job-queue/internal/store"
)

func TestAPIAttemptsWorkflowsAndPrometheus(t *testing.T) {
	ctx := context.Background()
	repo, err := store.NewSQLiteStore(store.SQLiteConfig{
		Path:        filepath.Join(t.TempDir(), "obs.db"),
		BaseBackoff: 10 * time.Millisecond,
		MaxBackoff:  50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSQLiteStore failed: %v", err)
	}
	defer repo.Close()

	srv := NewServer(repo)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	client := NewClient(ts.URL)

	job, _, err := client.SubmitJob(ctx, domain.SubmitJobRequest{
		Type:        "sleep",
		Payload:     json.RawMessage(`{"ms":5}`),
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("SubmitJob failed: %v", err)
	}

	claimed, err := client.ClaimNextJob(ctx, "obs-worker", 2*time.Second)
	if err != nil || claimed == nil {
		t.Fatalf("ClaimNextJob failed: %v", err)
	}
	if err := client.MarkRunning(ctx, claimed.ID, "obs-worker", claimed.LeaseToken); err != nil {
		t.Fatalf("MarkRunning failed: %v", err)
	}
	if err := client.CompleteJob(ctx, claimed.ID, "obs-worker", claimed.LeaseToken, json.RawMessage(`{"done":1}`)); err != nil {
		t.Fatalf("CompleteJob failed: %v", err)
	}

	attempts, err := client.ListJobAttempts(ctx, job.ID)
	if err != nil || len(attempts) != 1 || attempts[0].Status != domain.AttemptSucceeded {
		t.Fatalf("unexpected attempts response: %+v err=%v", attempts, err)
	}

	wf, _, err := client.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name: "obs-dag",
		Steps: []domain.WorkflowStepSpec{
			{Key: "a", Type: "dag_step"},
			{Key: "b", Type: "dag_step", DependsOn: []string{"a"}},
		},
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow failed: %v", err)
	}

	wfs, err := client.ListWorkflows(ctx, 10)
	if err != nil || len(wfs) != 1 || wfs[0].ID != wf.Workflow.ID {
		t.Fatalf("unexpected ListWorkflows response: %+v err=%v", wfs, err)
	}

	resp, err := http.Get(ts.URL + "/metrics/prometheus")
	if err != nil {
		t.Fatalf("GET /metrics/prometheus failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for /metrics/prometheus, got %d", resp.StatusCode)
	}
	raw, _ := io.ReadAll(resp.Body)
	body := string(raw)
	for _, needle := range []string{
		`jobqueue_jobs_by_status{status="succeeded"} 1`,
		`jobqueue_jobs_by_status{status="queued"} 1`,
		`jobqueue_jobs_by_status{status="pending"} 1`,
		`jobqueue_claims_total 1`,
	} {
		if !strings.Contains(body, needle) {
			t.Fatalf("prometheus output missing %q:\n%s", needle, body)
		}
	}
}
