// Unit test verifying timeout_seconds persistence and validation for jobs and workflow steps.
package store

import (
	"context"
	"testing"

	"s6-durable-job-queue/internal/domain"
)

func TestTimeoutSecondsPersistenceAndValidation(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, nil)

	if _, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
		Type:           "sleep",
		TimeoutSeconds: -1,
	}); err == nil {
		t.Fatalf("expected error for negative job timeout_seconds")
	}

	job, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
		Type:           "sleep",
		TimeoutSeconds: 5,
	})
	if err != nil {
		t.Fatalf("enqueue with timeout failed: %v", err)
	}
	if job.TimeoutSeconds != 5 {
		t.Fatalf("expected TimeoutSeconds=5, got %d", job.TimeoutSeconds)
	}

	wf, _, err := s.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name: "timeout-wf",
		Steps: []domain.WorkflowStepSpec{
			{Key: "s1", Type: "dag_step", TimeoutSeconds: 12},
		},
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow with timeout failed: %v", err)
	}
	if len(wf.Jobs) != 1 || wf.Jobs[0].TimeoutSeconds != 12 {
		t.Fatalf("expected workflow step TimeoutSeconds=12, got %+v", wf.Jobs)
	}
}
