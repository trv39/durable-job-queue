// Integration tests for SQLite DAG workflows: fan-out/fan-in unlocking, failure policies, idempotency, and cancellation.
package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
)

func jobsByStepKey(jobs []*domain.Job) map[string]*domain.Job {
	out := make(map[string]*domain.Job, len(jobs))
	for _, j := range jobs {
		out[j.StepKey] = j
	}
	return out
}

func TestWorkflowFanOutFanInUnlocking(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, nil)

	detail, created, err := s.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name: "diamond-etl",
		Steps: []domain.WorkflowStepSpec{
			{Key: "extract", Type: "dag_step", MaxAttempts: 2},
			{Key: "transform_a", Type: "dag_step", MaxAttempts: 2, DependsOn: []string{"extract"}},
			{Key: "transform_b", Type: "dag_step", MaxAttempts: 2, DependsOn: []string{"extract"}},
			{Key: "aggregate", Type: "dag_step", MaxAttempts: 2, DependsOn: []string{"transform_a", "transform_b"}},
		},
	})
	if err != nil || !created {
		t.Fatalf("SubmitWorkflow failed: created=%v err=%v", created, err)
	}

	byKey := jobsByStepKey(detail.Jobs)
	if byKey["extract"].Status != domain.StatusQueued {
		t.Fatalf("expected extract queued, got %s", byKey["extract"].Status)
	}
	for _, key := range []string{"transform_a", "transform_b", "aggregate"} {
		if byKey[key].Status != domain.StatusPending {
			t.Fatalf("expected %s pending initially, got %s", key, byKey[key].Status)
		}
	}

	c1, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || c1 == nil || c1.StepKey != "extract" {
		t.Fatalf("expected to claim extract, got %+v err=%v", c1, err)
	}
	none, err := s.ClaimNextJob(ctx, "w2", 5*time.Second)
	if err != nil || none != nil {
		t.Fatalf("expected no other claimable jobs before extract finishes, got %+v err=%v", none, err)
	}
	if err := s.CompleteJob(ctx, c1.ID, "w1", c1.LeaseToken, json.RawMessage(`{"rows":100}`)); err != nil {
		t.Fatalf("complete extract failed: %v", err)
	}

	c2, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	c3, err2 := s.ClaimNextJob(ctx, "w2", 5*time.Second)
	if err != nil || err2 != nil || c2 == nil || c3 == nil {
		t.Fatalf("expected both fan-out transforms to be claimable, got c2=%+v c3=%+v errs=%v,%v", c2, c3, err, err2)
	}

	if err := s.CompleteJob(ctx, c2.ID, "w1", c2.LeaseToken, json.RawMessage(`{}`)); err != nil {
		t.Fatalf("complete first transform failed: %v", err)
	}

	stillBlocked, err := s.ClaimNextJob(ctx, "w3", 5*time.Second)
	if err != nil || stillBlocked != nil {
		t.Fatalf("expected aggregate to wait until both parents succeed, got %+v err=%v", stillBlocked, err)
	}

	if err := s.CompleteJob(ctx, c3.ID, "w2", c3.LeaseToken, json.RawMessage(`{}`)); err != nil {
		t.Fatalf("complete second transform failed: %v", err)
	}

	c4, err := s.ClaimNextJob(ctx, "w3", 5*time.Second)
	if err != nil || c4 == nil || c4.StepKey != "aggregate" {
		t.Fatalf("expected aggregate unlocked after fan-in, got %+v err=%v", c4, err)
	}
	if err := s.CompleteJob(ctx, c4.ID, "w3", c4.LeaseToken, json.RawMessage(`{"done":true}`)); err != nil {
		t.Fatalf("complete aggregate failed: %v", err)
	}

	finalWF, err := s.GetWorkflow(ctx, detail.Workflow.ID)
	if err != nil {
		t.Fatalf("GetWorkflow failed: %v", err)
	}
	if finalWF.Workflow.Status != domain.WorkflowSucceeded {
		t.Fatalf("expected workflow succeeded, got %s", finalWF.Workflow.Status)
	}
}

func TestWorkflowFailurePropagationCancelDownstream(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, nil)

	detail, _, err := s.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name:          "cancel-downstream-test",
		FailurePolicy: domain.FailurePolicyCancelDownstream,
		Steps: []domain.WorkflowStepSpec{
			{Key: "branch_a", Type: "flaky", Priority: 10, MaxAttempts: 1},
			{Key: "after_a", Type: "dag_step", MaxAttempts: 1, DependsOn: []string{"branch_a"}},
			{Key: "branch_b", Type: "dag_step", Priority: 1, MaxAttempts: 1},
		},
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow failed: %v", err)
	}

	c1, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || c1 == nil || c1.StepKey != "branch_a" {
		t.Fatalf("expected branch_a first, got %+v err=%v", c1, err)
	}
	if _, err := s.FailJob(ctx, c1.ID, "w1", c1.LeaseToken, "boom"); err != nil {
		t.Fatalf("FailJob branch_a failed: %v", err)
	}

	mid, err := s.GetWorkflow(ctx, detail.Workflow.ID)
	if err != nil {
		t.Fatalf("GetWorkflow failed: %v", err)
	}
	byKey := jobsByStepKey(mid.Jobs)
	if byKey["after_a"].Status != domain.StatusCanceled {
		t.Fatalf("expected after_a canceled, got %s", byKey["after_a"].Status)
	}
	if byKey["branch_b"].Status != domain.StatusQueued {
		t.Fatalf("expected independent branch_b still queued, got %s", byKey["branch_b"].Status)
	}

	c2, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || c2 == nil || c2.StepKey != "branch_b" {
		t.Fatalf("expected branch_b claimable, got %+v err=%v", c2, err)
	}
	if err := s.CompleteJob(ctx, c2.ID, "w1", c2.LeaseToken, json.RawMessage(`{}`)); err != nil {
		t.Fatalf("CompleteJob branch_b failed: %v", err)
	}

	done, err := s.GetWorkflow(ctx, detail.Workflow.ID)
	if err != nil {
		t.Fatalf("GetWorkflow failed: %v", err)
	}
	if done.Workflow.Status != domain.WorkflowFailed {
		t.Fatalf("expected workflow failed after DLQ branch, got %s", done.Workflow.Status)
	}
}

func TestWorkflowFailurePolicyFailFast(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, nil)

	detail, _, err := s.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name:          "fail-fast-test",
		FailurePolicy: domain.FailurePolicyFailFast,
		Steps: []domain.WorkflowStepSpec{
			{Key: "branch_a", Type: "flaky", Priority: 10, MaxAttempts: 1},
			{Key: "after_a", Type: "dag_step", MaxAttempts: 1, DependsOn: []string{"branch_a"}},
			{Key: "branch_b", Type: "dag_step", Priority: 1, MaxAttempts: 1},
		},
	})
	if err != nil {
		t.Fatalf("SubmitWorkflow failed: %v", err)
	}

	c1, err := s.ClaimNextJob(ctx, "w1", 5*time.Second)
	if err != nil || c1 == nil || c1.StepKey != "branch_a" {
		t.Fatalf("expected branch_a first, got %+v err=%v", c1, err)
	}
	if _, err := s.FailJob(ctx, c1.ID, "w1", c1.LeaseToken, "fatal"); err != nil {
		t.Fatalf("FailJob branch_a failed: %v", err)
	}

	done, err := s.GetWorkflow(ctx, detail.Workflow.ID)
	if err != nil {
		t.Fatalf("GetWorkflow failed: %v", err)
	}
	byKey := jobsByStepKey(done.Jobs)
	if byKey["after_a"].Status != domain.StatusCanceled || byKey["branch_b"].Status != domain.StatusCanceled {
		t.Fatalf("expected both after_a and branch_b canceled under fail_fast, got %s and %s", byKey["after_a"].Status, byKey["branch_b"].Status)
	}
	if done.Workflow.Status != domain.WorkflowFailed {
		t.Fatalf("expected workflow failed, got %s", done.Workflow.Status)
	}
}

func TestWorkflowCancelAndIdempotency(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, nil)

	req := domain.SubmitWorkflowRequest{
		Name:           "cancel-me",
		IdempotencyKey: "wf-key-1",
		Steps: []domain.WorkflowStepSpec{
			{Key: "step1", Type: "sleep"},
			{Key: "step2", Type: "sleep", DependsOn: []string{"step1"}},
		},
	}

	d1, c1, err := s.SubmitWorkflow(ctx, req)
	if err != nil || !c1 {
		t.Fatalf("first submit failed: created=%v err=%v", c1, err)
	}
	d2, c2, err := s.SubmitWorkflow(ctx, req)
	if err != nil || c2 {
		t.Fatalf("duplicate submit failed: created=%v err=%v", c2, err)
	}
	if d1.Workflow.ID != d2.Workflow.ID {
		t.Fatalf("expected identical workflow ID, got %s vs %s", d1.Workflow.ID, d2.Workflow.ID)
	}

	canceledDetail, err := s.CancelWorkflow(ctx, d1.Workflow.ID)
	if err != nil {
		t.Fatalf("CancelWorkflow failed: %v", err)
	}
	if canceledDetail.Workflow.Status != domain.WorkflowCanceled {
		t.Fatalf("expected workflow canceled, got %s", canceledDetail.Workflow.Status)
	}

	isCanceled, err := s.IsWorkflowCanceled(ctx, d1.Workflow.ID)
	if err != nil || !isCanceled {
		t.Fatalf("expected IsWorkflowCanceled=true, got %v err=%v", isCanceled, err)
	}
}
