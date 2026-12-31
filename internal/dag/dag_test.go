// Unit tests for DAG validation, topological ordering, cycle rejection, and invalid workflow specs.
package dag

import (
	"errors"
	"testing"

	"s6-durable-job-queue/internal/domain"
)

func TestValidateDAGSuccess(t *testing.T) {
	req := domain.SubmitWorkflowRequest{
		Name: "etl-diamond",
		Steps: []domain.WorkflowStepSpec{
			{Key: "extract", Type: "dag_step"},
			{Key: "transform_a", Type: "dag_step", DependsOn: []string{"extract"}},
			{Key: "transform_b", Type: "dag_step", DependsOn: []string{"extract"}},
			{Key: "aggregate", Type: "dag_step", DependsOn: []string{"transform_a", "transform_b"}},
		},
	}

	order, err := Validate(req)
	if err != nil {
		t.Fatalf("expected valid DAG, got error: %v", err)
	}
	if len(order) != 4 {
		t.Fatalf("expected 4 ordered steps, got %d", len(order))
	}
	if order[0] != "extract" || order[3] != "aggregate" {
		t.Fatalf("unexpected topological order: %v", order)
	}
}

func TestValidateDAGRejectsCycle(t *testing.T) {
	cyclic := domain.SubmitWorkflowRequest{
		Name: "cyclic",
		Steps: []domain.WorkflowStepSpec{
			{Key: "a", Type: "dag_step", DependsOn: []string{"c"}},
			{Key: "b", Type: "dag_step", DependsOn: []string{"a"}},
			{Key: "c", Type: "dag_step", DependsOn: []string{"b"}},
		},
	}

	if _, err := Validate(cyclic); !errors.Is(err, domain.ErrCycleDetected) {
		t.Fatalf("expected ErrCycleDetected for 3-node cycle, got %v", err)
	}

	selfLoop := domain.SubmitWorkflowRequest{
		Name: "self-loop",
		Steps: []domain.WorkflowStepSpec{
			{Key: "a", Type: "dag_step", DependsOn: []string{"a"}},
		},
	}

	if _, err := Validate(selfLoop); !errors.Is(err, domain.ErrCycleDetected) {
		t.Fatalf("expected ErrCycleDetected for self-loop, got %v", err)
	}
}

func TestValidateDAGRejectsInvalidSpecs(t *testing.T) {
	cases := []struct {
		name string
		req  domain.SubmitWorkflowRequest
	}{
		{
			name: "empty steps",
			req:  domain.SubmitWorkflowRequest{Name: "empty"},
		},
		{
			name: "duplicate key",
			req: domain.SubmitWorkflowRequest{
				Name: "dup",
				Steps: []domain.WorkflowStepSpec{
					{Key: "a", Type: "dag_step"},
					{Key: "a", Type: "dag_step"},
				},
			},
		},
		{
			name: "unknown dependency",
			req: domain.SubmitWorkflowRequest{
				Name: "missing-dep",
				Steps: []domain.WorkflowStepSpec{
					{Key: "a", Type: "dag_step", DependsOn: []string{"ghost"}},
				},
			},
		},
		{
			name: "bad failure policy",
			req: domain.SubmitWorkflowRequest{
				Name:          "bad-policy",
				FailurePolicy: "ignore_everything",
				Steps: []domain.WorkflowStepSpec{
					{Key: "a", Type: "dag_step"},
				},
			},
		},
	}

	for _, tc := range cases {
		if _, err := Validate(tc.req); !errors.Is(err, domain.ErrInvalidDAG) {
			t.Fatalf("case %q: expected ErrInvalidDAG, got %v", tc.name, err)
		}
	}
}
