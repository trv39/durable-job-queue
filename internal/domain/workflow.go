// Domain types, statuses, failure policies, and errors for parent-child DAG workflows.
package domain

import (
	"encoding/json"
	"errors"
	"time"
)

type WorkflowStatus string

const (
	WorkflowRunning   WorkflowStatus = "running"
	WorkflowSucceeded WorkflowStatus = "succeeded"
	WorkflowFailed    WorkflowStatus = "failed"
	WorkflowCanceled  WorkflowStatus = "canceled"
)

const (
	FailurePolicyCancelDownstream = "cancel_downstream"
	FailurePolicyFailFast         = "fail_fast"
)

var (
	ErrCycleDetected = errors.New("cycle detected in workflow DAG")
	ErrInvalidDAG    = errors.New("invalid workflow DAG specification")
)

type Workflow struct {
	ID             string         `json:"id"`
	Name           string         `json:"name"`
	IdempotencyKey string         `json:"idempotency_key,omitempty"`
	FailurePolicy  string         `json:"failure_policy"`
	Status         WorkflowStatus `json:"status"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
	CompletedAt    *time.Time     `json:"completed_at,omitempty"`
}

type WorkflowStepSpec struct {
	Key         string          `json:"key"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	MaxAttempts    int             `json:"max_attempts"`
	TimeoutSeconds int             `json:"timeout_seconds,omitempty"`
	DependsOn      []string        `json:"depends_on,omitempty"`
}

type SubmitWorkflowRequest struct {
	Name           string             `json:"name"`
	IdempotencyKey string             `json:"idempotency_key,omitempty"`
	FailurePolicy  string             `json:"failure_policy,omitempty"`
	Steps          []WorkflowStepSpec `json:"steps"`
}

type JobEdge struct {
	ParentJobID string `json:"parent_job_id"`
	ChildJobID  string `json:"child_job_id"`
	ParentKey   string `json:"parent_key"`
	ChildKey    string `json:"child_key"`
}

type WorkflowDetail struct {
	Workflow *Workflow `json:"workflow"`
	Jobs     []*Job    `json:"jobs"`
	Edges    []JobEdge `json:"edges"`
}
