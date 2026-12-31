// Core domain structs, job lifecycle statuses, and sentinel errors for the durable queue.
package domain

import (
	"encoding/json"
	"errors"
	"time"
)

type JobStatus string

const (
	StatusPending   JobStatus = "pending"
	StatusQueued    JobStatus = "queued"
	StatusLeased    JobStatus = "leased"
	StatusRunning   JobStatus = "running"
	StatusRetrying  JobStatus = "retrying"
	StatusSucceeded JobStatus = "succeeded"
	StatusDLQ       JobStatus = "dlq"
	StatusCanceled  JobStatus = "canceled"
)

var (
	ErrNotFound     = errors.New("job not found")
	ErrInvalidLease = errors.New("invalid or expired job lease")
	ErrInvalidState = errors.New("invalid job state for this operation")
)

type Job struct {
	ID             string          `json:"id"`
	WorkflowID     string          `json:"workflow_id,omitempty"`
	StepKey        string          `json:"step_key,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"`
	Status         JobStatus       `json:"status"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	LeaseOwner     string          `json:"lease_owner,omitempty"`
	LeaseToken     string          `json:"lease_token,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	RunAt          time.Time       `json:"run_at"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	CompletedAt    *time.Time      `json:"completed_at,omitempty"`
	Result         json.RawMessage `json:"result,omitempty"`
	LastError      string          `json:"last_error,omitempty"`
	FailurePolicy  string          `json:"failure_policy,omitempty"`
	TimeoutSeconds int             `json:"timeout_seconds,omitempty"`
}

type SubmitJobRequest struct {
	IdempotencyKey string          `json:"idempotency_key"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"`
	MaxAttempts    int             `json:"max_attempts"`
	DelaySeconds   int             `json:"delay_seconds"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	RunAt          *time.Time      `json:"run_at,omitempty"`
}

type QueueStats struct {
	Pending   int `json:"pending"`
	Queued    int `json:"queued"`
	Leased    int `json:"leased"`
	Running   int `json:"running"`
	Retrying  int `json:"retrying"`
	Succeeded int `json:"succeeded"`
	DLQ       int `json:"dlq"`
	Canceled  int `json:"canceled"`
	Total     int `json:"total"`
}
