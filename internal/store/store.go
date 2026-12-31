// Storage repository interface designed to support pure-Go SQLite now and PostgreSQL later.
package store

import (
	"context"
	"encoding/json"
	"time"

	"s6-durable-job-queue/internal/domain"
)

type Repository interface {
	Close() error
	EnqueueJob(ctx context.Context, req domain.SubmitJobRequest) (*domain.Job, bool, error)
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	ListJobs(ctx context.Context, status domain.JobStatus, limit int) ([]*domain.Job, error)
	ListJobAttempts(ctx context.Context, jobID string) ([]*domain.JobAttempt, error)
	ClaimNextJob(ctx context.Context, workerID string, leaseDuration time.Duration) (*domain.Job, error)
	ClaimJobsBatch(ctx context.Context, workerID string, leaseDuration time.Duration, limit int) ([]*domain.Job, error)
	MarkRunning(ctx context.Context, jobID string, workerID string, leaseToken string) error
	Heartbeat(ctx context.Context, jobID string, workerID string, leaseToken string, leaseDuration time.Duration) error
	CompleteJob(ctx context.Context, jobID string, workerID string, leaseToken string, result json.RawMessage) error
	FailJob(ctx context.Context, jobID string, workerID string, leaseToken string, errMsg string) (*domain.Job, error)
	ReclaimExpiredLeases(ctx context.Context) (int, error)
	ReplayDLQJob(ctx context.Context, jobID string) (*domain.Job, error)
	GetStats(ctx context.Context) (domain.QueueStats, error)
	SubmitWorkflow(ctx context.Context, req domain.SubmitWorkflowRequest) (*domain.WorkflowDetail, bool, error)
	GetWorkflow(ctx context.Context, id string) (*domain.WorkflowDetail, error)
	ListWorkflows(ctx context.Context, limit int) ([]*domain.Workflow, error)
	CancelWorkflow(ctx context.Context, id string) (*domain.WorkflowDetail, error)
	IsWorkflowCanceled(ctx context.Context, id string) (bool, error)
}
