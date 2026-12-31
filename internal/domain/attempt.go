// Domain types and statuses for per-attempt job execution history and audit trails.
package domain

import (
	"encoding/json"
	"time"
)

type AttemptStatus string

const (
	AttemptLeased    AttemptStatus = "leased"
	AttemptRunning   AttemptStatus = "running"
	AttemptSucceeded AttemptStatus = "succeeded"
	AttemptFailed    AttemptStatus = "failed"
	AttemptExpired   AttemptStatus = "expired"
)

type JobAttempt struct {
	ID         int64           `json:"id"`
	JobID      string          `json:"job_id"`
	Attempt    int             `json:"attempt"`
	WorkerID   string          `json:"worker_id"`
	LeaseToken string          `json:"lease_token,omitempty"`
	Status     AttemptStatus   `json:"status"`
	Error      string          `json:"error,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
	ClaimedAt  time.Time       `json:"claimed_at"`
	StartedAt  *time.Time      `json:"started_at,omitempty"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
}
