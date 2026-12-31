// Concurrent worker runner with goroutine pools, lease heartbeats, and context cancellation on lost lease or canceled workflow.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"s6-durable-job-queue/internal/domain"
)

type Backend interface {
	ClaimNextJob(ctx context.Context, workerID string, leaseDuration time.Duration) (*domain.Job, error)
	MarkRunning(ctx context.Context, jobID string, workerID string, leaseToken string) error
	Heartbeat(ctx context.Context, jobID string, workerID string, leaseToken string, leaseDuration time.Duration) error
	CompleteJob(ctx context.Context, jobID string, workerID string, leaseToken string, result json.RawMessage) error
	FailJob(ctx context.Context, jobID string, workerID string, leaseToken string, errMsg string) (*domain.Job, error)
	IsWorkflowCanceled(ctx context.Context, id string) (bool, error)
}

type Config struct {
	WorkerID          string
	Concurrency       int
	BatchSize         int
	PollInterval      time.Duration
	LongPollWait      time.Duration
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	ShutdownTimeout   time.Duration
	Backend           Backend
	Registry          *Registry
}

type Runner struct {
	cfg Config
}

func NewRunner(cfg Config) (*Runner, error) {
	if cfg.Backend == nil {
		return nil, errors.New("worker backend is required")
	}
	if cfg.WorkerID == "" {
		cfg.WorkerID = "worker"
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 50 * time.Millisecond
	}
	if cfg.LongPollWait <= 0 {
		cfg.LongPollWait = 500 * time.Millisecond
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 5 * time.Second
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = cfg.LeaseDuration / 3
		if cfg.HeartbeatInterval < 20*time.Millisecond {
			cfg.HeartbeatInterval = 20 * time.Millisecond
		}
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 5 * time.Second
	}
	if cfg.Registry == nil {
		cfg.Registry = NewDefaultRegistry()
	}
	return &Runner{cfg: cfg}, nil
}

func (r *Runner) Run(ctx context.Context) error {
	if r.supportsBatch() {
		return r.runBatch(ctx)
	}
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Concurrency; i++ {
		slot := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.loop(ctx, slot)
		}()
	}
	wg.Wait()
	return ctx.Err()
}

func (r *Runner) loop(ctx context.Context, slot int) {
	ownerID := fmt.Sprintf("%s-g%d", r.cfg.WorkerID, slot)
	for {
		if ctx.Err() != nil {
			return
		}
		job, err := r.cfg.Backend.ClaimNextJob(ctx, ownerID, r.cfg.LeaseDuration)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			_ = sleepWithContext(ctx, r.cfg.PollInterval)
			continue
		}
		if job == nil {
			_ = sleepWithContext(ctx, r.cfg.PollInterval)
			continue
		}
		r.processJob(ctx, ownerID, job)
	}
}

func (r *Runner) processJob(ctx context.Context, ownerID string, job *domain.Job) {
	if err := r.cfg.Backend.MarkRunning(ctx, job.ID, ownerID, job.LeaseToken); err != nil {
		return
	}

	handler, ok := r.cfg.Registry.Get(job.Type)
	if !ok {
		r.failWithTimeout(job.ID, ownerID, job.LeaseToken, fmt.Sprintf("unknown job type: %s", job.Type))
		return
	}

	var jobCtx context.Context
	var cancelJob context.CancelFunc
	if job.TimeoutSeconds > 0 {
		jobCtx, cancelJob = context.WithTimeout(context.Background(), time.Duration(job.TimeoutSeconds)*time.Second)
	} else {
		jobCtx, cancelJob = context.WithCancel(context.Background())
	}
	defer cancelJob()

	hbStop := make(chan struct{})
	hbDone := make(chan struct{})
	drainDone := make(chan struct{})
	var leaseLost atomic.Bool
	var workflowCanceled atomic.Bool
	var shutdownAborted atomic.Bool

	go func() {
		defer close(drainDone)
		select {
		case <-hbStop:
			return
		case <-ctx.Done():
			timer := time.NewTimer(r.cfg.ShutdownTimeout)
			defer timer.Stop()
			select {
			case <-hbStop:
				return
			case <-timer.C:
				shutdownAborted.Store(true)
				cancelJob()
				return
			}
		}
	}()

	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(r.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbStop:
				return
			case <-jobCtx.Done():
				return
			case <-ticker.C:
				hbCtx, cancelHB := context.WithTimeout(context.Background(), r.cfg.LeaseDuration)
				err := r.cfg.Backend.Heartbeat(hbCtx, job.ID, ownerID, job.LeaseToken, r.cfg.LeaseDuration)
				if errors.Is(err, domain.ErrInvalidLease) {
					cancelHB()
					leaseLost.Store(true)
					cancelJob()
					return
				}
				if job.WorkflowID != "" {
					canceled, wfErr := r.cfg.Backend.IsWorkflowCanceled(hbCtx, job.WorkflowID)
					if wfErr == nil && canceled {
						cancelHB()
						workflowCanceled.Store(true)
						cancelJob()
						return
					}
				}
				cancelHB()
			}
		}
	}()

	result, execErr := handler(jobCtx, job)
	close(hbStop)
	<-hbDone
	<-drainDone

	if leaseLost.Load() || workflowCanceled.Load() || shutdownAborted.Load() {
		return
	}
	if job.TimeoutSeconds > 0 && errors.Is(jobCtx.Err(), context.DeadlineExceeded) {
		r.failWithTimeout(job.ID, ownerID, job.LeaseToken, fmt.Sprintf("job execution timed out after %ds", job.TimeoutSeconds))
		return
	}
	if execErr != nil {
		r.failWithTimeout(job.ID, ownerID, job.LeaseToken, execErr.Error())
		return
	}
	r.completeWithTimeout(job.ID, ownerID, job.LeaseToken, result)
}

func (r *Runner) completeWithTimeout(jobID string, ownerID string, leaseToken string, result json.RawMessage) {
	cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = r.cfg.Backend.CompleteJob(cCtx, jobID, ownerID, leaseToken, result)
}

func (r *Runner) failWithTimeout(jobID string, ownerID string, leaseToken string, errMsg string) {
	fCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = r.cfg.Backend.FailJob(fCtx, jobID, ownerID, leaseToken, errMsg)
}
