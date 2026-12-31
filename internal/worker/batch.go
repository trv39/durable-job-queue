// Demand-driven batch claiming and long-polling worker pool dispatching jobs only to idle goroutine slots.
package worker

import (
	"context"
	"sync"
	"time"

	"s6-durable-job-queue/internal/domain"
)

type BatchClaimer interface {
	ClaimJobsBatch(ctx context.Context, workerID string, leaseDuration time.Duration, limit int) ([]*domain.Job, error)
}

type LongPollBatchClaimer interface {
	ClaimJobsBatchWait(ctx context.Context, workerID string, leaseDuration time.Duration, limit int, wait time.Duration) ([]*domain.Job, error)
}

func (r *Runner) supportsBatch() bool {
	if _, ok := r.cfg.Backend.(LongPollBatchClaimer); ok {
		return true
	}
	_, ok := r.cfg.Backend.(BatchClaimer)
	return ok
}

func (r *Runner) runBatch(ctx context.Context) error {
	maxBatch := r.cfg.BatchSize
	if maxBatch <= 0 || maxBatch > r.cfg.Concurrency {
		maxBatch = r.cfg.Concurrency
	}

	jobsCh := make(chan *domain.Job, r.cfg.Concurrency)
	slots := make(chan struct{}, r.cfg.Concurrency)
	for i := 0; i < r.cfg.Concurrency; i++ {
		slots <- struct{}{}
	}

	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobsCh {
				owner := job.LeaseOwner
				if owner == "" {
					owner = r.cfg.WorkerID
				}
				r.processJob(ctx, owner, job)
				slots <- struct{}{}
			}
		}()
	}

	r.fetchLoop(ctx, maxBatch, slots, jobsCh)
	close(jobsCh)
	wg.Wait()
	return ctx.Err()
}

func (r *Runner) fetchLoop(ctx context.Context, maxBatch int, slots chan struct{}, jobsCh chan<- *domain.Job) {
	lpClaimer, isLongPoll := r.cfg.Backend.(LongPollBatchClaimer)
	batchClaimer, _ := r.cfg.Backend.(BatchClaimer)

	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-slots:
		}
		if ctx.Err() != nil {
			slots <- struct{}{}
			return
		}

		want := 1
		draining := true
		for draining && want < maxBatch {
			select {
			case <-slots:
				want++
			default:
				draining = false
			}
		}

		var jobs []*domain.Job
		var err error
		if isLongPoll {
			jobs, err = lpClaimer.ClaimJobsBatchWait(ctx, r.cfg.WorkerID, r.cfg.LeaseDuration, want, r.cfg.LongPollWait)
		} else {
			jobs, err = batchClaimer.ClaimJobsBatch(ctx, r.cfg.WorkerID, r.cfg.LeaseDuration, want)
		}

		if err != nil {
			for i := 0; i < want; i++ {
				slots <- struct{}{}
			}
			if ctx.Err() != nil {
				return
			}
			_ = sleepWithContext(ctx, r.cfg.PollInterval)
			continue
		}

		for i := len(jobs); i < want; i++ {
			slots <- struct{}{}
		}

		if len(jobs) == 0 {
			if ctx.Err() != nil {
				return
			}
			if !isLongPoll {
				_ = sleepWithContext(ctx, r.cfg.PollInterval)
			}
			continue
		}

		for _, job := range jobs {
			jobsCh <- job
		}
	}
}
