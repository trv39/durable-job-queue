// Server-side broadcast notifier, HTTP batch-claim long-polling endpoint, and client batch-claim methods.
package api

import (
	"context"
	"net/http"
	"sync"
	"time"

	"s6-durable-job-queue/internal/domain"
)

type workBroadcaster struct {
	mu sync.Mutex
	ch chan struct{}
}

func newWorkBroadcaster() *workBroadcaster {
	return &workBroadcaster{
		ch: make(chan struct{}),
	}
}

func (b *workBroadcaster) waitChan() <-chan struct{} {
	b.mu.Lock()
	ch := b.ch
	b.mu.Unlock()
	return ch
}

func (b *workBroadcaster) notify() {
	b.mu.Lock()
	close(b.ch)
	b.ch = make(chan struct{})
	b.mu.Unlock()
}

func (s *Server) notifyWork() {
	if s.workNotify != nil {
		s.workNotify.notify()
	}
}

type claimBatchRequest struct {
	WorkerID string `json:"worker_id"`
	LeaseMS  int64  `json:"lease_ms"`
	Limit    int    `json:"limit"`
	WaitMS   int64  `json:"wait_ms"`
}

func (s *Server) handleWorkerClaimBatch(w http.ResponseWriter, r *http.Request) {
	var req claimBatchRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.Limit <= 0 {
		req.Limit = 1
	}
	if req.Limit > 100 {
		req.Limit = 100
	}
	if req.WaitMS < 0 {
		req.WaitMS = 0
	}
	if req.WaitMS > 5000 {
		req.WaitMS = 5000
	}

	leaseDur := time.Duration(req.LeaseMS) * time.Millisecond
	waitDur := time.Duration(req.WaitMS) * time.Millisecond
	deadline := time.Now().Add(waitDur)

	for {
		var ch <-chan struct{}
		if s.workNotify != nil {
			ch = s.workNotify.waitChan()
		}

		jobs, err := s.repo.ClaimJobsBatch(r.Context(), req.WorkerID, leaseDur, req.Limit)
		if err != nil {
			writeError(w, err)
			return
		}
		if len(jobs) > 0 {
			s.claimsTotal.Add(int64(len(jobs)))
			writeJSON(w, http.StatusOK, jobs)
			return
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		step := remaining
		if step > 50*time.Millisecond {
			step = 50 * time.Millisecond
		}

		timer := time.NewTimer(step)
		select {
		case <-r.Context().Done():
			timer.Stop()
			return
		case <-ch:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (c *Client) ClaimJobsBatch(ctx context.Context, workerID string, leaseDuration time.Duration, limit int) ([]*domain.Job, error) {
	return c.ClaimJobsBatchWait(ctx, workerID, leaseDuration, limit, 0)
}

func (c *Client) ClaimJobsBatchWait(ctx context.Context, workerID string, leaseDuration time.Duration, limit int, wait time.Duration) ([]*domain.Job, error) {
	var out []*domain.Job
	req := claimBatchRequest{
		WorkerID: workerID,
		LeaseMS:  leaseDuration.Milliseconds(),
		Limit:    limit,
		WaitMS:   wait.Milliseconds(),
	}
	status, body, err := c.doJSON(ctx, http.MethodPost, "/worker/claim-batch", req, &out)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNoContent {
		return nil, nil
	}
	if status != http.StatusOK {
		return nil, parseAPIError(status, body)
	}
	return out, nil
}
