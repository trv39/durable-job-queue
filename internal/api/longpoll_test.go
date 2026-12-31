// HTTP tests verifying instant long-poll wakeup on job submission and batch claiming over /worker/claim-batch.
package api

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
)

func TestAPILongPollWakeupAndBatchClaim(t *testing.T) {
	ctx := context.Background()
	_, client := newTestAPIServer(t)

	type claimRes struct {
		jobs []*domain.Job
		err  error
		dur  time.Duration
	}
	resCh := make(chan claimRes, 1)

	go func() {
		start := time.Now()
		jobs, err := client.ClaimJobsBatchWait(ctx, "lp-worker", 2*time.Second, 4, 2*time.Second)
		resCh <- claimRes{jobs: jobs, err: err, dur: time.Since(start)}
	}()

	time.Sleep(60 * time.Millisecond)
	submitted, created, err := client.SubmitJob(ctx, domain.SubmitJobRequest{
		Type:    "cpu_hash",
		Payload: json.RawMessage(`{"iterations":100}`),
	})
	if err != nil || !created {
		t.Fatalf("SubmitJob failed: created=%v err=%v", created, err)
	}

	got := <-resCh
	if got.err != nil {
		t.Fatalf("ClaimJobsBatchWait failed: %v", got.err)
	}
	if len(got.jobs) != 1 || got.jobs[0].ID != submitted.ID {
		t.Fatalf("expected claimed job %s, got %+v", submitted.ID, got.jobs)
	}
	if got.dur > 500*time.Millisecond {
		t.Fatalf("expected fast wakeup well under 2s wait, took %v", got.dur)
	}

	for i := 0; i < 5; i++ {
		if _, _, err := client.SubmitJob(ctx, domain.SubmitJobRequest{Type: "cpu_hash"}); err != nil {
			t.Fatalf("submit %d failed: %v", i, err)
		}
	}

	b1, err := client.ClaimJobsBatch(ctx, "batch-w", 2*time.Second, 4)
	if err != nil || len(b1) != 4 {
		t.Fatalf("expected 4 jobs in first batch, got %d err=%v", len(b1), err)
	}
	b2, err := client.ClaimJobsBatch(ctx, "batch-w", 2*time.Second, 4)
	if err != nil || len(b2) != 1 {
		t.Fatalf("expected 1 job in second batch, got %d err=%v", len(b2), err)
	}

	metrics, err := client.GetMetrics(ctx)
	if err != nil {
		t.Fatalf("GetMetrics failed: %v", err)
	}
	if metrics.ClaimsTotal != 6 {
		t.Fatalf("expected ClaimsTotal=6, got %d", metrics.ClaimsTotal)
	}
}
