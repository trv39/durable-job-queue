// Unit and race-detector tests verifying priority-ordered batch claiming and zero duplicate claims under concurrency.
package store

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
)

func TestClaimJobsBatchPriorityAndLimit(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, nil)

	low, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "cpu_hash", Priority: 1})
	if err != nil {
		t.Fatalf("enqueue low failed: %v", err)
	}
	mid, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "cpu_hash", Priority: 5})
	if err != nil {
		t.Fatalf("enqueue mid failed: %v", err)
	}
	high, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "cpu_hash", Priority: 10})
	if err != nil {
		t.Fatalf("enqueue high failed: %v", err)
	}

	batch1, err := s.ClaimJobsBatch(ctx, "worker-batch", 5*time.Second, 2)
	if err != nil {
		t.Fatalf("ClaimJobsBatch 1 failed: %v", err)
	}
	if len(batch1) != 2 {
		t.Fatalf("expected 2 jobs in first batch, got %d", len(batch1))
	}
	if batch1[0].ID != high.ID || batch1[1].ID != mid.ID {
		t.Fatalf("expected priority order [%s, %s], got [%s, %s]", high.ID, mid.ID, batch1[0].ID, batch1[1].ID)
	}
	if batch1[0].LeaseToken == "" || batch1[1].LeaseToken == "" || batch1[0].LeaseToken == batch1[1].LeaseToken {
		t.Fatalf("expected unique lease tokens per job in batch")
	}

	batch2, err := s.ClaimJobsBatch(ctx, "worker-batch", 5*time.Second, 4)
	if err != nil {
		t.Fatalf("ClaimJobsBatch 2 failed: %v", err)
	}
	if len(batch2) != 1 || batch2[0].ID != low.ID {
		t.Fatalf("expected remaining low priority job %s, got %+v", low.ID, batch2)
	}

	empty, err := s.ClaimJobsBatch(ctx, "worker-batch", 5*time.Second, 4)
	if err != nil || len(empty) != 0 {
		t.Fatalf("expected empty batch, got %d err=%v", len(empty), err)
	}
}

func TestConcurrentClaimJobsBatchNoDuplicates(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, nil)

	const totalJobs = 60
	for i := 0; i < totalJobs; i++ {
		if _, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{Type: "cpu_hash"}); err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}

	var mu sync.Mutex
	claimed := make(map[string]int)
	var wg sync.WaitGroup
	errCh := make(chan error, 8)

	for w := 0; w < 8; w++ {
		workerID := fmt.Sprintf("batch-worker-%d", w)
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			for {
				jobs, err := s.ClaimJobsBatch(ctx, id, 10*time.Second, 4)
				if err != nil {
					errCh <- err
					return
				}
				if len(jobs) == 0 {
					return
				}
				mu.Lock()
				for _, j := range jobs {
					claimed[j.ID]++
				}
				mu.Unlock()
			}
		}(workerID)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent batch claim error: %v", err)
	}
	if len(claimed) != totalJobs {
		t.Fatalf("expected %d unique jobs claimed, got %d", totalJobs, len(claimed))
	}
	for id, count := range claimed {
		if count != 1 {
			t.Fatalf("job %s claimed %d times", id, count)
		}
	}
}
