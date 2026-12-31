// Race-detector tests for per-job execution timeout enforcement and graceful worker shutdown draining.
package worker

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"s6-durable-job-queue/internal/domain"
)

func TestWorkerJobExecutionTimeout(t *testing.T) {
	s := newWorkerTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	job, _, err := s.EnqueueJob(ctx, domain.SubmitJobRequest{
		Type:           "sleep",
		Payload:        json.RawMessage(`{"ms":3000}`),
		MaxAttempts:    1,
		TimeoutSeconds: 1,
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	runner, err := NewRunner(Config{
		WorkerID:          "w-timeout",
		Concurrency:       1,
		PollInterval:      10 * time.Millisecond,
		LeaseDuration:     3 * time.Second,
		HeartbeatInterval: 200 * time.Millisecond,
		Backend:           s,
	})
	if err != nil {
		t.Fatalf("NewRunner failed: %v", err)
	}

	done := make(chan struct{})
	go func() {
		_ = runner.Run(ctx)
		close(done)
	}()

	start := time.Now()
	waitUntil(t, 2500*time.Millisecond, func() bool {
		j, getErr := s.GetJob(context.Background(), job.ID)
		return getErr == nil && j.Status == domain.StatusDLQ
	})
	elapsed := time.Since(start)

	cancel()
	<-done

	finalJob, err := s.GetJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("GetJob failed: %v", err)
	}
	if !strings.Contains(finalJob.LastError, "timed out after 1s") {
		t.Fatalf("expected timeout error message, got %q", finalJob.LastError)
	}
	if elapsed > 2200*time.Millisecond {
		t.Fatalf("expected timeout around 1s, took %v", elapsed)
	}
}

func TestWorkerGracefulShutdownDrainsInFlightJob(t *testing.T) {
	s := newWorkerTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())

	job, _, err := s.EnqueueJob(context.Background(), domain.SubmitJobRequest{
		Type:        "sleep",
		Payload:     json.RawMessage(`{"ms":250}`),
		MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	runner, err := NewRunner(Config{
		WorkerID:          "w-drain",
		Concurrency:       1,
		PollInterval:      10 * time.Millisecond,
		LeaseDuration:     2 * time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		ShutdownTimeout:   2 * time.Second,
		Backend:           s,
	})
	if err != nil {
		t.Fatalf("NewRunner failed: %v", err)
	}

	done := make(chan struct{})
	go func() {
		_ = runner.Run(ctx)
		close(done)
	}()

	waitUntil(t, 2*time.Second, func() bool {
		j, getErr := s.GetJob(context.Background(), job.ID)
		return getErr == nil && j.Status == domain.StatusRunning
	})

	cancel()
	<-done

	finalJob, err := s.GetJob(context.Background(), job.ID)
	if err != nil || finalJob.Status != domain.StatusSucceeded {
		t.Fatalf("expected in-flight job to succeed during graceful drain, got %+v err=%v", finalJob, err)
	}
}

func TestWorkerGracefulShutdownAbortsAfterDrainTimeout(t *testing.T) {
	s := newWorkerTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())

	job, _, err := s.EnqueueJob(context.Background(), domain.SubmitJobRequest{
		Type:        "sleep",
		Payload:     json.RawMessage(`{"ms":2500}`),
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	runner, err := NewRunner(Config{
		WorkerID:          "w-drain-abort",
		Concurrency:       1,
		PollInterval:      10 * time.Millisecond,
		LeaseDuration:     2 * time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		ShutdownTimeout:   120 * time.Millisecond,
		Backend:           s,
	})
	if err != nil {
		t.Fatalf("NewRunner failed: %v", err)
	}

	done := make(chan struct{})
	go func() {
		_ = runner.Run(ctx)
		close(done)
	}()

	waitUntil(t, 2*time.Second, func() bool {
		j, getErr := s.GetJob(context.Background(), job.ID)
		return getErr == nil && j.Status == domain.StatusRunning
	})

	stopStart := time.Now()
	cancel()
	<-done

	if elapsed := time.Since(stopStart); elapsed > 600*time.Millisecond {
		t.Fatalf("expected worker to abort after 120ms shutdown timeout, took %v", elapsed)
	}
}
