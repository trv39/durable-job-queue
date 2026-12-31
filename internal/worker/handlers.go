// Thread-safe handler registry and four deterministic sample job handlers: sleep, cpu_hash, flaky, and dag_step.
package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"s6-durable-job-queue/internal/domain"
)

type HandlerFunc func(ctx context.Context, job *domain.Job) (json.RawMessage, error)

type Registry struct {
	mu       sync.RWMutex
	handlers map[string]HandlerFunc
}

func NewRegistry() *Registry {
	return &Registry{
		handlers: make(map[string]HandlerFunc),
	}
}

func NewDefaultRegistry() *Registry {
	r := NewRegistry()
	r.Register("sleep", handleSleep)
	r.Register("cpu_hash", handleCPUHash)
	r.Register("flaky", handleFlaky)
	r.Register("dag_step", handleDAGStep)
	return r
}

func (r *Registry) Register(jobType string, fn HandlerFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handlers[jobType] = fn
}

func (r *Registry) Get(jobType string) (HandlerFunc, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	fn, ok := r.handlers[jobType]
	return fn, ok
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type sleepPayload struct {
	MS int `json:"ms"`
}

func handleSleep(ctx context.Context, job *domain.Job) (json.RawMessage, error) {
	var p sleepPayload
	if len(job.Payload) > 0 {
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return nil, fmt.Errorf("invalid sleep payload: %w", err)
		}
	}
	if p.MS < 0 {
		return nil, errors.New("sleep ms cannot be negative")
	}
	if err := sleepWithContext(ctx, time.Duration(p.MS)*time.Millisecond); err != nil {
		return nil, err
	}
	out, err := json.Marshal(map[string]any{
		"slept_ms": p.MS,
		"attempt":  job.Attempt,
	})
	return out, err
}

type cpuHashPayload struct {
	Iterations int    `json:"iterations"`
	Seed       string `json:"seed"`
}

func handleCPUHash(ctx context.Context, job *domain.Job) (json.RawMessage, error) {
	var p cpuHashPayload
	if len(job.Payload) > 0 {
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return nil, fmt.Errorf("invalid cpu_hash payload: %w", err)
		}
	}
	if p.Iterations <= 0 {
		p.Iterations = 1000
	}
	seed := p.Seed
	if seed == "" {
		seed = job.ID
	}
	buf := []byte(seed)
	for i := 0; i < p.Iterations; i++ {
		if i%256 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		sum := sha256.Sum256(buf)
		buf = sum[:]
	}
	out, err := json.Marshal(map[string]any{
		"iterations": p.Iterations,
		"digest":     hex.EncodeToString(buf),
	})
	return out, err
}

type flakyPayload struct {
	FailAttempts int    `json:"fail_attempts"`
	AlwaysFail   bool   `json:"always_fail"`
	DelayMS      int    `json:"delay_ms"`
	ErrorMessage string `json:"error_message"`
}

func handleFlaky(ctx context.Context, job *domain.Job) (json.RawMessage, error) {
	var p flakyPayload
	if len(job.Payload) > 0 {
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return nil, fmt.Errorf("invalid flaky payload: %w", err)
		}
	}
	if p.DelayMS > 0 {
		if err := sleepWithContext(ctx, time.Duration(p.DelayMS)*time.Millisecond); err != nil {
			return nil, err
		}
	}
	msg := p.ErrorMessage
	if msg == "" {
		msg = "simulated flaky job failure"
	}
	if p.AlwaysFail || job.Attempt <= p.FailAttempts {
		return nil, errors.New(msg)
	}
	out, err := json.Marshal(map[string]any{
		"recovered_on_attempt": job.Attempt,
	})
	return out, err
}

type dagStepPayload struct {
	Stage        string `json:"stage"`
	MS           int    `json:"ms"`
	FailAttempts int    `json:"fail_attempts"`
	AlwaysFail   bool   `json:"always_fail"`
	ErrorMessage string `json:"error_message"`
}

func handleDAGStep(ctx context.Context, job *domain.Job) (json.RawMessage, error) {
	var p dagStepPayload
	if len(job.Payload) > 0 {
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return nil, fmt.Errorf("invalid dag_step payload: %w", err)
		}
	}
	if p.MS > 0 {
		if err := sleepWithContext(ctx, time.Duration(p.MS)*time.Millisecond); err != nil {
			return nil, err
		}
	}
	msg := p.ErrorMessage
	if msg == "" {
		msg = "simulated dag_step failure"
	}
	if p.AlwaysFail || job.Attempt <= p.FailAttempts {
		return nil, errors.New(msg)
	}
	stage := p.Stage
	if stage == "" {
		stage = job.StepKey
	}
	out, err := json.Marshal(map[string]any{
		"stage":    stage,
		"step_key": job.StepKey,
		"attempt":  job.Attempt,
	})
	return out, err
}
