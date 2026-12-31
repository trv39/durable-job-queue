// Multi-process load and fault-injection harness managing real server and worker OS processes with SIGKILL crash testing.
package chaos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"s6-durable-job-queue/internal/api"
	"s6-durable-job-queue/internal/domain"
	"s6-durable-job-queue/internal/store"
)

type RunConfig struct {
	ServerBin      string
	WorkerBin      string
	PostgresDSN    string
	WorkerCounts   []int
	Concurrency    int
	ThroughputJobs int
	HashIterations int
	BurstJobs      int
	CrashTrials    int
}

type managedProc struct {
	id   string
	cmd  *exec.Cmd
	done chan error
}

func startProc(id string, bin string, args ...string) (*managedProc, error) {
	cmd := exec.Command(bin, args...)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s (%s): %w", id, bin, err)
	}
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()
	return &managedProc{
		id:   id,
		cmd:  cmd,
		done: done,
	}, nil
}

func (p *managedProc) kill() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	_ = p.cmd.Process.Kill()
	select {
	case <-p.done:
	case <-time.After(3 * time.Second):
	}
}

type clusterOpts struct {
	serverBin      string
	workerBin      string
	postgresDSN    string
	numWorkers     int
	concurrency    int
	lease          time.Duration
	heartbeat      time.Duration
	reaperInterval time.Duration
	pollInterval   time.Duration
	baseBackoff    time.Duration
}

type procCluster struct {
	opts    clusterOpts
	tmpDir  string
	baseURL string
	client  *api.Client
	server  *managedProc
	mu      sync.Mutex
	workers map[string]*managedProc
}

func startCluster(ctx context.Context, opts clusterOpts) (*procCluster, error) {
	if opts.lease <= 0 {
		opts.lease = 2 * time.Second
	}
	if opts.heartbeat <= 0 {
		opts.heartbeat = opts.lease / 3
	}
	if opts.reaperInterval <= 0 {
		opts.reaperInterval = 100 * time.Millisecond
	}
	if opts.pollInterval <= 0 {
		opts.pollInterval = 10 * time.Millisecond
	}
	if opts.baseBackoff <= 0 {
		opts.baseBackoff = 30 * time.Millisecond
	}

	addr, err := freeLocalAddr()
	if err != nil {
		return nil, err
	}
	tmpDir, err := os.MkdirTemp("", "s6-chaos-*")
	if err != nil {
		return nil, err
	}
	dbPath := filepath.Join(tmpDir, "chaos.db")

	srvArgs := []string{"-addr", addr, "-reaper-interval", opts.reaperInterval.String(), "-base-backoff", opts.baseBackoff.String(), "-max-backoff", "250ms"}
	if opts.postgresDSN != "" {
		if err := store.ResetPostgres(ctx, opts.postgresDSN); err != nil {
			_ = os.RemoveAll(tmpDir)
			return nil, fmt.Errorf("reset postgres: %w", err)
		}
		srvArgs = append(srvArgs, "-pg-dsn", opts.postgresDSN)
	} else {
		srvArgs = append(srvArgs, "-db", dbPath)
	}
	srvProc, err := startProc("server", opts.serverBin, srvArgs...)
	if err != nil {
		_ = os.RemoveAll(tmpDir)
		return nil, err
	}

	baseURL := "http://" + addr
	client := api.NewClient(baseURL)
	c := &procCluster{
		opts:    opts,
		tmpDir:  tmpDir,
		baseURL: baseURL,
		client:  client,
		server:  srvProc,
		workers: make(map[string]*managedProc),
	}

	if err := c.waitForHealth(ctx, 5*time.Second); err != nil {
		c.close()
		return nil, fmt.Errorf("server health check failed: %w", err)
	}

	for i := 0; i < opts.numWorkers; i++ {
		wID := fmt.Sprintf("worker-%d", i)
		if err := c.spawnWorker(wID); err != nil {
			c.close()
			return nil, err
		}
	}

	time.Sleep(150 * time.Millisecond)
	return c, nil
}

func (c *procCluster) spawnWorker(workerID string) error {
	p, err := startProc(
		workerID,
		c.opts.workerBin,
		"-server", c.baseURL,
		"-id", workerID,
		"-concurrency", fmt.Sprintf("%d", c.opts.concurrency),
		"-poll-interval", c.opts.pollInterval.String(),
		"-lease", c.opts.lease.String(),
		"-heartbeat", c.opts.heartbeat.String(),
	)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.workers[workerID] = p
	c.mu.Unlock()
	return nil
}

func (c *procCluster) killWorker(workerID string) bool {
	c.mu.Lock()
	p, ok := c.workers[workerID]
	if ok {
		delete(c.workers, workerID)
	}
	c.mu.Unlock()
	if !ok {
		return false
	}
	p.kill()
	return true
}

func (c *procCluster) stopAllWorkers() {
	c.mu.Lock()
	procs := make([]*managedProc, 0, len(c.workers))
	for k, p := range c.workers {
		procs = append(procs, p)
		delete(c.workers, k)
	}
	c.mu.Unlock()
	for _, p := range procs {
		p.kill()
	}
}

func (c *procCluster) close() {
	c.stopAllWorkers()
	if c.server != nil {
		c.server.kill()
	}
	if c.tmpDir != "" {
		_ = os.RemoveAll(c.tmpDir)
	}
}

func (c *procCluster) waitForHealth(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if err := c.client.Health(ctx); err == nil {
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return errors.New("timed out waiting for server health")
}

func freeLocalAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr, nil
}

func workerProcIDFromOwner(owner string) string {
	idx := strings.LastIndex(owner, "-g")
	if idx <= 0 {
		return owner
	}
	return owner[:idx]
}

func RunAll(ctx context.Context, cfg RunConfig) (*BenchmarkReport, error) {
	if len(cfg.WorkerCounts) == 0 {
		cfg.WorkerCounts = []int{1, 2, 4}
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.ThroughputJobs <= 0 {
		cfg.ThroughputJobs = 240
	}
	if cfg.HashIterations <= 0 {
		cfg.HashIterations = 15000
	}
	if cfg.BurstJobs <= 0 {
		cfg.BurstJobs = 160
	}
	if cfg.CrashTrials <= 0 {
		cfg.CrashTrials = 5
	}

	report := &BenchmarkReport{
		GeneratedAt:          time.Now().UTC().Format(time.RFC3339),
		GOOS:                 runtime.GOOS,
		GOARCH:               runtime.GOARCH,
		GoVersion:            runtime.Version(),
		ConcurrencyPerWorker: cfg.Concurrency,
		Throughput:           make([]ThroughputResult, 0, len(cfg.WorkerCounts)),
	}

	for _, numWorkers := range cfg.WorkerCounts {
		res, err := runThroughputBenchmark(ctx, cfg, numWorkers)
		if err != nil {
			return nil, fmt.Errorf("throughput (%d workers): %w", numWorkers, err)
		}
		report.Throughput = append(report.Throughput, res)
	}

	burstRes, err := runBurstLatencyBenchmark(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("burst latency: %w", err)
	}
	report.BurstLatency = burstRes

	crashRes, err := runCrashRecoveryBenchmark(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("crash recovery: %w", err)
	}
	report.CrashRecovery = crashRes

	retryRes, err := runRetryDLQCheck(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("retry dlq check: %w", err)
	}
	report.RetryDLQCheck = retryRes

	dagRes, err := runDAGChaosCheck(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("dag chaos check: %w", err)
	}
	report.DAGChaosCheck = dagRes

	return report, nil
}

func runThroughputBenchmark(ctx context.Context, cfg RunConfig, numWorkers int) (ThroughputResult, error) {
	c, err := startCluster(ctx, clusterOpts{
		serverBin:      cfg.ServerBin,
		workerBin:      cfg.WorkerBin,
		postgresDSN:    cfg.PostgresDSN,
		numWorkers:     numWorkers,
		concurrency:    cfg.Concurrency,
		lease:          3 * time.Second,
		heartbeat:      750 * time.Millisecond,
		reaperInterval: 200 * time.Millisecond,
		pollInterval:   5 * time.Millisecond,
	})
	if err != nil {
		return ThroughputResult{}, err
	}
	defer c.close()

	payload := json.RawMessage(fmt.Sprintf(`{"iterations":%d}`, cfg.HashIterations))
	start := time.Now()

	if _, err := submitJobsParallel(ctx, c.client, cfg.ThroughputJobs, 8, func(i int) domain.SubmitJobRequest {
		return domain.SubmitJobRequest{
			Type:        "cpu_hash",
			Payload:     payload,
			MaxAttempts: 2,
		}
	}); err != nil {
		return ThroughputResult{}, err
	}

	metrics, err := waitForSucceededCount(ctx, c.client, cfg.ThroughputJobs, 60*time.Second)
	if err != nil {
		return ThroughputResult{}, err
	}
	elapsed := time.Since(start).Seconds()
	dupClaims := metrics.ClaimsTotal - int64(cfg.ThroughputJobs)
	if dupClaims < 0 {
		dupClaims = 0
	}

	return ThroughputResult{
		Workers:         numWorkers,
		Concurrency:     cfg.Concurrency,
		Jobs:            cfg.ThroughputJobs,
		ElapsedSeconds:  elapsed,
		JobsPerSec:      float64(cfg.ThroughputJobs) / elapsed,
		ClaimsTotal:     metrics.ClaimsTotal,
		DuplicateClaims: dupClaims,
		Succeeded:       metrics.Stats.Succeeded,
	}, nil
}

func runBurstLatencyBenchmark(ctx context.Context, cfg RunConfig) (BurstLatencyResult, error) {
	workers := 4
	c, err := startCluster(ctx, clusterOpts{
		serverBin:      cfg.ServerBin,
		workerBin:      cfg.WorkerBin,
		postgresDSN:    cfg.PostgresDSN,
		numWorkers:     workers,
		concurrency:    cfg.Concurrency,
		lease:          3 * time.Second,
		heartbeat:      750 * time.Millisecond,
		reaperInterval: 200 * time.Millisecond,
		pollInterval:   5 * time.Millisecond,
	})
	if err != nil {
		return BurstLatencyResult{}, err
	}
	defer c.close()

	payload := json.RawMessage(`{"iterations":2000}`)
	jobIDs, err := submitJobsParallel(ctx, c.client, cfg.BurstJobs, 16, func(i int) domain.SubmitJobRequest {
		return domain.SubmitJobRequest{
			Type:        "cpu_hash",
			Payload:     payload,
			MaxAttempts: 2,
		}
	})
	if err != nil {
		return BurstLatencyResult{}, err
	}

	metrics, err := waitForSucceededCount(ctx, c.client, cfg.BurstJobs, 60*time.Second)
	if err != nil {
		return BurstLatencyResult{}, err
	}

	latencies := make([]float64, 0, len(jobIDs))
	for _, id := range jobIDs {
		j, getErr := c.client.GetJob(ctx, id)
		if getErr != nil {
			return BurstLatencyResult{}, getErr
		}
		if j.StartedAt != nil {
			ms := float64(j.StartedAt.Sub(j.CreatedAt).Microseconds()) / 1000.0
			if ms < 0 {
				ms = 0
			}
			latencies = append(latencies, ms)
		}
	}

	dupClaims := metrics.ClaimsTotal - int64(cfg.BurstJobs)
	if dupClaims < 0 {
		dupClaims = 0
	}

	return BurstLatencyResult{
		Workers:         workers,
		Concurrency:     cfg.Concurrency,
		Jobs:            cfg.BurstJobs,
		P50MS:           Percentile(latencies, 50),
		P95MS:           Percentile(latencies, 95),
		P99MS:           Percentile(latencies, 99),
		MaxMS:           MaxFloat(latencies),
		ClaimsTotal:     metrics.ClaimsTotal,
		DuplicateClaims: dupClaims,
		Succeeded:       metrics.Stats.Succeeded,
	}, nil
}

func runCrashRecoveryBenchmark(ctx context.Context, cfg RunConfig) (CrashRecoveryResult, error) {
	lease := 600 * time.Millisecond
	reaper := 50 * time.Millisecond
	c, err := startCluster(ctx, clusterOpts{
		serverBin:      cfg.ServerBin,
		workerBin:      cfg.WorkerBin,
		postgresDSN:    cfg.PostgresDSN,
		numWorkers:     2,
		concurrency:    cfg.Concurrency,
		lease:          lease,
		heartbeat:      150 * time.Millisecond,
		reaperInterval: reaper,
		pollInterval:   15 * time.Millisecond,
	})
	if err != nil {
		return CrashRecoveryResult{}, err
	}
	defer c.close()

	recoveries := make([]float64, 0, cfg.CrashTrials)
	jobsLost := 0

	for trial := 0; trial < cfg.CrashTrials; trial++ {
		job, _, err := c.client.SubmitJob(ctx, domain.SubmitJobRequest{
			Type:        "sleep",
			Payload:     json.RawMessage(`{"ms":450}`),
			MaxAttempts: 3,
		})
		if err != nil {
			return CrashRecoveryResult{}, err
		}

		var victimProcID string
		waitStart := time.Now().Add(5 * time.Second)
		for time.Now().Before(waitStart) {
			j, getErr := c.client.GetJob(ctx, job.ID)
			if getErr == nil && j.Status == domain.StatusRunning && j.LeaseOwner != "" {
				victimProcID = workerProcIDFromOwner(j.LeaseOwner)
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if victimProcID == "" {
			jobsLost++
			continue
		}

		killTime := time.Now()
		if !c.killWorker(victimProcID) {
			return CrashRecoveryResult{}, fmt.Errorf("trial %d: failed to kill worker %s", trial, victimProcID)
		}

		reclaimed := false
		succeeded := false
		waitRecover := time.Now().Add(10 * time.Second)
		for time.Now().Before(waitRecover) {
			j, getErr := c.client.GetJob(ctx, job.ID)
			if getErr == nil {
				if !reclaimed && j.Attempt >= 2 {
					reclaimed = true
					recoveries = append(recoveries, float64(time.Since(killTime).Microseconds())/1000.0)
				}
				if j.Status == domain.StatusSucceeded {
					succeeded = true
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !succeeded || !reclaimed {
			jobsLost++
		}

		replID := fmt.Sprintf("worker-repl-%d", trial)
		if err := c.spawnWorker(replID); err != nil {
			return CrashRecoveryResult{}, err
		}
		time.Sleep(100 * time.Millisecond)
	}

	return CrashRecoveryResult{
		Trials:           cfg.CrashTrials,
		Workers:          2,
		Concurrency:      cfg.Concurrency,
		LeaseMS:          lease.Milliseconds(),
		ReaperMS:         reaper.Milliseconds(),
		RecoveryTimesMS:  recoveries,
		MedianRecoveryMS: Percentile(recoveries, 50),
		MaxRecoveryMS:    MaxFloat(recoveries),
		JobsLost:         jobsLost,
		Passed:           jobsLost == 0 && len(recoveries) == cfg.CrashTrials,
	}, nil
}

func runRetryDLQCheck(ctx context.Context, cfg RunConfig) (ScenarioCheckResult, error) {
	c, err := startCluster(ctx, clusterOpts{
		serverBin:      cfg.ServerBin,
		workerBin:      cfg.WorkerBin,
		postgresDSN:    cfg.PostgresDSN,
		numWorkers:     2,
		concurrency:    cfg.Concurrency,
		lease:          1 * time.Second,
		heartbeat:      250 * time.Millisecond,
		reaperInterval: 50 * time.Millisecond,
		pollInterval:   15 * time.Millisecond,
		baseBackoff:    30 * time.Millisecond,
	})
	if err != nil {
		return ScenarioCheckResult{}, err
	}
	defer c.close()

	recoverableIDs := make([]string, 0, 5)
	for i := 0; i < 5; i++ {
		j, _, err := c.client.SubmitJob(ctx, domain.SubmitJobRequest{
			Type:        "flaky",
			Payload:     json.RawMessage(`{"fail_attempts":1}`),
			MaxAttempts: 3,
		})
		if err != nil {
			return ScenarioCheckResult{}, err
		}
		recoverableIDs = append(recoverableIDs, j.ID)
	}

	fatalIDs := make([]string, 0, 3)
	for i := 0; i < 3; i++ {
		j, _, err := c.client.SubmitJob(ctx, domain.SubmitJobRequest{
			Type:        "flaky",
			Payload:     json.RawMessage(`{"always_fail":true}`),
			MaxAttempts: 2,
		})
		if err != nil {
			return ScenarioCheckResult{}, err
		}
		fatalIDs = append(fatalIDs, j.ID)
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		m, getErr := c.client.GetMetrics(ctx)
		if getErr == nil && m.Stats.Succeeded == 5 && m.Stats.DLQ == 3 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	c.stopAllWorkers()

	for _, id := range recoverableIDs {
		j, err := c.client.GetJob(ctx, id)
		if err != nil || j.Status != domain.StatusSucceeded || j.Attempt != 2 {
			return ScenarioCheckResult{
				Name:    "retry_and_dlq_replay",
				Passed:  false,
				Details: fmt.Sprintf("recoverable job %s unexpected state: %+v err=%v", id, j, err),
			}, nil
		}
	}

	replayedCount := 0
	for _, id := range fatalIDs {
		j, err := c.client.GetJob(ctx, id)
		if err != nil || j.Status != domain.StatusDLQ || j.Attempt != 2 {
			return ScenarioCheckResult{
				Name:    "retry_and_dlq_replay",
				Passed:  false,
				Details: fmt.Sprintf("fatal job %s did not reach dlq cleanly: %+v err=%v", id, j, err),
			}, nil
		}
		replayed, err := c.client.ReplayDLQJob(ctx, id)
		if err != nil || replayed.Status != domain.StatusQueued || replayed.Attempt != 0 {
			return ScenarioCheckResult{
				Name:    "retry_and_dlq_replay",
				Passed:  false,
				Details: fmt.Sprintf("replay failed for %s: %+v err=%v", id, replayed, err),
			}, nil
		}
		replayedCount++
	}

	return ScenarioCheckResult{
		Name:    "retry_and_dlq_replay",
		Passed:  true,
		Details: fmt.Sprintf("5/5 flaky retries succeeded on attempt 2; 3/3 fatal jobs entered DLQ and %d/3 replayed to queued", replayedCount),
	}, nil
}

func runDAGChaosCheck(ctx context.Context, cfg RunConfig) (ScenarioCheckResult, error) {
	c, err := startCluster(ctx, clusterOpts{
		serverBin:      cfg.ServerBin,
		workerBin:      cfg.WorkerBin,
		postgresDSN:    cfg.PostgresDSN,
		numWorkers:     2,
		concurrency:    cfg.Concurrency,
		lease:          600 * time.Millisecond,
		heartbeat:      150 * time.Millisecond,
		reaperInterval: 50 * time.Millisecond,
		pollInterval:   15 * time.Millisecond,
	})
	if err != nil {
		return ScenarioCheckResult{}, err
	}
	defer c.close()

	_, _, cycleErr := c.client.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name: "cycle-check",
		Steps: []domain.WorkflowStepSpec{
			{Key: "a", Type: "dag_step", DependsOn: []string{"b"}},
			{Key: "b", Type: "dag_step", DependsOn: []string{"a"}},
		},
	})
	if !errors.Is(cycleErr, domain.ErrCycleDetected) {
		return ScenarioCheckResult{
			Name:    "dag_chaos",
			Passed:  false,
			Details: fmt.Sprintf("expected cycle rejection, got %v", cycleErr),
		}, nil
	}

	wfIDs := make([]string, 0, 4)
	for i := 0; i < 4; i++ {
		wf, _, err := c.client.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
			Name: fmt.Sprintf("chaos-diamond-%d", i),
			Steps: []domain.WorkflowStepSpec{
				{Key: "extract", Type: "dag_step", Payload: json.RawMessage(`{"ms":80}`), MaxAttempts: 3},
				{Key: "transform_a", Type: "dag_step", Payload: json.RawMessage(`{"ms":180}`), MaxAttempts: 3, DependsOn: []string{"extract"}},
				{Key: "transform_b", Type: "dag_step", Payload: json.RawMessage(`{"ms":180}`), MaxAttempts: 3, DependsOn: []string{"extract"}},
				{Key: "aggregate", Type: "dag_step", Payload: json.RawMessage(`{"ms":60}`), MaxAttempts: 3, DependsOn: []string{"transform_a", "transform_b"}},
			},
		})
		if err != nil {
			return ScenarioCheckResult{}, err
		}
		wfIDs = append(wfIDs, wf.Workflow.ID)
	}

	failWF, _, err := c.client.SubmitWorkflow(ctx, domain.SubmitWorkflowRequest{
		Name:          "chaos-failure-policy",
		FailurePolicy: domain.FailurePolicyCancelDownstream,
		Steps: []domain.WorkflowStepSpec{
			{Key: "fail_root", Type: "dag_step", Payload: json.RawMessage(`{"always_fail":true}`), MaxAttempts: 1},
			{Key: "blocked_child", Type: "dag_step", Payload: json.RawMessage(`{"ms":20}`), MaxAttempts: 1, DependsOn: []string{"fail_root"}},
			{Key: "independent_step", Type: "dag_step", Payload: json.RawMessage(`{"ms":20}`), MaxAttempts: 2},
		},
	})
	if err != nil {
		return ScenarioCheckResult{}, err
	}

	killedMidDAG := false
	killDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(killDeadline) && !killedMidDAG {
		runningJobs, listErr := c.client.ListJobs(ctx, domain.StatusRunning, 20)
		if listErr == nil {
			for _, j := range runningJobs {
				if j.WorkflowID != "" && j.LeaseOwner != "" {
					procID := workerProcIDFromOwner(j.LeaseOwner)
					if c.killWorker(procID) {
						killedMidDAG = true
						break
					}
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !killedMidDAG {
		return ScenarioCheckResult{
			Name:    "dag_chaos",
			Passed:  false,
			Details: "failed to kill an active worker mid-DAG",
		}, nil
	}

	doneDeadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(doneDeadline) {
		allDone := true
		for _, id := range wfIDs {
			d, getErr := c.client.GetWorkflow(ctx, id)
			if getErr != nil || d.Workflow.Status != domain.WorkflowSucceeded {
				allDone = false
				break
			}
		}
		fd, fErr := c.client.GetWorkflow(ctx, failWF.Workflow.ID)
		if allDone && fErr == nil && fd.Workflow.Status == domain.WorkflowFailed {
			blockedCanceled := false
			indepSucceeded := false
			for _, j := range fd.Jobs {
				if j.StepKey == "blocked_child" && j.Status == domain.StatusCanceled {
					blockedCanceled = true
				}
				if j.StepKey == "independent_step" && j.Status == domain.StatusSucceeded {
					indepSucceeded = true
				}
			}
			if blockedCanceled && indepSucceeded {
				return ScenarioCheckResult{
					Name:    "dag_chaos",
					Passed:  true,
					Details: "cycle rejected; 4/4 diamond DAGs (16 steps) succeeded across mid-DAG SIGKILL; cancel_downstream canceled dependent child while independent branch succeeded",
				}, nil
			}
		}
		time.Sleep(40 * time.Millisecond)
	}

	return ScenarioCheckResult{
		Name:    "dag_chaos",
		Passed:  false,
		Details: "timed out waiting for DAG chaos workflows to finish",
	}, nil
}

func submitJobsParallel(ctx context.Context, client *api.Client, total int, writers int, makeReq func(i int) domain.SubmitJobRequest) ([]string, error) {
	if writers <= 0 {
		writers = 4
	}
	idxCh := make(chan int, total)
	for i := 0; i < total; i++ {
		idxCh <- i
	}
	close(idxCh)

	ids := make([]string, total)
	var errOnce sync.Once
	var firstErr error
	var wg sync.WaitGroup

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range idxCh {
				j, _, err := client.SubmitJob(ctx, makeReq(idx))
				if err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
				ids[idx] = j.ID
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return ids, nil
}

func waitForSucceededCount(ctx context.Context, client *api.Client, target int, timeout time.Duration) (api.MetricsResponse, error) {
	deadline := time.Now().Add(timeout)
	var last api.MetricsResponse
	for time.Now().Before(deadline) {
		m, err := client.GetMetrics(ctx)
		if err == nil {
			last = m
			if m.Stats.Succeeded >= target {
				return m, nil
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	return last, fmt.Errorf("timed out waiting for %d succeeded jobs (got %+v)", target, last.Stats)
}
