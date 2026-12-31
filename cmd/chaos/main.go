// Reproducible multi-process load and SIGKILL chaos benchmark binary.
// Saves measured metrics to JSON and exits non-zero if any reliability check fails or duplicate claims occur.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"s6-durable-job-queue/internal/chaos"
)

func parseWorkerCounts(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		n, err := strconv.Atoi(trimmed)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid worker count %q", trimmed)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("at least one worker count is required")
	}
	return out, nil
}

func main() {
	serverBin := flag.String("server-bin", "./bin/server", "path to compiled server binary")
	workerBin := flag.String("worker-bin", "./bin/worker", "path to compiled worker binary")
	pgDSN := flag.String("pg-dsn", "", "PostgreSQL DSN (runs chaos benchmark against PostgreSQL instead of SQLite)")
	workersRaw := flag.String("workers", "1,2,4", "comma-separated worker OS process counts")
	concurrency := flag.Int("concurrency", 4, "goroutines per worker process")
	throughputJobs := flag.Int("throughput-jobs", 240, "number of CPU jobs per throughput run")
	hashIterations := flag.Int("hash-iterations", 15000, "SHA-256 iterations per throughput job")
	burstJobs := flag.Int("burst-jobs", 160, "number of jobs in burst latency test")
	crashTrials := flag.Int("crash-trials", 5, "number of SIGKILL crash recovery trials")
	outPath := flag.String("out", "chaos_report.json", "output JSON report path")
	flag.Parse()

	workerCounts, err := parseWorkerCounts(*workersRaw)
	if err != nil {
		log.Fatalf("invalid -workers flag: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	report, err := chaos.RunAll(ctx, chaos.RunConfig{
		ServerBin:      *serverBin,
		WorkerBin:      *workerBin,
		PostgresDSN:    *pgDSN,
		WorkerCounts:   workerCounts,
		Concurrency:    *concurrency,
		ThroughputJobs: *throughputJobs,
		HashIterations: *hashIterations,
		BurstJobs:      *burstJobs,
		CrashTrials:    *crashTrials,
	})
	if err != nil {
		log.Fatalf("chaos benchmark failed: %v", err)
	}

	rawJSON, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		log.Fatalf("marshal report failed: %v", err)
	}
	if err := os.WriteFile(*outPath, rawJSON, 0o644); err != nil {
		log.Fatalf("write report %s failed: %v", *outPath, err)
	}

	fmt.Printf("Benchmark complete (%s/%s, %s, %d goroutines/worker)\n", report.GOOS, report.GOARCH, report.GoVersion, report.ConcurrencyPerWorker)
	fmt.Println("Throughput scaling:")
	totalDupClaims := report.BurstLatency.DuplicateClaims
	for _, tr := range report.Throughput {
		totalDupClaims += tr.DuplicateClaims
		fmt.Printf("  workers=%d jobs=%d elapsed=%.3fs throughput=%.2f jobs/sec claims=%d dup_claims=%d succeeded=%d\n",
			tr.Workers, tr.Jobs, tr.ElapsedSeconds, tr.JobsPerSec, tr.ClaimsTotal, tr.DuplicateClaims, tr.Succeeded)
	}

	fmt.Printf("Burst enqueue-to-start latency (workers=%d, jobs=%d): P50=%.2fms P95=%.2fms P99=%.2fms Max=%.2fms dup_claims=%d\n",
		report.BurstLatency.Workers, report.BurstLatency.Jobs, report.BurstLatency.P50MS, report.BurstLatency.P95MS, report.BurstLatency.P99MS, report.BurstLatency.MaxMS, report.BurstLatency.DuplicateClaims)

	fmt.Printf("SIGKILL crash recovery (trials=%d, lease=%dms, reaper=%dms): median=%.2fms max=%.2fms jobs_lost=%d passed=%v\n",
		report.CrashRecovery.Trials, report.CrashRecovery.LeaseMS, report.CrashRecovery.ReaperMS, report.CrashRecovery.MedianRecoveryMS, report.CrashRecovery.MaxRecoveryMS, report.CrashRecovery.JobsLost, report.CrashRecovery.Passed)

	fmt.Printf("Retry/DLQ check: passed=%v (%s)\n", report.RetryDLQCheck.Passed, report.RetryDLQCheck.Details)
	fmt.Printf("DAG chaos check: passed=%v (%s)\n", report.DAGChaosCheck.Passed, report.DAGChaosCheck.Details)
	fmt.Printf("Saved JSON report to %s\n", *outPath)

	if totalDupClaims > 0 || !report.CrashRecovery.Passed || !report.RetryDLQCheck.Passed || !report.DAGChaosCheck.Passed {
		os.Exit(1)
	}
}
