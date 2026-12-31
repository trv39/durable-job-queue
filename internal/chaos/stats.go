// Benchmark report structures and percentile calculations (P50, P95, P99, median) for the load and chaos harness.
package chaos

import (
	"math"
	"sort"
)

type ThroughputResult struct {
	Workers         int     `json:"workers"`
	Concurrency     int     `json:"concurrency"`
	Jobs            int     `json:"jobs"`
	ElapsedSeconds  float64 `json:"elapsed_seconds"`
	JobsPerSec      float64 `json:"jobs_per_sec"`
	ClaimsTotal     int64   `json:"claims_total"`
	DuplicateClaims int64   `json:"duplicate_claims"`
	Succeeded       int     `json:"succeeded"`
}

type BurstLatencyResult struct {
	Workers         int     `json:"workers"`
	Concurrency     int     `json:"concurrency"`
	Jobs            int     `json:"jobs"`
	P50MS           float64 `json:"p50_ms"`
	P95MS           float64 `json:"p95_ms"`
	P99MS           float64 `json:"p99_ms"`
	MaxMS           float64 `json:"max_ms"`
	ClaimsTotal     int64   `json:"claims_total"`
	DuplicateClaims int64   `json:"duplicate_claims"`
	Succeeded       int     `json:"succeeded"`
}

type CrashRecoveryResult struct {
	Trials           int       `json:"trials"`
	Workers          int       `json:"workers"`
	Concurrency      int       `json:"concurrency"`
	LeaseMS          int64     `json:"lease_ms"`
	ReaperMS         int64     `json:"reaper_ms"`
	RecoveryTimesMS  []float64 `json:"recovery_times_ms"`
	MedianRecoveryMS float64   `json:"median_recovery_ms"`
	MaxRecoveryMS    float64   `json:"max_recovery_ms"`
	JobsLost         int       `json:"jobs_lost"`
	Passed           bool      `json:"passed"`
}

type ScenarioCheckResult struct {
	Name    string `json:"name"`
	Passed  bool   `json:"passed"`
	Details string `json:"details"`
}

type BenchmarkReport struct {
	GeneratedAt          string                `json:"generated_at"`
	GOOS                 string                `json:"goos"`
	GOARCH               string                `json:"goarch"`
	GoVersion            string                `json:"go_version"`
	ConcurrencyPerWorker int                   `json:"concurrency_per_worker"`
	Throughput           []ThroughputResult    `json:"throughput"`
	BurstLatency         BurstLatencyResult    `json:"burst_latency"`
	CrashRecovery        CrashRecoveryResult   `json:"crash_recovery"`
	RetryDLQCheck        ScenarioCheckResult   `json:"retry_dlq_check"`
	DAGChaosCheck        ScenarioCheckResult   `json:"dag_chaos_check"`
}

func Percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	if p <= 0 {
		return sorted[0]
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}
	pos := (p / 100.0) * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	weight := pos - float64(lo)
	return sorted[lo]*(1-weight) + sorted[hi]*weight
}

func MaxFloat(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	m := values[0]
	for _, v := range values[1:] {
		if v > m {
			m = v
		}
	}
	return m
}
