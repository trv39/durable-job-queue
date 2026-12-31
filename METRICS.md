# Verified Benchmark and Reliability Metrics

All numbers below were measured locally on real OS processes compiled from this repository (`chaos_report.json` and `chaos_report_pg.json`) with `go test -race -count=1 ./...` passing 100%.

## Test Environment

* **Machine:** Apple M5, 10 logical CPUs (`darwin/arm64`)
* **Go version:** `go1.27.5`
* **Backends:** Pure-Go `modernc.org/sqlite` (WAL mode) vs. PostgreSQL 17 (`pgx/v5`, `FOR UPDATE SKIP LOCKED`)
* **Worker config:** 4 goroutines/worker, demand-driven batch claiming + server-side long-polling

## Sustained Throughput Scaling (1,500 `cpu_hash` jobs, 25,000 SHA-256 iterations/job)

| Workers (Goroutines) | SQLite WAL (jobs/sec) | PostgreSQL 17 (jobs/sec) | Duplicate Claims |
| --- | --- | --- | --- |
| 1 worker (4g) | 1,138.66 (1.317s) | 1,018.62 (1.473s) | 0 |
| 2 workers (8g) | 2,201.61 (0.681s, 1.93x) | 1,958.67 (0.766s, 1.92x) | 0 |
| 4 workers (16g) | 2,561.04 (0.586s, 2.25x) | 2,460.93 (0.610s, 2.42x) | 0 |

## Burst Enqueue-to-Start Latency (4 workers, 400 parallel jobs)

| Metric | SQLite WAL | PostgreSQL 17 |
| --- | --- | --- |
| P50 | 45.08 ms | 43.97 ms |
| P95 | 50.37 ms | 58.62 ms |
| P99 | 51.29 ms | 59.46 ms |
| Max | 52.78 ms | 59.59 ms |
| Duplicate Claims | 0 (400/400 succeeded) | 0 (400/400 succeeded) |

## Forced Worker Crash Recovery (`SIGKILL`, 5 trials, 600 ms lease, 50 ms reaper)

| Metric | SQLite WAL | PostgreSQL 17 |
| --- | --- | --- |
| Median recovery | 625.15 ms | 626.66 ms |
| Max recovery | 626.40 ms | 628.82 ms |
| Jobs lost | 0 (5/5 passed) | 0 (5/5 passed) |

## Reliability & Race-Detector Checks

* **Duplicate claims:** 0 across 9,800 total executed jobs (4,900 SQLite + 4,900 PostgreSQL).
* **Retry & DLQ replay:** 100% pass on both backends (5/5 flaky jobs succeeded on attempt 2; 3/3 fatal jobs entered DLQ and replayed cleanly to queued).
* **DAG chaos:** 100% pass on both backends (cycle rejected; 4/4 diamond DAGs / 16 steps completed across mid-DAG `SIGKILL`; `cancel_downstream` canceled dependent child while independent branch succeeded).
* **Go race detector (`go test -race -count=1 ./...`):** 100% pass across all 5 internal packages plus live PostgreSQL 17 integration tests.
