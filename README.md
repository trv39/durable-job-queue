# Durable Job Queue and DAG Workflow Engine (Go)

A durable job queue and directed acyclic graph (DAG) workflow engine written in Go using the standard `net/http` server, supporting both **pure-Go SQLite (WAL mode)** for zero-dependency single-host deployments and **PostgreSQL (`SELECT ... FOR UPDATE SKIP LOCKED`)** for concurrent multi-node scaling behind a unified `store.Repository` interface.

## Key Capabilities

* **Durable Atomic Leasing & Fencing:** `BEGIN IMMEDIATE` (SQLite) and `SELECT ... FOR UPDATE SKIP LOCKED` (PostgreSQL) with per-claim lease fencing tokens, priority ordering, delayed scheduling, and idempotency keys.
* **DAG Workflow Engine:** Submission-time validation and cycle detection via Kahn's topological sort, atomic fan-out/fan-in child unlocking, failure propagation (`cancel_downstream` and `fail_fast`), and in-flight workflow cancellation.
* **Resilient Multi-Process Workers:** Configurable goroutine pools, demand-driven batch claiming, server-side long-polling wakeups, background lease heartbeats, per-job `timeout_seconds` enforcement, and graceful `SIGTERM` in-flight job draining.
* **Observability & Auditability:** Full `job_attempts` execution history (`GET /jobs/{id}/attempts`), JSON (`/metrics`) and Prometheus (`/metrics/prometheus`) metrics, and a built-in live HTML/JS dashboard at `GET /` with DAG graph inspection, attempt viewer, and one-click DLQ replay.
* **Reproducible Chaos Harness (`cmd/chaos`):** Spawns real server and worker OS processes to benchmark throughput scaling, burst latency, `SIGKILL` crash recovery, retry/DLQ replay, and mid-DAG worker crashes.

## Quick Start

Build all binaries and run the race-detector test suite:

```bash
make build
make test
```

Start the server with SQLite (live dashboard at `[http://127.0.0.1:8080/](http://127.0.0.1:8080/)`):

```bash
./bin/server -addr 127.0.0.1:8080 -db queue.db
```

Or start the server with PostgreSQL:

```bash
./bin/server -addr 127.0.0.1:8080 -pg-dsn "postgres://postgres@127.0.0.1:5432/s6queue?sslmode=disable"
```

Start one or more independent worker processes:

```bash
./bin/worker -server [http://127.0.0.1:8080](http://127.0.0.1:8080) -id worker-1 -concurrency 4 -shutdown-timeout 10s
./bin/worker -server [http://127.0.0.1:8080](http://127.0.0.1:8080) -id worker-2 -concurrency 4 -shutdown-timeout 10s
```

Reproduce the multi-process load and `SIGKILL` chaos benchmark:

```bash
./bin/chaos -throughput-jobs 1500 -hash-iterations 25000 -burst-jobs 400 -crash-trials 5 -out chaos_report.json
```

## HTTP API Overview

* `GET /`: Live HTML/JS dashboard (queue stats, job attempt history, DAG workflow inspector, DLQ replay, workflow cancel).
* `GET /health`, `GET /metrics`, `GET /metrics/prometheus`: Health probe, JSON stats, and Prometheus text exposition.
* `POST /jobs`, `GET /jobs`, `GET /jobs/{id}`, `GET /jobs/{id}/attempts`, `POST /jobs/{id}/replay`: Job submission, inspection, attempt audit trail, and DLQ replay.
* `POST /workflows`, `GET /workflows`, `GET /workflows/{id}`, `POST /workflows/{id}/cancel`: DAG submission, listing, graph inspection, and cancellation.
* `POST /worker/claim`, `POST /worker/claim-batch`: Single and long-polling batch worker leasing endpoints.

## Honest Limitations

* **At-least-once delivery semantics:** Lease fencing tokens prevent stale workers from committing after lease expiration, but if a worker executes an external side effect immediately before a `SIGKILL` crash, a surviving worker will re-execute the job. Handlers must be idempotent.
* **No built-in authentication or TLS:** Intended for local or trusted-network deployments unless fronted by a reverse proxy.
