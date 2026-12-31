// PostgreSQL Repository adapter using pgx/v5 stdlib and SELECT ... FOR UPDATE SKIP LOCKED for concurrent claiming.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"s6-durable-job-queue/internal/domain"
)

var _ Repository = (*PostgresStore)(nil)

type PostgresConfig struct {
	DSN         string
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
	MaxConns    int
	Now         func() time.Time
}

type PostgresStore struct {
	db          *sql.DB
	baseBackoff time.Duration
	maxBackoff  time.Duration
	now         func() time.Time
}

func NewPostgresStore(cfg PostgresConfig) (*PostgresStore, error) {
	if strings.TrimSpace(cfg.DSN) == "" {
		return nil, errors.New("postgres DSN is required")
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 100 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 30 * time.Second
	}
	if cfg.MaxConns <= 0 {
		cfg.MaxConns = 32
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}

	db, err := sql.Open("pgx", cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("open postgres db: %w", err)
	}
	db.SetMaxOpenConns(cfg.MaxConns)
	db.SetMaxIdleConns(cfg.MaxConns / 2)
	db.SetConnMaxLifetime(30 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	s := &PostgresStore{
		db:          db,
		baseBackoff: cfg.BaseBackoff,
		maxBackoff:  cfg.MaxBackoff,
		now:         cfg.Now,
	}
	if err := s.initSchema(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func ResetPostgres(ctx context.Context, dsn string) error {
	s, err := NewPostgresStore(PostgresConfig{DSN: dsn, MaxConns: 2})
	if err != nil {
		return err
	}
	defer s.Close()
	_, err = s.db.ExecContext(ctx, `TRUNCATE TABLE job_dependencies, job_attempts, jobs, workflows RESTART IDENTITY CASCADE`)
	return err
}

func (s *PostgresStore) Close() error {
	return s.db.Close()
}

func (s *PostgresStore) initSchema(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS jobs (
			id TEXT PRIMARY KEY,
			workflow_id TEXT NOT NULL DEFAULT '',
			step_key TEXT NOT NULL DEFAULT '',
			idempotency_key TEXT UNIQUE,
			job_type TEXT NOT NULL,
			payload TEXT NOT NULL,
			priority INTEGER NOT NULL DEFAULT 0,
			status TEXT NOT NULL,
			attempt INTEGER NOT NULL DEFAULT 0,
			max_attempts INTEGER NOT NULL DEFAULT 3,
			lease_owner TEXT NOT NULL DEFAULT '',
			lease_token TEXT NOT NULL DEFAULT '',
			lease_expires_at_ns BIGINT,
			run_at_ns BIGINT NOT NULL,
			created_at_ns BIGINT NOT NULL,
			updated_at_ns BIGINT NOT NULL,
			started_at_ns BIGINT,
			completed_at_ns BIGINT,
			result TEXT NOT NULL DEFAULT '',
			last_error TEXT NOT NULL DEFAULT '',
			failure_policy TEXT NOT NULL DEFAULT 'cancel_downstream',
			timeout_seconds INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE INDEX IF NOT EXISTS idx_pg_jobs_claim ON jobs(status, run_at_ns, priority DESC, created_at_ns ASC)`,
		`CREATE INDEX IF NOT EXISTS idx_pg_jobs_lease ON jobs(status, lease_expires_at_ns)`,
		`CREATE INDEX IF NOT EXISTS idx_pg_jobs_workflow ON jobs(workflow_id)`,
		`CREATE TABLE IF NOT EXISTS job_attempts (
			id BIGSERIAL PRIMARY KEY,
			job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
			attempt INTEGER NOT NULL,
			worker_id TEXT NOT NULL,
			lease_token TEXT NOT NULL,
			status TEXT NOT NULL,
			error TEXT NOT NULL DEFAULT '',
			result TEXT NOT NULL DEFAULT '',
			claimed_at_ns BIGINT NOT NULL,
			started_at_ns BIGINT,
			finished_at_ns BIGINT
		)`,
		`CREATE INDEX IF NOT EXISTS idx_pg_job_attempts_job ON job_attempts(job_id, id ASC)`,
		`CREATE INDEX IF NOT EXISTS idx_pg_job_attempts_lease ON job_attempts(job_id, lease_token)`,
		`CREATE TABLE IF NOT EXISTS workflows (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			idempotency_key TEXT UNIQUE,
			failure_policy TEXT NOT NULL DEFAULT 'cancel_downstream',
			status TEXT NOT NULL,
			created_at_ns BIGINT NOT NULL,
			updated_at_ns BIGINT NOT NULL,
			completed_at_ns BIGINT
		)`,
		`CREATE TABLE IF NOT EXISTS job_dependencies (
			workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
			parent_job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
			child_job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
			PRIMARY KEY (parent_job_id, child_job_id)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_pg_job_deps_child ON job_dependencies(child_job_id)`,
		`CREATE INDEX IF NOT EXISTS idx_pg_job_deps_workflow ON job_dependencies(workflow_id)`,
	}

	for _, stmt := range stmts {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init postgres schema failed: %w", err)
		}
	}
	return nil
}

func (s *PostgresStore) withTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (s *PostgresStore) EnqueueJob(ctx context.Context, req domain.SubmitJobRequest) (*domain.Job, bool, error) {
	if strings.TrimSpace(req.Type) == "" {
		return nil, false, errors.New("job type is required")
	}
	if req.TimeoutSeconds < 0 {
		return nil, false, errors.New("timeout_seconds cannot be negative")
	}

	payload := req.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	maxAttempts := req.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}

	now := s.now().UTC()
	runAt := now
	if req.RunAt != nil {
		runAt = req.RunAt.UTC()
	} else if req.DelaySeconds > 0 {
		runAt = now.Add(time.Duration(req.DelaySeconds) * time.Second)
	}

	var resultJob *domain.Job
	var created bool

	err := s.withTx(ctx, func(tx *sql.Tx) error {
		id, err := randomHex(16)
		if err != nil {
			return err
		}
		var idemKey sql.NullString
		if req.IdempotencyKey != "" {
			idemKey = sql.NullString{String: req.IdempotencyKey, Valid: true}
		}

		res, err := tx.ExecContext(
			ctx,
			`INSERT INTO jobs (id, idempotency_key, job_type, payload, priority, status, attempt, max_attempts, run_at_ns, created_at_ns, updated_at_ns, timeout_seconds)
			 VALUES ($1, $2, $3, $4, $5, $6, 0, $7, $8, $9, $10, $11)
			 ON CONFLICT (idempotency_key) DO NOTHING`,
			id,
			idemKey,
			req.Type,
			string(payload),
			req.Priority,
			string(domain.StatusQueued),
			maxAttempts,
			runAt.UnixNano(),
			now.UnixNano(),
			now.UnixNano(),
			req.TimeoutSeconds,
		)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 && req.IdempotencyKey != "" {
			row := tx.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE idempotency_key = $1`, req.IdempotencyKey)
			existing, scanErr := scanJob(row)
			if scanErr != nil {
				return scanErr
			}
			resultJob = existing
			created = false
			return nil
		}

		row := tx.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id)
		job, scanErr := scanJob(row)
		if scanErr != nil {
			return scanErr
		}
		resultJob = job
		created = true
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return resultJob, created, nil
}

func (s *PostgresStore) GetJob(ctx context.Context, id string) (*domain.Job, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id)
	job, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	return job, err
}

func (s *PostgresStore) ListJobs(ctx context.Context, status domain.JobStatus, limit int) ([]*domain.Job, error) {
	if limit <= 0 {
		limit = 100
	}
	var rows *sql.Rows
	var err error
	if status != "" {
		rows, err = s.db.QueryContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE status = $1 ORDER BY created_at_ns DESC LIMIT $2`, string(status), limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `SELECT `+jobColumns+` FROM jobs ORDER BY created_at_ns DESC LIMIT $1`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	jobs := make([]*domain.Job, 0)
	for rows.Next() {
		j, scanErr := scanJob(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func (s *PostgresStore) ListJobAttempts(ctx context.Context, jobID string) ([]*domain.JobAttempt, error) {
	var exists string
	if err := s.db.QueryRowContext(ctx, `SELECT id FROM jobs WHERE id = $1`, jobID).Scan(&exists); errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	} else if err != nil {
		return nil, err
	}

	rows, err := s.db.QueryContext(
		ctx,
		`SELECT id, job_id, attempt, worker_id, lease_token, status, error, result, claimed_at_ns, started_at_ns, finished_at_ns
		 FROM job_attempts WHERE job_id = $1 ORDER BY id ASC`,
		jobID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	attempts := make([]*domain.JobAttempt, 0)
	for rows.Next() {
		var a domain.JobAttempt
		var statusStr, resultStr string
		var claimedNS int64
		var startedNS, finishedNS sql.NullInt64
		if scanErr := rows.Scan(&a.ID, &a.JobID, &a.Attempt, &a.WorkerID, &a.LeaseToken, &statusStr, &a.Error, &resultStr, &claimedNS, &startedNS, &finishedNS); scanErr != nil {
			return nil, scanErr
		}
		a.Status = domain.AttemptStatus(statusStr)
		if resultStr != "" {
			a.Result = json.RawMessage(resultStr)
		}
		a.ClaimedAt = time.Unix(0, claimedNS).UTC()
		if startedNS.Valid {
			t := time.Unix(0, startedNS.Int64).UTC()
			a.StartedAt = &t
		}
		if finishedNS.Valid {
			t := time.Unix(0, finishedNS.Int64).UTC()
			a.FinishedAt = &t
		}
		attempts = append(attempts, &a)
	}
	return attempts, rows.Err()
}

func (s *PostgresStore) ClaimNextJob(ctx context.Context, workerID string, leaseDuration time.Duration) (*domain.Job, error) {
	jobs, err := s.ClaimJobsBatch(ctx, workerID, leaseDuration, 1)
	if err != nil || len(jobs) == 0 {
		return nil, err
	}
	return jobs[0], nil
}

func (s *PostgresStore) ClaimJobsBatch(ctx context.Context, workerID string, leaseDuration time.Duration, limit int) ([]*domain.Job, error) {
	if strings.TrimSpace(workerID) == "" {
		return nil, errors.New("workerID is required")
	}
	if leaseDuration <= 0 {
		return nil, errors.New("leaseDuration must be positive")
	}
	if limit <= 0 {
		limit = 1
	}
	if limit > 100 {
		limit = 100
	}

	claimed := make([]*domain.Job, 0, limit)
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		now := s.now().UTC()
		nowNS := now.UnixNano()
		leaseExpNS := now.Add(leaseDuration).UnixNano()

		rows, err := tx.QueryContext(
			ctx,
			`SELECT id FROM jobs
			 WHERE status IN ('queued', 'retrying') AND run_at_ns <= $1
			 ORDER BY priority DESC, run_at_ns ASC, created_at_ns ASC
			 LIMIT $2
			 FOR UPDATE SKIP LOCKED`,
			nowNS,
			limit,
		)
		if err != nil {
			return err
		}
		ids := make([]string, 0, limit)
		for rows.Next() {
			var id string
			if scanErr := rows.Scan(&id); scanErr != nil {
				_ = rows.Close()
				return scanErr
			}
			ids = append(ids, id)
		}
		if closeErr := rows.Close(); closeErr != nil {
			return closeErr
		}
		if err := rows.Err(); err != nil {
			return err
		}

		for _, jobID := range ids {
			token, err := randomHex(16)
			if err != nil {
				return err
			}
			row := tx.QueryRowContext(
				ctx,
				`UPDATE jobs
				 SET status = $1, attempt = attempt + 1, lease_owner = $2, lease_token = $3, lease_expires_at_ns = $4, updated_at_ns = $5
				 WHERE id = $6 AND status IN ('queued', 'retrying')
				 RETURNING `+jobColumns,
				string(domain.StatusLeased),
				workerID,
				token,
				leaseExpNS,
				nowNS,
				jobID,
			)
			job, scanErr := scanJob(row)
			if errors.Is(scanErr, sql.ErrNoRows) {
				continue
			}
			if scanErr != nil {
				return scanErr
			}
			if _, err := tx.ExecContext(
				ctx,
				`INSERT INTO job_attempts (job_id, attempt, worker_id, lease_token, status, claimed_at_ns) VALUES ($1, $2, $3, $4, $5, $6)`,
				job.ID, job.Attempt, workerID, token, string(domain.AttemptLeased), nowNS,
			); err != nil {
				return err
			}
			claimed = append(claimed, job)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

func (s *PostgresStore) MarkRunning(ctx context.Context, jobID string, workerID string, leaseToken string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		nowNS := s.now().UTC().UnixNano()
		res, err := tx.ExecContext(
			ctx,
			`UPDATE jobs
			 SET status = $1, started_at_ns = COALESCE(started_at_ns, $2), updated_at_ns = $3
			 WHERE id = $4 AND status = $5 AND lease_owner = $6 AND lease_token = $7`,
			string(domain.StatusRunning), nowNS, nowNS, jobID, string(domain.StatusLeased), workerID, leaseToken,
		)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected != 1 {
			return domain.ErrInvalidLease
		}
		_, err = tx.ExecContext(
			ctx,
			`UPDATE job_attempts SET status = $1, started_at_ns = COALESCE(started_at_ns, $2) WHERE job_id = $3 AND lease_token = $4`,
			string(domain.AttemptRunning), nowNS, jobID, leaseToken,
		)
		return err
	})
}

func (s *PostgresStore) Heartbeat(ctx context.Context, jobID string, workerID string, leaseToken string, leaseDuration time.Duration) error {
	if leaseDuration <= 0 {
		return errors.New("leaseDuration must be positive")
	}
	now := s.now().UTC()
	res, err := s.db.ExecContext(
		ctx,
		`UPDATE jobs
		 SET lease_expires_at_ns = $1, updated_at_ns = $2
		 WHERE id = $3 AND status IN ('leased', 'running') AND lease_owner = $4 AND lease_token = $5`,
		now.Add(leaseDuration).UnixNano(), now.UnixNano(), jobID, workerID, leaseToken,
	)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return domain.ErrInvalidLease
	}
	return nil
}

func (s *PostgresStore) CompleteJob(ctx context.Context, jobID string, workerID string, leaseToken string, result json.RawMessage) error {
	resultStr := string(result)
	if resultStr == "" {
		resultStr = `{}`
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		nowNS := s.now().UTC().UnixNano()
		res, err := tx.ExecContext(
			ctx,
			`UPDATE jobs
			 SET status = $1, result = $2, last_error = '', lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, completed_at_ns = $3, updated_at_ns = $4
			 WHERE id = $5 AND status IN ('leased', 'running') AND lease_owner = $6 AND lease_token = $7`,
			string(domain.StatusSucceeded), resultStr, nowNS, nowNS, jobID, workerID, leaseToken,
		)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected != 1 {
			return domain.ErrInvalidLease
		}
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE job_attempts SET status = $1, result = $2, error = '', finished_at_ns = $3 WHERE job_id = $4 AND lease_token = $5`,
			string(domain.AttemptSucceeded), resultStr, nowNS, jobID, leaseToken,
		); err != nil {
			return err
		}
		return s.unlockDependentsTx(ctx, tx, jobID, nowNS)
	})
}

func (s *PostgresStore) FailJob(ctx context.Context, jobID string, workerID string, leaseToken string, errMsg string) (*domain.Job, error) {
	var updated *domain.Job
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var attempt, maxAttempts int
		err := tx.QueryRowContext(
			ctx,
			`SELECT attempt, max_attempts FROM jobs
			 WHERE id = $1 AND status IN ('leased', 'running') AND lease_owner = $2 AND lease_token = $3
			 FOR UPDATE`,
			jobID, workerID, leaseToken,
		).Scan(&attempt, &maxAttempts)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrInvalidLease
		}
		if err != nil {
			return err
		}

		now := s.now().UTC()
		nowNS := now.UnixNano()

		if attempt >= maxAttempts {
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE jobs SET status = $1, last_error = $2, lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, completed_at_ns = $3, updated_at_ns = $4 WHERE id = $5`,
				string(domain.StatusDLQ), errMsg, nowNS, nowNS, jobID,
			); err != nil {
				return err
			}
			if err := s.propagateFailureTx(ctx, tx, jobID, nowNS); err != nil {
				return err
			}
		} else {
			nextRunNS := now.Add(s.computeBackoff(attempt)).UnixNano()
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE jobs SET status = $1, last_error = $2, lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, run_at_ns = $3, updated_at_ns = $4 WHERE id = $5`,
				string(domain.StatusRetrying), errMsg, nextRunNS, nowNS, jobID,
			); err != nil {
				return err
			}
		}

		if _, err := tx.ExecContext(
			ctx,
			`UPDATE job_attempts SET status = $1, error = $2, finished_at_ns = $3 WHERE job_id = $4 AND lease_token = $5`,
			string(domain.AttemptFailed), errMsg, nowNS, jobID, leaseToken,
		); err != nil {
			return err
		}

		row := tx.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, jobID)
		job, scanErr := scanJob(row)
		if scanErr != nil {
			return scanErr
		}
		updated = job
		return nil
	})
	return updated, err
}

func (s *PostgresStore) ReclaimExpiredLeases(ctx context.Context) (int, error) {
	type expiredItem struct {
		id          string
		attempt     int
		maxAttempts int
		leaseToken  string
	}
	reclaimed := 0
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		nowNS := s.now().UTC().UnixNano()
		rows, err := tx.QueryContext(
			ctx,
			`SELECT id, attempt, max_attempts, lease_token FROM jobs
			 WHERE status IN ('leased', 'running') AND lease_expires_at_ns IS NOT NULL AND lease_expires_at_ns <= $1
			 FOR UPDATE SKIP LOCKED`,
			nowNS,
		)
		if err != nil {
			return err
		}
		items := make([]expiredItem, 0)
		for rows.Next() {
			var it expiredItem
			if scanErr := rows.Scan(&it.id, &it.attempt, &it.maxAttempts, &it.leaseToken); scanErr != nil {
				_ = rows.Close()
				return scanErr
			}
			items = append(items, it)
		}
		if closeErr := rows.Close(); closeErr != nil {
			return closeErr
		}
		if err := rows.Err(); err != nil {
			return err
		}

		for _, it := range items {
			if it.attempt >= it.maxAttempts {
				if _, err := tx.ExecContext(
					ctx,
					`UPDATE jobs SET status = $1, last_error = 'lease expired after max attempts', lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, completed_at_ns = $2, updated_at_ns = $3 WHERE id = $4`,
					string(domain.StatusDLQ), nowNS, nowNS, it.id,
				); err != nil {
					return err
				}
				if _, err := tx.ExecContext(
					ctx,
					`UPDATE job_attempts SET status = $1, error = 'lease expired after max attempts', finished_at_ns = $2 WHERE job_id = $3 AND lease_token = $4`,
					string(domain.AttemptExpired), nowNS, it.id, it.leaseToken,
				); err != nil {
					return err
				}
				if err := s.propagateFailureTx(ctx, tx, it.id, nowNS); err != nil {
					return err
				}
			} else {
				if _, err := tx.ExecContext(
					ctx,
					`UPDATE jobs SET status = $1, last_error = 'lease expired; requeued', lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, run_at_ns = $2, updated_at_ns = $3 WHERE id = $4`,
					string(domain.StatusRetrying), nowNS, nowNS, it.id,
				); err != nil {
					return err
				}
				if _, err := tx.ExecContext(
					ctx,
					`UPDATE job_attempts SET status = $1, error = 'lease expired; requeued', finished_at_ns = $2 WHERE job_id = $3 AND lease_token = $4`,
					string(domain.AttemptExpired), nowNS, it.id, it.leaseToken,
				); err != nil {
					return err
				}
			}
			reclaimed++
		}
		return nil
	})
	return reclaimed, err
}

func (s *PostgresStore) ReplayDLQJob(ctx context.Context, jobID string) (*domain.Job, error) {
	var replayed *domain.Job
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var statusStr string
		err := tx.QueryRowContext(ctx, `SELECT status FROM jobs WHERE id = $1 FOR UPDATE`, jobID).Scan(&statusStr)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrNotFound
		}
		if err != nil {
			return err
		}
		if domain.JobStatus(statusStr) != domain.StatusDLQ {
			return domain.ErrInvalidState
		}
		nowNS := s.now().UTC().UnixNano()
		row := tx.QueryRowContext(
			ctx,
			`UPDATE jobs
			 SET status = $1, attempt = 0, lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, started_at_ns = NULL, completed_at_ns = NULL, last_error = '', result = '', run_at_ns = $2, updated_at_ns = $3
			 WHERE id = $4
			 RETURNING `+jobColumns,
			string(domain.StatusQueued), nowNS, nowNS, jobID,
		)
		job, scanErr := scanJob(row)
		if scanErr != nil {
			return scanErr
		}
		replayed = job
		return nil
	})
	return replayed, err
}

func (s *PostgresStore) GetStats(ctx context.Context) (domain.QueueStats, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT status, COUNT(*) FROM jobs GROUP BY status`)
	if err != nil {
		return domain.QueueStats{}, err
	}
	defer rows.Close()

	var stats domain.QueueStats
	for rows.Next() {
		var statusStr string
		var count int
		if err := rows.Scan(&statusStr, &count); err != nil {
			return domain.QueueStats{}, err
		}
		switch domain.JobStatus(statusStr) {
		case domain.StatusPending:
			stats.Pending = count
		case domain.StatusQueued:
			stats.Queued = count
		case domain.StatusLeased:
			stats.Leased = count
		case domain.StatusRunning:
			stats.Running = count
		case domain.StatusRetrying:
			stats.Retrying = count
		case domain.StatusSucceeded:
			stats.Succeeded = count
		case domain.StatusDLQ:
			stats.DLQ = count
		case domain.StatusCanceled:
			stats.Canceled = count
		}
		stats.Total += count
	}
	return stats, rows.Err()
}

func (s *PostgresStore) computeBackoff(attempt int) time.Duration {
	shift := attempt - 1
	if shift < 0 {
		shift = 0
	}
	if shift > 10 {
		shift = 10
	}
	base := s.baseBackoff * time.Duration(1<<shift)
	if base > s.maxBackoff {
		base = s.maxBackoff
	}
	half := int64(base / 2)
	if half <= 0 {
		return base
	}
	return base + time.Duration(mrand.Int64N(half+1))
}
