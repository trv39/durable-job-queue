// Pure-Go SQLite Repository using WAL mode, separate read and single-writer pools, and BEGIN IMMEDIATE transactions.
// Exponential backoff with jitter applies to normal failures; expired leases requeue immediately for fast crash recovery.
// Atomic hooks call into dag_sqlite.go for DAG schema setup, fan-in unlocking, and failure propagation.
package store

import (
	"context"
	crand "crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"s6-durable-job-queue/internal/domain"
)

const jobColumns = `id, workflow_id, step_key, idempotency_key, job_type, payload, priority, status, attempt, max_attempts, lease_owner, lease_token, lease_expires_at_ns, run_at_ns, created_at_ns, updated_at_ns, started_at_ns, completed_at_ns, result, last_error, failure_policy, timeout_seconds`

type SQLiteConfig struct {
	Path        string
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
	ReadConns   int
	Now         func() time.Time
}

type SQLiteStore struct {
	writeDB     *sql.DB
	readDB      *sql.DB
	baseBackoff time.Duration
	maxBackoff  time.Duration
	now         func() time.Time
}

func NewSQLiteStore(cfg SQLiteConfig) (*SQLiteStore, error) {
	if strings.TrimSpace(cfg.Path) == "" {
		return nil, errors.New("sqlite path is required")
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 100 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 30 * time.Second
	}
	if cfg.ReadConns <= 0 {
		cfg.ReadConns = 8
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}

	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)", cfg.Path)

	writeDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open write db: %w", err)
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)

	readDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("open read db: %w", err)
	}
	readDB.SetMaxOpenConns(cfg.ReadConns)
	readDB.SetMaxIdleConns(cfg.ReadConns)

	s := &SQLiteStore{
		writeDB:     writeDB,
		readDB:      readDB,
		baseBackoff: cfg.BaseBackoff,
		maxBackoff:  cfg.MaxBackoff,
		now:         cfg.Now,
	}

	if err := s.initSchema(context.Background()); err != nil {
		_ = s.Close()
		return nil, err
	}

	return s, nil
}

func (s *SQLiteStore) Close() error {
	errR := s.readDB.Close()
	errW := s.writeDB.Close()
	return errors.Join(errR, errW)
}

func (s *SQLiteStore) JournalMode(ctx context.Context) (string, error) {
	var mode string
	err := s.readDB.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode)
	return strings.ToLower(mode), err
}

func (s *SQLiteStore) initSchema(ctx context.Context) error {
	stmts := []string{
		`PRAGMA journal_mode = WAL`,
		`PRAGMA busy_timeout = 5000`,
		`PRAGMA synchronous = NORMAL`,
		`PRAGMA foreign_keys = ON`,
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
			lease_expires_at_ns INTEGER,
			run_at_ns INTEGER NOT NULL,
			created_at_ns INTEGER NOT NULL,
			updated_at_ns INTEGER NOT NULL,
			started_at_ns INTEGER,
			completed_at_ns INTEGER,
			result TEXT NOT NULL DEFAULT '',
			last_error TEXT NOT NULL DEFAULT '',
			failure_policy TEXT NOT NULL DEFAULT 'cancel_downstream',
			timeout_seconds INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs(status, run_at_ns, priority DESC, created_at_ns ASC)`,
		`CREATE INDEX IF NOT EXISTS idx_jobs_lease ON jobs(status, lease_expires_at_ns)`,
		`CREATE INDEX IF NOT EXISTS idx_jobs_workflow ON jobs(workflow_id)`,
	}

	for _, stmt := range stmts {
		if _, err := s.writeDB.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init schema statement failed: %w", err)
		}
	}
	if _, err := s.writeDB.ExecContext(ctx, `ALTER TABLE jobs ADD COLUMN timeout_seconds INTEGER NOT NULL DEFAULT 0`); err != nil && !strings.Contains(strings.ToLower(err.Error()), "duplicate column") {
		return fmt.Errorf("migrate timeout_seconds column failed: %w", err)
	}
	if err := s.initAttemptsSchema(ctx); err != nil {
		return err
	}
	return s.initDAGSchema(ctx)
}

func (s *SQLiteStore) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	conn, err := s.writeDB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}

	if err := fn(conn); err != nil {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		return err
	}

	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		return err
	}
	return nil
}

func (s *SQLiteStore) EnqueueJob(ctx context.Context, req domain.SubmitJobRequest) (*domain.Job, bool, error) {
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

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if req.IdempotencyKey != "" {
			row := conn.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE idempotency_key = ?`, req.IdempotencyKey)
			existing, scanErr := scanJob(row)
			if scanErr == nil {
				resultJob = existing
				created = false
				return nil
			}
			if !errors.Is(scanErr, sql.ErrNoRows) {
				return scanErr
			}
		}

		id, idErr := randomHex(16)
		if idErr != nil {
			return idErr
		}

		var idemKey sql.NullString
		if req.IdempotencyKey != "" {
			idemKey = sql.NullString{String: req.IdempotencyKey, Valid: true}
		}

		_, execErr := conn.ExecContext(
			ctx,
			`INSERT INTO jobs (id, idempotency_key, job_type, payload, priority, status, attempt, max_attempts, run_at_ns, created_at_ns, updated_at_ns, timeout_seconds)
			 VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)`,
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
		if execErr != nil {
			return execErr
		}

		row := conn.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = ?`, id)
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

func (s *SQLiteStore) GetJob(ctx context.Context, id string) (*domain.Job, error) {
	row := s.readDB.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = ?`, id)
	job, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return job, nil
}

func (s *SQLiteStore) ListJobs(ctx context.Context, status domain.JobStatus, limit int) ([]*domain.Job, error) {
	if limit <= 0 {
		limit = 100
	}

	var rows *sql.Rows
	var err error
	if status != "" {
		rows, err = s.readDB.QueryContext(
			ctx,
			`SELECT `+jobColumns+` FROM jobs WHERE status = ? ORDER BY created_at_ns DESC LIMIT ?`,
			string(status),
			limit,
		)
	} else {
		rows, err = s.readDB.QueryContext(
			ctx,
			`SELECT `+jobColumns+` FROM jobs ORDER BY created_at_ns DESC LIMIT ?`,
			limit,
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	jobs := make([]*domain.Job, 0)
	for rows.Next() {
		job, scanErr := scanJob(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return jobs, nil
}

func (s *SQLiteStore) ClaimNextJob(ctx context.Context, workerID string, leaseDuration time.Duration) (*domain.Job, error) {
	if strings.TrimSpace(workerID) == "" {
		return nil, errors.New("workerID is required")
	}
	if leaseDuration <= 0 {
		return nil, errors.New("leaseDuration must be positive")
	}

	var claimed *domain.Job

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		now := s.now().UTC()
		nowNS := now.UnixNano()

		var jobID string
		err := conn.QueryRowContext(
			ctx,
			`SELECT id FROM jobs
			 WHERE status IN ('queued', 'retrying') AND run_at_ns <= ?
			 ORDER BY priority DESC, run_at_ns ASC, created_at_ns ASC
			 LIMIT 1`,
			nowNS,
		).Scan(&jobID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}

		token, tokenErr := randomHex(16)
		if tokenErr != nil {
			return tokenErr
		}

		leaseExpNS := now.Add(leaseDuration).UnixNano()

		res, err := conn.ExecContext(
			ctx,
			`UPDATE jobs
			 SET status = ?, attempt = attempt + 1, lease_owner = ?, lease_token = ?, lease_expires_at_ns = ?, updated_at_ns = ?
			 WHERE id = ? AND status IN ('queued', 'retrying')`,
			string(domain.StatusLeased),
			workerID,
			token,
			leaseExpNS,
			nowNS,
			jobID,
		)
		if err != nil {
			return err
		}

		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected != 1 {
			return nil
		}

		row := conn.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = ?`, jobID)
		job, scanErr := scanJob(row)
		if scanErr != nil {
			return scanErr
		}
		if err := s.recordAttemptClaimedTx(ctx, conn, job.ID, job.Attempt, workerID, token, nowNS); err != nil {
			return err
		}
		claimed = job
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

func (s *SQLiteStore) MarkRunning(ctx context.Context, jobID string, workerID string, leaseToken string) error {
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		nowNS := s.now().UTC().UnixNano()
		res, err := conn.ExecContext(
			ctx,
			`UPDATE jobs
			 SET status = ?, started_at_ns = COALESCE(started_at_ns, ?), updated_at_ns = ?
			 WHERE id = ? AND status = ? AND lease_owner = ? AND lease_token = ?`,
			string(domain.StatusRunning),
			nowNS,
			nowNS,
			jobID,
			string(domain.StatusLeased),
			workerID,
			leaseToken,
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
		return s.recordAttemptRunningTx(ctx, conn, jobID, leaseToken, nowNS)
	})
}

func (s *SQLiteStore) Heartbeat(ctx context.Context, jobID string, workerID string, leaseToken string, leaseDuration time.Duration) error {
	if leaseDuration <= 0 {
		return errors.New("leaseDuration must be positive")
	}

	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		now := s.now().UTC()
		nowNS := now.UnixNano()
		leaseExpNS := now.Add(leaseDuration).UnixNano()

		res, err := conn.ExecContext(
			ctx,
			`UPDATE jobs
			 SET lease_expires_at_ns = ?, updated_at_ns = ?
			 WHERE id = ? AND status IN ('leased', 'running') AND lease_owner = ? AND lease_token = ?`,
			leaseExpNS,
			nowNS,
			jobID,
			workerID,
			leaseToken,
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
	})
}

func (s *SQLiteStore) CompleteJob(ctx context.Context, jobID string, workerID string, leaseToken string, result json.RawMessage) error {
	resultStr := string(result)
	if resultStr == "" {
		resultStr = `{}`
	}

	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		nowNS := s.now().UTC().UnixNano()
		res, err := conn.ExecContext(
			ctx,
			`UPDATE jobs
			 SET status = ?, result = ?, last_error = '', lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, completed_at_ns = ?, updated_at_ns = ?
			 WHERE id = ? AND status IN ('leased', 'running') AND lease_owner = ? AND lease_token = ?`,
			string(domain.StatusSucceeded),
			resultStr,
			nowNS,
			nowNS,
			jobID,
			workerID,
			leaseToken,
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
		if err := s.recordAttemptFinishedTx(ctx, conn, jobID, leaseToken, domain.AttemptSucceeded, resultStr, "", nowNS); err != nil {
			return err
		}
		return s.unlockDependentsTx(ctx, conn, jobID, nowNS)
	})
}

func (s *SQLiteStore) FailJob(ctx context.Context, jobID string, workerID string, leaseToken string, errMsg string) (*domain.Job, error) {
	var updated *domain.Job

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var attempt int
		var maxAttempts int
		err := conn.QueryRowContext(
			ctx,
			`SELECT attempt, max_attempts FROM jobs
			 WHERE id = ? AND status IN ('leased', 'running') AND lease_owner = ? AND lease_token = ?`,
			jobID,
			workerID,
			leaseToken,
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
			_, err = conn.ExecContext(
				ctx,
				`UPDATE jobs
				 SET status = ?, last_error = ?, lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, completed_at_ns = ?, updated_at_ns = ?
				 WHERE id = ?`,
				string(domain.StatusDLQ),
				errMsg,
				nowNS,
				nowNS,
				jobID,
			)
			if err != nil {
				return err
			}
			if err := s.propagateFailureTx(ctx, conn, jobID, nowNS); err != nil {
				return err
			}
		} else {
			backoff := s.computeBackoff(attempt)
			nextRunNS := now.Add(backoff).UnixNano()
			_, err = conn.ExecContext(
				ctx,
				`UPDATE jobs
				 SET status = ?, last_error = ?, lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, run_at_ns = ?, updated_at_ns = ?
				 WHERE id = ?`,
				string(domain.StatusRetrying),
				errMsg,
				nextRunNS,
				nowNS,
				jobID,
			)
			if err != nil {
				return err
			}
		}
		if err := s.recordAttemptFinishedTx(ctx, conn, jobID, leaseToken, domain.AttemptFailed, "", errMsg, nowNS); err != nil {
			return err
		}

		row := conn.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = ?`, jobID)
		job, scanErr := scanJob(row)
		if scanErr != nil {
			return scanErr
		}
		updated = job
		return nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func (s *SQLiteStore) ReclaimExpiredLeases(ctx context.Context) (int, error) {
	type expiredItem struct {
		id          string
		attempt     int
		maxAttempts int
		leaseToken  string
	}

	reclaimed := 0

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		nowNS := s.now().UTC().UnixNano()
		rows, err := conn.QueryContext(
			ctx,
			`SELECT id, attempt, max_attempts, lease_token FROM jobs
			 WHERE status IN ('leased', 'running') AND lease_expires_at_ns IS NOT NULL AND lease_expires_at_ns <= ?`,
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
		if rowsErr := rows.Err(); rowsErr != nil {
			return rowsErr
		}

		for _, it := range items {
			if it.attempt >= it.maxAttempts {
				_, err = conn.ExecContext(
					ctx,
					`UPDATE jobs
					 SET status = ?, last_error = 'lease expired after max attempts', lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, completed_at_ns = ?, updated_at_ns = ?
					 WHERE id = ?`,
					string(domain.StatusDLQ),
					nowNS,
					nowNS,
					it.id,
				)
				if err != nil {
					return err
				}
				if err := s.recordAttemptFinishedTx(ctx, conn, it.id, it.leaseToken, domain.AttemptExpired, "", "lease expired after max attempts", nowNS); err != nil {
					return err
				}
				if err := s.propagateFailureTx(ctx, conn, it.id, nowNS); err != nil {
					return err
				}
			} else {
				_, err = conn.ExecContext(
					ctx,
					`UPDATE jobs
					 SET status = ?, last_error = 'lease expired; requeued', lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, run_at_ns = ?, updated_at_ns = ?
					 WHERE id = ?`,
					string(domain.StatusRetrying),
					nowNS,
					nowNS,
					it.id,
				)
				if err != nil {
					return err
				}
				if err := s.recordAttemptFinishedTx(ctx, conn, it.id, it.leaseToken, domain.AttemptExpired, "", "lease expired; requeued", nowNS); err != nil {
					return err
				}
			}
			reclaimed++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return reclaimed, nil
}

func (s *SQLiteStore) ReplayDLQJob(ctx context.Context, jobID string) (*domain.Job, error) {
	var replayed *domain.Job

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var statusStr string
		err := conn.QueryRowContext(ctx, `SELECT status FROM jobs WHERE id = ?`, jobID).Scan(&statusStr)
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
		_, err = conn.ExecContext(
			ctx,
			`UPDATE jobs
			 SET status = ?, attempt = 0, lease_owner = '', lease_token = '', lease_expires_at_ns = NULL, started_at_ns = NULL, completed_at_ns = NULL, last_error = '', result = '', run_at_ns = ?, updated_at_ns = ?
			 WHERE id = ?`,
			string(domain.StatusQueued),
			nowNS,
			nowNS,
			jobID,
		)
		if err != nil {
			return err
		}

		row := conn.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = ?`, jobID)
		job, scanErr := scanJob(row)
		if scanErr != nil {
			return scanErr
		}
		replayed = job
		return nil
	})
	if err != nil {
		return nil, err
	}
	return replayed, nil
}

func (s *SQLiteStore) GetStats(ctx context.Context) (domain.QueueStats, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT status, COUNT(*) FROM jobs GROUP BY status`)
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
	if err := rows.Err(); err != nil {
		return domain.QueueStats{}, err
	}
	return stats, nil
}

func (s *SQLiteStore) computeBackoff(attempt int) time.Duration {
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
	jitter := time.Duration(mrand.Int64N(half + 1))
	return base + jitter
}

func scanJob(row interface{ Scan(dest ...any) error }) (*domain.Job, error) {
	var j domain.Job
	var idemKey sql.NullString
	var payloadStr string
	var statusStr string
	var leaseExpNS sql.NullInt64
	var runAtNS int64
	var createdAtNS int64
	var updatedAtNS int64
	var startedAtNS sql.NullInt64
	var completedAtNS sql.NullInt64
	var resultStr string

	err := row.Scan(
		&j.ID,
		&j.WorkflowID,
		&j.StepKey,
		&idemKey,
		&j.Type,
		&payloadStr,
		&j.Priority,
		&statusStr,
		&j.Attempt,
		&j.MaxAttempts,
		&j.LeaseOwner,
		&j.LeaseToken,
		&leaseExpNS,
		&runAtNS,
		&createdAtNS,
		&updatedAtNS,
		&startedAtNS,
		&completedAtNS,
		&resultStr,
		&j.LastError,
		&j.FailurePolicy,
		&j.TimeoutSeconds,
	)
	if err != nil {
		return nil, err
	}

	if idemKey.Valid {
		j.IdempotencyKey = idemKey.String
	}
	j.Payload = json.RawMessage(payloadStr)
	j.Status = domain.JobStatus(statusStr)
	j.RunAt = time.Unix(0, runAtNS).UTC()
	j.CreatedAt = time.Unix(0, createdAtNS).UTC()
	j.UpdatedAt = time.Unix(0, updatedAtNS).UTC()
	if leaseExpNS.Valid {
		t := time.Unix(0, leaseExpNS.Int64).UTC()
		j.LeaseExpiresAt = &t
	}
	if startedAtNS.Valid {
		t := time.Unix(0, startedAtNS.Int64).UTC()
		j.StartedAt = &t
	}
	if completedAtNS.Valid {
		t := time.Unix(0, completedAtNS.Int64).UTC()
		j.CompletedAt = &t
	}
	if resultStr != "" {
		j.Result = json.RawMessage(resultStr)
	}
	return &j, nil
}

func randomHex(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := crand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
