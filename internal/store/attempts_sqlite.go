// SQLite persistence and query helpers for the job_attempts execution history table.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"s6-durable-job-queue/internal/domain"
)

func (s *SQLiteStore) initAttemptsSchema(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS job_attempts (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			job_id TEXT NOT NULL,
			attempt INTEGER NOT NULL,
			worker_id TEXT NOT NULL,
			lease_token TEXT NOT NULL,
			status TEXT NOT NULL,
			error TEXT NOT NULL DEFAULT '',
			result TEXT NOT NULL DEFAULT '',
			claimed_at_ns INTEGER NOT NULL,
			started_at_ns INTEGER,
			finished_at_ns INTEGER,
			FOREIGN KEY (job_id) REFERENCES jobs(id)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_job_attempts_job ON job_attempts(job_id, id ASC)`,
		`CREATE INDEX IF NOT EXISTS idx_job_attempts_lease ON job_attempts(job_id, lease_token)`,
	}
	for _, stmt := range stmts {
		if _, err := s.writeDB.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init job_attempts schema statement failed: %w", err)
		}
	}
	return nil
}

func (s *SQLiteStore) recordAttemptClaimedTx(ctx context.Context, conn *sql.Conn, jobID string, attempt int, workerID string, leaseToken string, claimedAtNS int64) error {
	_, err := conn.ExecContext(
		ctx,
		`INSERT INTO job_attempts (job_id, attempt, worker_id, lease_token, status, claimed_at_ns)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		jobID,
		attempt,
		workerID,
		leaseToken,
		string(domain.AttemptLeased),
		claimedAtNS,
	)
	return err
}

func (s *SQLiteStore) recordAttemptRunningTx(ctx context.Context, conn *sql.Conn, jobID string, leaseToken string, startedAtNS int64) error {
	_, err := conn.ExecContext(
		ctx,
		`UPDATE job_attempts
		 SET status = ?, started_at_ns = COALESCE(started_at_ns, ?)
		 WHERE job_id = ? AND lease_token = ?`,
		string(domain.AttemptRunning),
		startedAtNS,
		jobID,
		leaseToken,
	)
	return err
}

func (s *SQLiteStore) recordAttemptFinishedTx(ctx context.Context, conn *sql.Conn, jobID string, leaseToken string, status domain.AttemptStatus, resultStr string, errMsg string, finishedAtNS int64) error {
	_, err := conn.ExecContext(
		ctx,
		`UPDATE job_attempts
		 SET status = ?, result = ?, error = ?, finished_at_ns = ?
		 WHERE job_id = ? AND lease_token = ?`,
		string(status),
		resultStr,
		errMsg,
		finishedAtNS,
		jobID,
		leaseToken,
	)
	return err
}

func (s *SQLiteStore) ListJobAttempts(ctx context.Context, jobID string) ([]*domain.JobAttempt, error) {
	var exists string
	err := s.readDB.QueryRowContext(ctx, `SELECT id FROM jobs WHERE id = ?`, jobID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	rows, err := s.readDB.QueryContext(
		ctx,
		`SELECT id, job_id, attempt, worker_id, lease_token, status, error, result, claimed_at_ns, started_at_ns, finished_at_ns
		 FROM job_attempts
		 WHERE job_id = ?
		 ORDER BY id ASC`,
		jobID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	attempts := make([]*domain.JobAttempt, 0)
	for rows.Next() {
		var a domain.JobAttempt
		var statusStr string
		var resultStr string
		var claimedNS int64
		var startedNS sql.NullInt64
		var finishedNS sql.NullInt64

		if scanErr := rows.Scan(
			&a.ID,
			&a.JobID,
			&a.Attempt,
			&a.WorkerID,
			&a.LeaseToken,
			&statusStr,
			&a.Error,
			&resultStr,
			&claimedNS,
			&startedNS,
			&finishedNS,
		); scanErr != nil {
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
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return attempts, nil
}
