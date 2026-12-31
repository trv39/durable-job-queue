// Atomic batch job claiming inside a single BEGIN IMMEDIATE SQLite transaction to reduce write lock contention.
package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"s6-durable-job-queue/internal/domain"
)

func (s *SQLiteStore) ClaimJobsBatch(ctx context.Context, workerID string, leaseDuration time.Duration, limit int) ([]*domain.Job, error) {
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

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		now := s.now().UTC()
		nowNS := now.UnixNano()
		leaseExpNS := now.Add(leaseDuration).UnixNano()

		rows, err := conn.QueryContext(
			ctx,
			`SELECT id FROM jobs
			 WHERE status IN ('queued', 'retrying') AND run_at_ns <= ?
			 ORDER BY priority DESC, run_at_ns ASC, created_at_ns ASC
			 LIMIT ?`,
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
		if rowsErr := rows.Err(); rowsErr != nil {
			return rowsErr
		}

		for _, jobID := range ids {
			token, tokenErr := randomHex(16)
			if tokenErr != nil {
				return tokenErr
			}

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
				continue
			}

			row := conn.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = ?`, jobID)
			job, scanErr := scanJob(row)
			if scanErr != nil {
				return scanErr
			}
			if err := s.recordAttemptClaimedTx(ctx, conn, job.ID, job.Attempt, workerID, token, nowNS); err != nil {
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
