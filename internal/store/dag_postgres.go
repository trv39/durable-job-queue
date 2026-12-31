// PostgreSQL DAG workflow storage with per-workflow row locking for race-free fan-in unlocking and failure propagation.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"s6-durable-job-queue/internal/dag"
	"s6-durable-job-queue/internal/domain"
)

func (s *PostgresStore) SubmitWorkflow(ctx context.Context, req domain.SubmitWorkflowRequest) (*domain.WorkflowDetail, bool, error) {
	if _, err := dag.Validate(req); err != nil {
		return nil, false, err
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = "workflow"
	}
	policy := req.FailurePolicy
	if policy == "" {
		policy = domain.FailurePolicyCancelDownstream
	}

	var detail *domain.WorkflowDetail
	var created bool

	err := s.withTx(ctx, func(tx *sql.Tx) error {
		nowNS := s.now().UTC().UnixNano()
		wfID, err := randomHex(16)
		if err != nil {
			return err
		}
		var idemKey sql.NullString
		if req.IdempotencyKey != "" {
			idemKey = sql.NullString{String: req.IdempotencyKey, Valid: true}
		}

		res, err := tx.ExecContext(
			ctx,
			`INSERT INTO workflows (id, name, idempotency_key, failure_policy, status, created_at_ns, updated_at_ns)
			 VALUES ($1, $2, $3, $4, $5, $6, $7)
			 ON CONFLICT (idempotency_key) DO NOTHING`,
			wfID, name, idemKey, policy, string(domain.WorkflowRunning), nowNS, nowNS,
		)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 && req.IdempotencyKey != "" {
			var existingID string
			if err := tx.QueryRowContext(ctx, `SELECT id FROM workflows WHERE idempotency_key = $1`, req.IdempotencyKey).Scan(&existingID); err != nil {
				return err
			}
			d, err := loadPGWorkflowDetail(ctx, tx, existingID)
			if err != nil {
				return err
			}
			detail = d
			created = false
			return nil
		}

		stepJobIDs := make(map[string]string, len(req.Steps))
		for _, step := range req.Steps {
			if step.TimeoutSeconds < 0 {
				return fmt.Errorf("%w: step %q has negative timeout_seconds", domain.ErrInvalidDAG, step.Key)
			}
			jobID, err := randomHex(16)
			if err != nil {
				return err
			}
			stepJobIDs[step.Key] = jobID
		}

		for _, step := range req.Steps {
			payload := step.Payload
			if len(payload) == 0 {
				payload = json.RawMessage(`{}`)
			}
			maxAttempts := step.MaxAttempts
			if maxAttempts <= 0 {
				maxAttempts = 3
			}
			status := domain.StatusQueued
			if len(step.DependsOn) > 0 {
				status = domain.StatusPending
			}
			if _, err := tx.ExecContext(
				ctx,
				`INSERT INTO jobs (id, workflow_id, step_key, job_type, payload, priority, status, attempt, max_attempts, run_at_ns, created_at_ns, updated_at_ns, failure_policy, timeout_seconds)
				 VALUES ($1, $2, $3, $4, $5, $6, $7, 0, $8, $9, $10, $11, $12, $13)`,
				stepJobIDs[step.Key], wfID, step.Key, step.Type, string(payload), step.Priority, string(status), maxAttempts, nowNS, nowNS, nowNS, policy, step.TimeoutSeconds,
			); err != nil {
				return err
			}
		}

		for _, step := range req.Steps {
			childID := stepJobIDs[step.Key]
			for _, depKey := range step.DependsOn {
				if _, err := tx.ExecContext(
					ctx,
					`INSERT INTO job_dependencies (workflow_id, parent_job_id, child_job_id) VALUES ($1, $2, $3)`,
					wfID, stepJobIDs[depKey], childID,
				); err != nil {
					return err
				}
			}
		}

		d, err := loadPGWorkflowDetail(ctx, tx, wfID)
		if err != nil {
			return err
		}
		detail = d
		created = true
		return nil
	})
	return detail, created, err
}

func (s *PostgresStore) GetWorkflow(ctx context.Context, id string) (*domain.WorkflowDetail, error) {
	return loadPGWorkflowDetail(ctx, s.db, id)
}

func (s *PostgresStore) ListWorkflows(ctx context.Context, limit int) ([]*domain.Workflow, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+workflowColumns+` FROM workflows ORDER BY created_at_ns DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]*domain.Workflow, 0)
	for rows.Next() {
		wf, scanErr := scanWorkflow(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, wf)
	}
	return out, rows.Err()
}

func (s *PostgresStore) CancelWorkflow(ctx context.Context, id string) (*domain.WorkflowDetail, error) {
	var detail *domain.WorkflowDetail
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var exists string
		if err := tx.QueryRowContext(ctx, `SELECT id FROM workflows WHERE id = $1 FOR UPDATE`, id).Scan(&exists); errors.Is(err, sql.ErrNoRows) {
			return domain.ErrNotFound
		} else if err != nil {
			return err
		}
		nowNS := s.now().UTC().UnixNano()
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE jobs SET status = $1, last_error = 'workflow canceled', completed_at_ns = COALESCE(completed_at_ns, $2), updated_at_ns = $3
			 WHERE workflow_id = $4 AND status IN ('pending', 'queued', 'retrying')`,
			string(domain.StatusCanceled), nowNS, nowNS, id,
		); err != nil {
			return err
		}
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE workflows SET status = $1, completed_at_ns = COALESCE(completed_at_ns, $2), updated_at_ns = $3 WHERE id = $4`,
			string(domain.WorkflowCanceled), nowNS, nowNS, id,
		); err != nil {
			return err
		}
		d, err := loadPGWorkflowDetail(ctx, tx, id)
		if err != nil {
			return err
		}
		detail = d
		return nil
	})
	return detail, err
}

func (s *PostgresStore) IsWorkflowCanceled(ctx context.Context, id string) (bool, error) {
	if strings.TrimSpace(id) == "" {
		return false, nil
	}
	var statusStr string
	err := s.db.QueryRowContext(ctx, `SELECT status FROM workflows WHERE id = $1`, id).Scan(&statusStr)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	st := domain.WorkflowStatus(statusStr)
	return st == domain.WorkflowCanceled || st == domain.WorkflowFailed, nil
}

func (s *PostgresStore) unlockDependentsTx(ctx context.Context, tx *sql.Tx, jobID string, nowNS int64) error {
	var workflowID string
	if err := tx.QueryRowContext(ctx, `SELECT workflow_id FROM jobs WHERE id = $1`, jobID).Scan(&workflowID); err != nil {
		return err
	}
	if workflowID == "" {
		return nil
	}

	// Lock the parent workflow row so concurrent diamond branches serialize fan-in checks cleanly.
	var lockID string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM workflows WHERE id = $1 FOR UPDATE`, workflowID).Scan(&lockID); err != nil {
		return err
	}

	rows, err := tx.QueryContext(ctx, `SELECT child_job_id FROM job_dependencies WHERE parent_job_id = $1`, jobID)
	if err != nil {
		return err
	}
	children := make([]string, 0)
	for rows.Next() {
		var childID string
		if scanErr := rows.Scan(&childID); scanErr != nil {
			_ = rows.Close()
			return scanErr
		}
		children = append(children, childID)
	}
	if closeErr := rows.Close(); closeErr != nil {
		return closeErr
	}
	if err := rows.Err(); err != nil {
		return err
	}

	for _, childID := range children {
		var unmet int
		if err := tx.QueryRowContext(
			ctx,
			`SELECT COUNT(*) FROM job_dependencies d JOIN jobs p ON p.id = d.parent_job_id WHERE d.child_job_id = $1 AND p.status != $2`,
			childID, string(domain.StatusSucceeded),
		).Scan(&unmet); err != nil {
			return err
		}
		if unmet == 0 {
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE jobs SET status = $1, run_at_ns = $2, updated_at_ns = $3 WHERE id = $4 AND status = $5`,
				string(domain.StatusQueued), nowNS, nowNS, childID, string(domain.StatusPending),
			); err != nil {
				return err
			}
		}
	}

	return s.refreshWorkflowStatusTx(ctx, tx, workflowID, nowNS)
}

func (s *PostgresStore) propagateFailureTx(ctx context.Context, tx *sql.Tx, jobID string, nowNS int64) error {
	var workflowID, stepKey, failurePolicy string
	if err := tx.QueryRowContext(ctx, `SELECT workflow_id, step_key, failure_policy FROM jobs WHERE id = $1`, jobID).Scan(&workflowID, &stepKey, &failurePolicy); err != nil {
		return err
	}
	if workflowID == "" {
		return nil
	}

	var lockID string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM workflows WHERE id = $1 FOR UPDATE`, workflowID).Scan(&lockID); err != nil {
		return err
	}

	if failurePolicy == domain.FailurePolicyFailFast {
		msg := fmt.Sprintf("canceled due to fail_fast after step %s failed", stepKey)
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE jobs SET status = $1, last_error = $2, completed_at_ns = COALESCE(completed_at_ns, $3), updated_at_ns = $4
			 WHERE workflow_id = $5 AND status IN ('pending', 'queued', 'retrying')`,
			string(domain.StatusCanceled), msg, nowNS, nowNS, workflowID,
		); err != nil {
			return err
		}
		_, err := tx.ExecContext(
			ctx,
			`UPDATE workflows SET status = $1, completed_at_ns = COALESCE(completed_at_ns, $2), updated_at_ns = $3 WHERE id = $4`,
			string(domain.WorkflowFailed), nowNS, nowNS, workflowID,
		)
		return err
	}

	rows, err := tx.QueryContext(ctx, `SELECT parent_job_id, child_job_id FROM job_dependencies WHERE workflow_id = $1`, workflowID)
	if err != nil {
		return err
	}
	adj := make(map[string][]string)
	for rows.Next() {
		var pID, cID string
		if scanErr := rows.Scan(&pID, &cID); scanErr != nil {
			_ = rows.Close()
			return scanErr
		}
		adj[pID] = append(adj[pID], cID)
	}
	if closeErr := rows.Close(); closeErr != nil {
		return closeErr
	}
	if err := rows.Err(); err != nil {
		return err
	}

	visited := map[string]bool{jobID: true}
	queue := append([]string{}, adj[jobID]...)
	descendants := make([]string, 0)
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		if visited[curr] {
			continue
		}
		visited[curr] = true
		descendants = append(descendants, curr)
		queue = append(queue, adj[curr]...)
	}

	msg := fmt.Sprintf("canceled because upstream step %s failed", stepKey)
	for _, descID := range descendants {
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE jobs SET status = $1, last_error = $2, completed_at_ns = COALESCE(completed_at_ns, $3), updated_at_ns = $4
			 WHERE id = $5 AND status IN ('pending', 'queued', 'retrying')`,
			string(domain.StatusCanceled), msg, nowNS, nowNS, descID,
		); err != nil {
			return err
		}
	}
	return s.refreshWorkflowStatusTx(ctx, tx, workflowID, nowNS)
}

func (s *PostgresStore) refreshWorkflowStatusTx(ctx context.Context, tx *sql.Tx, workflowID string, nowNS int64) error {
	var currentStatus string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM workflows WHERE id = $1`, workflowID).Scan(&currentStatus); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT status, COUNT(*) FROM jobs WHERE workflow_id = $1 GROUP BY status`, workflowID)
	if err != nil {
		return err
	}
	active, dlq, canceled := 0, 0, 0
	for rows.Next() {
		var statusStr string
		var count int
		if scanErr := rows.Scan(&statusStr, &count); scanErr != nil {
			_ = rows.Close()
			return scanErr
		}
		switch domain.JobStatus(statusStr) {
		case domain.StatusPending, domain.StatusQueued, domain.StatusLeased, domain.StatusRunning, domain.StatusRetrying:
			active += count
		case domain.StatusDLQ:
			dlq += count
		case domain.StatusCanceled:
			canceled += count
		}
	}
	if closeErr := rows.Close(); closeErr != nil {
		return closeErr
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if active > 0 {
		return nil
	}

	nextStatus := domain.WorkflowSucceeded
	if dlq > 0 {
		nextStatus = domain.WorkflowFailed
	} else if canceled > 0 || domain.WorkflowStatus(currentStatus) == domain.WorkflowCanceled {
		nextStatus = domain.WorkflowCanceled
	}
	_, err = tx.ExecContext(
		ctx,
		`UPDATE workflows SET status = $1, completed_at_ns = COALESCE(completed_at_ns, $2), updated_at_ns = $3 WHERE id = $4`,
		string(nextStatus), nowNS, nowNS, workflowID,
	)
	return err
}

func loadPGWorkflowDetail(ctx context.Context, q sqlQuerier, id string) (*domain.WorkflowDetail, error) {
	wf, err := scanWorkflow(q.QueryRowContext(ctx, `SELECT `+workflowColumns+` FROM workflows WHERE id = $1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	jobRows, err := q.QueryContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE workflow_id = $1 ORDER BY created_at_ns ASC, step_key ASC`, id)
	if err != nil {
		return nil, err
	}
	jobs := make([]*domain.Job, 0)
	for jobRows.Next() {
		j, scanErr := scanJob(jobRows)
		if scanErr != nil {
			_ = jobRows.Close()
			return nil, scanErr
		}
		jobs = append(jobs, j)
	}
	if closeErr := jobRows.Close(); closeErr != nil {
		return nil, closeErr
	}
	if err := jobRows.Err(); err != nil {
		return nil, err
	}

	edgeRows, err := q.QueryContext(
		ctx,
		`SELECT d.parent_job_id, d.child_job_id, p.step_key, c.step_key
		 FROM job_dependencies d
		 JOIN jobs p ON p.id = d.parent_job_id
		 JOIN jobs c ON c.id = d.child_job_id
		 WHERE d.workflow_id = $1
		 ORDER BY p.step_key ASC, c.step_key ASC`,
		id,
	)
	if err != nil {
		return nil, err
	}
	edges := make([]domain.JobEdge, 0)
	for edgeRows.Next() {
		var e domain.JobEdge
		if scanErr := edgeRows.Scan(&e.ParentJobID, &e.ChildJobID, &e.ParentKey, &e.ChildKey); scanErr != nil {
			_ = edgeRows.Close()
			return nil, scanErr
		}
		edges = append(edges, e)
	}
	if closeErr := edgeRows.Close(); closeErr != nil {
		return nil, closeErr
	}
	if err := edgeRows.Err(); err != nil {
		return nil, err
	}

	return &domain.WorkflowDetail{Workflow: wf, Jobs: jobs, Edges: edges}, nil
}
