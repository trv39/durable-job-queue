// SQLite workflow storage, atomic fan-out and fan-in unlocking, failure propagation policies, and cancellation.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"s6-durable-job-queue/internal/dag"
	"s6-durable-job-queue/internal/domain"
)

const workflowColumns = `id, name, idempotency_key, failure_policy, status, created_at_ns, updated_at_ns, completed_at_ns`

type sqlQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func (s *SQLiteStore) initDAGSchema(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS workflows (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			idempotency_key TEXT UNIQUE,
			failure_policy TEXT NOT NULL DEFAULT 'cancel_downstream',
			status TEXT NOT NULL,
			created_at_ns INTEGER NOT NULL,
			updated_at_ns INTEGER NOT NULL,
			completed_at_ns INTEGER
		)`,
		`CREATE TABLE IF NOT EXISTS job_dependencies (
			workflow_id TEXT NOT NULL,
			parent_job_id TEXT NOT NULL,
			child_job_id TEXT NOT NULL,
			PRIMARY KEY (parent_job_id, child_job_id),
			FOREIGN KEY (workflow_id) REFERENCES workflows(id),
			FOREIGN KEY (parent_job_id) REFERENCES jobs(id),
			FOREIGN KEY (child_job_id) REFERENCES jobs(id)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_job_deps_child ON job_dependencies(child_job_id)`,
		`CREATE INDEX IF NOT EXISTS idx_job_deps_workflow ON job_dependencies(workflow_id)`,
	}

	for _, stmt := range stmts {
		if _, err := s.writeDB.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init dag schema statement failed: %w", err)
		}
	}
	return nil
}

func (s *SQLiteStore) SubmitWorkflow(ctx context.Context, req domain.SubmitWorkflowRequest) (*domain.WorkflowDetail, bool, error) {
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

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if req.IdempotencyKey != "" {
			var existingID string
			err := conn.QueryRowContext(ctx, `SELECT id FROM workflows WHERE idempotency_key = ?`, req.IdempotencyKey).Scan(&existingID)
			if err == nil {
				d, loadErr := loadWorkflowDetail(ctx, conn, existingID)
				if loadErr != nil {
					return loadErr
				}
				detail = d
				created = false
				return nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}

		nowNS := s.now().UTC().UnixNano()
		wfID, err := randomHex(16)
		if err != nil {
			return err
		}

		var idemKey sql.NullString
		if req.IdempotencyKey != "" {
			idemKey = sql.NullString{String: req.IdempotencyKey, Valid: true}
		}

		_, err = conn.ExecContext(
			ctx,
			`INSERT INTO workflows (id, name, idempotency_key, failure_policy, status, created_at_ns, updated_at_ns)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			wfID,
			name,
			idemKey,
			policy,
			string(domain.WorkflowRunning),
			nowNS,
			nowNS,
		)
		if err != nil {
			return err
		}

		stepJobIDs := make(map[string]string, len(req.Steps))
		for _, step := range req.Steps {
			jobID, idErr := randomHex(16)
			if idErr != nil {
				return idErr
			}
			stepJobIDs[step.Key] = jobID
		}

		for _, step := range req.Steps {
			payload := step.Payload
			if len(payload) == 0 {
				payload = json.RawMessage(`{}`)
			}
			if step.TimeoutSeconds < 0 {
				return fmt.Errorf("%w: step %q has negative timeout_seconds", domain.ErrInvalidDAG, step.Key)
			}
			maxAttempts := step.MaxAttempts
			if maxAttempts <= 0 {
				maxAttempts = 3
			}
			status := domain.StatusQueued
			if len(step.DependsOn) > 0 {
				status = domain.StatusPending
			}

			_, err = conn.ExecContext(
				ctx,
				`INSERT INTO jobs (id, workflow_id, step_key, job_type, payload, priority, status, attempt, max_attempts, run_at_ns, created_at_ns, updated_at_ns, failure_policy, timeout_seconds)
				 VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?)`,
				stepJobIDs[step.Key],
				wfID,
				step.Key,
				step.Type,
				string(payload),
				step.Priority,
				string(status),
				maxAttempts,
				nowNS,
				nowNS,
				nowNS,
				policy,
				step.TimeoutSeconds,
			)
			if err != nil {
				return err
			}
		}

		for _, step := range req.Steps {
			childID := stepJobIDs[step.Key]
			for _, depKey := range step.DependsOn {
				parentID := stepJobIDs[depKey]
				_, err = conn.ExecContext(
					ctx,
					`INSERT INTO job_dependencies (workflow_id, parent_job_id, child_job_id) VALUES (?, ?, ?)`,
					wfID,
					parentID,
					childID,
				)
				if err != nil {
					return err
				}
			}
		}

		d, loadErr := loadWorkflowDetail(ctx, conn, wfID)
		if loadErr != nil {
			return loadErr
		}
		detail = d
		created = true
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return detail, created, nil
}

func (s *SQLiteStore) GetWorkflow(ctx context.Context, id string) (*domain.WorkflowDetail, error) {
	return loadWorkflowDetail(ctx, s.readDB, id)
}

func (s *SQLiteStore) ListWorkflows(ctx context.Context, limit int) ([]*domain.Workflow, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.readDB.QueryContext(
		ctx,
		`SELECT `+workflowColumns+` FROM workflows ORDER BY created_at_ns DESC LIMIT ?`,
		limit,
	)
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
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *SQLiteStore) CancelWorkflow(ctx context.Context, id string) (*domain.WorkflowDetail, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var detail *domain.WorkflowDetail
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var exists string
		err := conn.QueryRowContext(ctx, `SELECT id FROM workflows WHERE id = ?`, id).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrNotFound
		}
		if err != nil {
			return err
		}

		nowNS := s.now().UTC().UnixNano()
		_, err = conn.ExecContext(
			ctx,
			`UPDATE jobs
			 SET status = ?, last_error = 'workflow canceled', completed_at_ns = COALESCE(completed_at_ns, ?), updated_at_ns = ?
			 WHERE workflow_id = ? AND status IN ('pending', 'queued', 'retrying')`,
			string(domain.StatusCanceled),
			nowNS,
			nowNS,
			id,
		)
		if err != nil {
			return err
		}

		_, err = conn.ExecContext(
			ctx,
			`UPDATE workflows
			 SET status = ?, completed_at_ns = COALESCE(completed_at_ns, ?), updated_at_ns = ?
			 WHERE id = ?`,
			string(domain.WorkflowCanceled),
			nowNS,
			nowNS,
			id,
		)
		if err != nil {
			return err
		}

		d, loadErr := loadWorkflowDetail(ctx, conn, id)
		if loadErr != nil {
			return loadErr
		}
		detail = d
		return nil
	})
	if err != nil {
		return nil, err
	}
	return detail, nil
}

func (s *SQLiteStore) IsWorkflowCanceled(ctx context.Context, id string) (bool, error) {
	if strings.TrimSpace(id) == "" {
		return false, nil
	}
	var statusStr string
	err := s.readDB.QueryRowContext(ctx, `SELECT status FROM workflows WHERE id = ?`, id).Scan(&statusStr)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	st := domain.WorkflowStatus(statusStr)
	return st == domain.WorkflowCanceled || st == domain.WorkflowFailed, nil
}

func (s *SQLiteStore) unlockDependentsTx(ctx context.Context, conn *sql.Conn, jobID string, nowNS int64) error {
	var workflowID string
	if err := conn.QueryRowContext(ctx, `SELECT workflow_id FROM jobs WHERE id = ?`, jobID).Scan(&workflowID); err != nil {
		return err
	}
	if workflowID == "" {
		return nil
	}

	rows, err := conn.QueryContext(ctx, `SELECT child_job_id FROM job_dependencies WHERE parent_job_id = ?`, jobID)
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
	if rowsErr := rows.Err(); rowsErr != nil {
		return rowsErr
	}

	for _, childID := range children {
		var unmet int
		err := conn.QueryRowContext(
			ctx,
			`SELECT COUNT(*)
			 FROM job_dependencies d
			 JOIN jobs p ON p.id = d.parent_job_id
			 WHERE d.child_job_id = ? AND p.status != ?`,
			childID,
			string(domain.StatusSucceeded),
		).Scan(&unmet)
		if err != nil {
			return err
		}
		if unmet == 0 {
			_, err = conn.ExecContext(
				ctx,
				`UPDATE jobs
				 SET status = ?, run_at_ns = ?, updated_at_ns = ?
				 WHERE id = ? AND status = ?`,
				string(domain.StatusQueued),
				nowNS,
				nowNS,
				childID,
				string(domain.StatusPending),
			)
			if err != nil {
				return err
			}
		}
	}

	return s.refreshWorkflowStatusTx(ctx, conn, workflowID, nowNS)
}

func (s *SQLiteStore) propagateFailureTx(ctx context.Context, conn *sql.Conn, jobID string, nowNS int64) error {
	var workflowID string
	var stepKey string
	var failurePolicy string
	err := conn.QueryRowContext(
		ctx,
		`SELECT workflow_id, step_key, failure_policy FROM jobs WHERE id = ?`,
		jobID,
	).Scan(&workflowID, &stepKey, &failurePolicy)
	if err != nil {
		return err
	}
	if workflowID == "" {
		return nil
	}

	if failurePolicy == domain.FailurePolicyFailFast {
		msg := fmt.Sprintf("canceled due to fail_fast after step %s failed", stepKey)
		_, err = conn.ExecContext(
			ctx,
			`UPDATE jobs
			 SET status = ?, last_error = ?, completed_at_ns = COALESCE(completed_at_ns, ?), updated_at_ns = ?
			 WHERE workflow_id = ? AND status IN ('pending', 'queued', 'retrying')`,
			string(domain.StatusCanceled),
			msg,
			nowNS,
			nowNS,
			workflowID,
		)
		if err != nil {
			return err
		}
		_, err = conn.ExecContext(
			ctx,
			`UPDATE workflows SET status = ?, completed_at_ns = COALESCE(completed_at_ns, ?), updated_at_ns = ? WHERE id = ?`,
			string(domain.WorkflowFailed),
			nowNS,
			nowNS,
			workflowID,
		)
		return err
	}

	rows, err := conn.QueryContext(ctx, `SELECT parent_job_id, child_job_id FROM job_dependencies WHERE workflow_id = ?`, workflowID)
	if err != nil {
		return err
	}
	adj := make(map[string][]string)
	for rows.Next() {
		var parentID string
		var childID string
		if scanErr := rows.Scan(&parentID, &childID); scanErr != nil {
			_ = rows.Close()
			return scanErr
		}
		adj[parentID] = append(adj[parentID], childID)
	}
	if closeErr := rows.Close(); closeErr != nil {
		return closeErr
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		return rowsErr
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
		_, err = conn.ExecContext(
			ctx,
			`UPDATE jobs
			 SET status = ?, last_error = ?, completed_at_ns = COALESCE(completed_at_ns, ?), updated_at_ns = ?
			 WHERE id = ? AND status IN ('pending', 'queued', 'retrying')`,
			string(domain.StatusCanceled),
			msg,
			nowNS,
			nowNS,
			descID,
		)
		if err != nil {
			return err
		}
	}

	return s.refreshWorkflowStatusTx(ctx, conn, workflowID, nowNS)
}

func (s *SQLiteStore) refreshWorkflowStatusTx(ctx context.Context, conn *sql.Conn, workflowID string, nowNS int64) error {
	var currentStatus string
	if err := conn.QueryRowContext(ctx, `SELECT status FROM workflows WHERE id = ?`, workflowID).Scan(&currentStatus); err != nil {
		return err
	}

	rows, err := conn.QueryContext(ctx, `SELECT status, COUNT(*) FROM jobs WHERE workflow_id = ? GROUP BY status`, workflowID)
	if err != nil {
		return err
	}

	active := 0
	dlq := 0
	canceled := 0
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
	if rowsErr := rows.Err(); rowsErr != nil {
		return rowsErr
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

	_, err = conn.ExecContext(
		ctx,
		`UPDATE workflows SET status = ?, completed_at_ns = COALESCE(completed_at_ns, ?), updated_at_ns = ? WHERE id = ?`,
		string(nextStatus),
		nowNS,
		nowNS,
		workflowID,
	)
	return err
}

func loadWorkflowDetail(ctx context.Context, q sqlQuerier, id string) (*domain.WorkflowDetail, error) {
	row := q.QueryRowContext(ctx, `SELECT `+workflowColumns+` FROM workflows WHERE id = ?`, id)
	wf, err := scanWorkflow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	jobRows, err := q.QueryContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE workflow_id = ? ORDER BY created_at_ns ASC, step_key ASC`, id)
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
	if rowsErr := jobRows.Err(); rowsErr != nil {
		return nil, rowsErr
	}

	edgeRows, err := q.QueryContext(
		ctx,
		`SELECT d.parent_job_id, d.child_job_id, p.step_key, c.step_key
		 FROM job_dependencies d
		 JOIN jobs p ON p.id = d.parent_job_id
		 JOIN jobs c ON c.id = d.child_job_id
		 WHERE d.workflow_id = ?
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
	if rowsErr := edgeRows.Err(); rowsErr != nil {
		return nil, rowsErr
	}

	return &domain.WorkflowDetail{
		Workflow: wf,
		Jobs:     jobs,
		Edges:    edges,
	}, nil
}

func scanWorkflow(row interface{ Scan(dest ...any) error }) (*domain.Workflow, error) {
	var wf domain.Workflow
	var idemKey sql.NullString
	var statusStr string
	var createdNS int64
	var updatedNS int64
	var completedNS sql.NullInt64

	err := row.Scan(
		&wf.ID,
		&wf.Name,
		&idemKey,
		&wf.FailurePolicy,
		&statusStr,
		&createdNS,
		&updatedNS,
		&completedNS,
	)
	if err != nil {
		return nil, err
	}
	if idemKey.Valid {
		wf.IdempotencyKey = idemKey.String
	}
	wf.Status = domain.WorkflowStatus(statusStr)
	wf.CreatedAt = time.Unix(0, createdNS).UTC()
	wf.UpdatedAt = time.Unix(0, updatedNS).UTC()
	if completedNS.Valid {
		t := time.Unix(0, completedNS.Int64).UTC()
		wf.CompletedAt = &t
	}
	return &wf, nil
}
