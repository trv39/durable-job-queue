// HTTP handlers and client methods for job attempt history, workflow listing, and Prometheus text exposition metrics.
package api

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"s6-durable-job-queue/internal/domain"
)

func (s *Server) handleListJobAttempts(w http.ResponseWriter, r *http.Request) {
	attempts, err := s.repo.ListJobAttempts(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, attempts)
}

func (s *Server) handleListWorkflows(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if rawLimit := r.URL.Query().Get("limit"); rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil || parsed <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid limit"})
			return
		}
		limit = parsed
	}
	wfs, err := s.repo.ListWorkflows(r.Context(), limit)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, wfs)
}

func (s *Server) handlePrometheusMetrics(w http.ResponseWriter, r *http.Request) {
	stats, err := s.repo.GetStats(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "# HELP jobqueue_jobs_by_status Current number of jobs grouped by status.\n")
	fmt.Fprintf(w, "# TYPE jobqueue_jobs_by_status gauge\n")
	fmt.Fprintf(w, "jobqueue_jobs_by_status{status=\"pending\"} %d\n", stats.Pending)
	fmt.Fprintf(w, "jobqueue_jobs_by_status{status=\"queued\"} %d\n", stats.Queued)
	fmt.Fprintf(w, "jobqueue_jobs_by_status{status=\"leased\"} %d\n", stats.Leased)
	fmt.Fprintf(w, "jobqueue_jobs_by_status{status=\"running\"} %d\n", stats.Running)
	fmt.Fprintf(w, "jobqueue_jobs_by_status{status=\"retrying\"} %d\n", stats.Retrying)
	fmt.Fprintf(w, "jobqueue_jobs_by_status{status=\"succeeded\"} %d\n", stats.Succeeded)
	fmt.Fprintf(w, "jobqueue_jobs_by_status{status=\"dlq\"} %d\n", stats.DLQ)
	fmt.Fprintf(w, "jobqueue_jobs_by_status{status=\"canceled\"} %d\n", stats.Canceled)
	fmt.Fprintf(w, "# HELP jobqueue_jobs_total Total number of jobs in storage.\n")
	fmt.Fprintf(w, "# TYPE jobqueue_jobs_total gauge\n")
	fmt.Fprintf(w, "jobqueue_jobs_total %d\n", stats.Total)
	fmt.Fprintf(w, "# HELP jobqueue_claims_total Total job leases claimed by workers since server start.\n")
	fmt.Fprintf(w, "# TYPE jobqueue_claims_total counter\n")
	fmt.Fprintf(w, "jobqueue_claims_total %d\n", s.claimsTotal.Load())
	fmt.Fprintf(w, "# HELP jobqueue_reclaimed_leases_total Total expired leases reclaimed by the reaper.\n")
	fmt.Fprintf(w, "# TYPE jobqueue_reclaimed_leases_total counter\n")
	fmt.Fprintf(w, "jobqueue_reclaimed_leases_total %d\n", s.reclaimedLeases.Load())
	fmt.Fprintf(w, "# HELP jobqueue_uptime_seconds Server uptime in seconds.\n")
	fmt.Fprintf(w, "# TYPE jobqueue_uptime_seconds gauge\n")
	fmt.Fprintf(w, "jobqueue_uptime_seconds %.3f\n", time.Since(s.startedAt).Seconds())
}

func (c *Client) ListJobAttempts(ctx context.Context, jobID string) ([]*domain.JobAttempt, error) {
	var out []*domain.JobAttempt
	status, body, err := c.doJSON(ctx, http.MethodGet, "/jobs/"+url.PathEscape(jobID)+"/attempts", nil, &out)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, parseAPIError(status, body)
	}
	return out, nil
}

func (c *Client) ListWorkflows(ctx context.Context, limit int) ([]*domain.Workflow, error) {
	path := "/workflows"
	if limit > 0 {
		path += "?limit=" + strconv.Itoa(limit)
	}
	var out []*domain.Workflow
	status, body, err := c.doJSON(ctx, http.MethodGet, path, nil, &out)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, parseAPIError(status, body)
	}
	return out, nil
}
