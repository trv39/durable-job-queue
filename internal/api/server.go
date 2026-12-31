// Standard net/http JSON API server for job submission, DAG workflows, worker leasing, metrics, and lease reaping.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"s6-durable-job-queue/internal/domain"
	"s6-durable-job-queue/internal/store"
)

type MetricsResponse struct {
	Stats           domain.QueueStats `json:"stats"`
	ClaimsTotal     int64             `json:"claims_total"`
	ReclaimedLeases int64             `json:"reclaimed_leases"`
	UptimeSeconds   float64           `json:"uptime_seconds"`
}

type Server struct {
	repo            store.Repository
	mux             *http.ServeMux
	startedAt       time.Time
	claimsTotal     atomic.Int64
	reclaimedLeases atomic.Int64
	workNotify      *workBroadcaster
}

func NewServer(repo store.Repository) *Server {
	s := &Server{
		repo:       repo,
		mux:        http.NewServeMux(),
		startedAt:  time.Now().UTC(),
		workNotify: newWorkBroadcaster(),
	}
	s.routes()
	return s
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) StartReaper(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 250 * time.Millisecond
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				n, err := s.repo.ReclaimExpiredLeases(ctx)
				if err == nil && n > 0 {
					s.reclaimedLeases.Add(int64(n))
					s.notifyWork()
				}
			}
		}
	}()
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /{$}", s.handleDashboard)
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("GET /metrics/prometheus", s.handlePrometheusMetrics)
	s.mux.HandleFunc("POST /jobs", s.handleSubmitJob)
	s.mux.HandleFunc("GET /jobs", s.handleListJobs)
	s.mux.HandleFunc("GET /jobs/{id}", s.handleGetJob)
	s.mux.HandleFunc("GET /jobs/{id}/attempts", s.handleListJobAttempts)
	s.mux.HandleFunc("POST /jobs/{id}/replay", s.handleReplayDLQJob)
	s.mux.HandleFunc("POST /workflows", s.handleSubmitWorkflow)
	s.mux.HandleFunc("GET /workflows", s.handleListWorkflows)
	s.mux.HandleFunc("GET /workflows/{id}", s.handleGetWorkflow)
	s.mux.HandleFunc("POST /workflows/{id}/cancel", s.handleCancelWorkflow)
	s.mux.HandleFunc("POST /worker/claim", s.handleWorkerClaim)
	s.mux.HandleFunc("POST /worker/claim-batch", s.handleWorkerClaimBatch)
	s.mux.HandleFunc("POST /worker/jobs/{id}/running", s.handleWorkerMarkRunning)
	s.mux.HandleFunc("POST /worker/jobs/{id}/heartbeat", s.handleWorkerHeartbeat)
	s.mux.HandleFunc("POST /worker/jobs/{id}/complete", s.handleWorkerComplete)
	s.mux.HandleFunc("POST /worker/jobs/{id}/fail", s.handleWorkerFail)
	s.mux.HandleFunc("GET /worker/workflows/{id}/canceled", s.handleWorkerWorkflowCanceled)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	stats, err := s.repo.GetStats(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, MetricsResponse{
		Stats:           stats,
		ClaimsTotal:     s.claimsTotal.Load(),
		ReclaimedLeases: s.reclaimedLeases.Load(),
		UptimeSeconds:   time.Since(s.startedAt).Seconds(),
	})
}

func (s *Server) handleSubmitJob(w http.ResponseWriter, r *http.Request) {
	var req domain.SubmitJobRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	job, created, err := s.repo.EnqueueJob(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		s.notifyWork()
	}
	writeJSON(w, status, job)
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	status := domain.JobStatus(r.URL.Query().Get("status"))
	limit := 100
	if rawLimit := r.URL.Query().Get("limit"); rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil || parsed <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid limit"})
			return
		}
		limit = parsed
	}
	jobs, err := s.repo.ListJobs(r.Context(), status, limit)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, jobs)
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.repo.GetJob(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleReplayDLQJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.repo.ReplayDLQJob(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	s.notifyWork()
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleSubmitWorkflow(w http.ResponseWriter, r *http.Request) {
	var req domain.SubmitWorkflowRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	detail, created, err := s.repo.SubmitWorkflow(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		s.notifyWork()
	}
	writeJSON(w, status, detail)
}

func (s *Server) handleGetWorkflow(w http.ResponseWriter, r *http.Request) {
	detail, err := s.repo.GetWorkflow(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleCancelWorkflow(w http.ResponseWriter, r *http.Request) {
	detail, err := s.repo.CancelWorkflow(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

type claimRequest struct {
	WorkerID string `json:"worker_id"`
	LeaseMS  int64  `json:"lease_ms"`
}

func (s *Server) handleWorkerClaim(w http.ResponseWriter, r *http.Request) {
	var req claimRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	leaseDur := time.Duration(req.LeaseMS) * time.Millisecond
	job, err := s.repo.ClaimNextJob(r.Context(), req.WorkerID, leaseDur)
	if err != nil {
		writeError(w, err)
		return
	}
	if job == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.claimsTotal.Add(1)
	writeJSON(w, http.StatusOK, job)
}

type leaseActionRequest struct {
	WorkerID   string          `json:"worker_id"`
	LeaseToken string          `json:"lease_token"`
	LeaseMS    int64           `json:"lease_ms,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
	Error      string          `json:"error,omitempty"`
}

func (s *Server) handleWorkerMarkRunning(w http.ResponseWriter, r *http.Request) {
	var req leaseActionRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.repo.MarkRunning(r.Context(), r.PathValue("id"), req.WorkerID, req.LeaseToken); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleWorkerHeartbeat(w http.ResponseWriter, r *http.Request) {
	var req leaseActionRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	leaseDur := time.Duration(req.LeaseMS) * time.Millisecond
	if err := s.repo.Heartbeat(r.Context(), r.PathValue("id"), req.WorkerID, req.LeaseToken, leaseDur); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleWorkerComplete(w http.ResponseWriter, r *http.Request) {
	var req leaseActionRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.repo.CompleteJob(r.Context(), r.PathValue("id"), req.WorkerID, req.LeaseToken, req.Result); err != nil {
		writeError(w, err)
		return
	}
	s.notifyWork()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleWorkerFail(w http.ResponseWriter, r *http.Request) {
	var req leaseActionRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	job, err := s.repo.FailJob(r.Context(), r.PathValue("id"), req.WorkerID, req.LeaseToken, req.Error)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleWorkerWorkflowCanceled(w http.ResponseWriter, r *http.Request) {
	canceled, err := s.repo.IsWorkflowCanceled(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"canceled": canceled})
}

func decodeJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, domain.ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, domain.ErrInvalidLease), errors.Is(err, domain.ErrInvalidState):
		status = http.StatusConflict
	case errors.Is(err, domain.ErrCycleDetected), errors.Is(err, domain.ErrInvalidDAG):
		status = http.StatusBadRequest
	}
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
