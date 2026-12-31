// HTTP client implementing worker.Backend and queue/workflow management calls for worker processes and chaos tests.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"s6-durable-job-queue/internal/domain"
)

type Client struct {
	baseURL    string
	httpClient *http.Client
}

func NewClient(baseURL string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        64,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     30 * time.Second,
			},
		},
	}
}

func (c *Client) Health(ctx context.Context) error {
	status, _, err := c.doJSON(ctx, http.MethodGet, "/health", nil, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("health check status %d", status)
	}
	return nil
}

func (c *Client) GetMetrics(ctx context.Context) (MetricsResponse, error) {
	var out MetricsResponse
	status, body, err := c.doJSON(ctx, http.MethodGet, "/metrics", nil, &out)
	if err != nil {
		return out, err
	}
	if status != http.StatusOK {
		return out, parseAPIError(status, body)
	}
	return out, nil
}

func (c *Client) SubmitJob(ctx context.Context, req domain.SubmitJobRequest) (*domain.Job, bool, error) {
	var out domain.Job
	status, body, err := c.doJSON(ctx, http.MethodPost, "/jobs", req, &out)
	if err != nil {
		return nil, false, err
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return nil, false, parseAPIError(status, body)
	}
	return &out, status == http.StatusCreated, nil
}

func (c *Client) GetJob(ctx context.Context, id string) (*domain.Job, error) {
	var out domain.Job
	status, body, err := c.doJSON(ctx, http.MethodGet, "/jobs/"+url.PathEscape(id), nil, &out)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, parseAPIError(status, body)
	}
	return &out, nil
}

func (c *Client) ListJobs(ctx context.Context, jobStatus domain.JobStatus, limit int) ([]*domain.Job, error) {
	q := url.Values{}
	if jobStatus != "" {
		q.Set("status", string(jobStatus))
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	path := "/jobs"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var out []*domain.Job
	status, body, err := c.doJSON(ctx, http.MethodGet, path, nil, &out)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, parseAPIError(status, body)
	}
	return out, nil
}

func (c *Client) ReplayDLQJob(ctx context.Context, id string) (*domain.Job, error) {
	var out domain.Job
	status, body, err := c.doJSON(ctx, http.MethodPost, "/jobs/"+url.PathEscape(id)+"/replay", nil, &out)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, parseAPIError(status, body)
	}
	return &out, nil
}

func (c *Client) SubmitWorkflow(ctx context.Context, req domain.SubmitWorkflowRequest) (*domain.WorkflowDetail, bool, error) {
	var out domain.WorkflowDetail
	status, body, err := c.doJSON(ctx, http.MethodPost, "/workflows", req, &out)
	if err != nil {
		return nil, false, err
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return nil, false, parseAPIError(status, body)
	}
	return &out, status == http.StatusCreated, nil
}

func (c *Client) GetWorkflow(ctx context.Context, id string) (*domain.WorkflowDetail, error) {
	var out domain.WorkflowDetail
	status, body, err := c.doJSON(ctx, http.MethodGet, "/workflows/"+url.PathEscape(id), nil, &out)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, parseAPIError(status, body)
	}
	return &out, nil
}

func (c *Client) CancelWorkflow(ctx context.Context, id string) (*domain.WorkflowDetail, error) {
	var out domain.WorkflowDetail
	status, body, err := c.doJSON(ctx, http.MethodPost, "/workflows/"+url.PathEscape(id)+"/cancel", nil, &out)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, parseAPIError(status, body)
	}
	return &out, nil
}

func (c *Client) ClaimNextJob(ctx context.Context, workerID string, leaseDuration time.Duration) (*domain.Job, error) {
	var out domain.Job
	req := claimRequest{
		WorkerID: workerID,
		LeaseMS:  leaseDuration.Milliseconds(),
	}
	status, body, err := c.doJSON(ctx, http.MethodPost, "/worker/claim", req, &out)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNoContent {
		return nil, nil
	}
	if status != http.StatusOK {
		return nil, parseAPIError(status, body)
	}
	return &out, nil
}

func (c *Client) MarkRunning(ctx context.Context, jobID string, workerID string, leaseToken string) error {
	req := leaseActionRequest{
		WorkerID:   workerID,
		LeaseToken: leaseToken,
	}
	status, body, err := c.doJSON(ctx, http.MethodPost, "/worker/jobs/"+url.PathEscape(jobID)+"/running", req, nil)
	if err != nil {
		return err
	}
	if status == http.StatusConflict {
		return domain.ErrInvalidLease
	}
	if status != http.StatusNoContent {
		return parseAPIError(status, body)
	}
	return nil
}

func (c *Client) Heartbeat(ctx context.Context, jobID string, workerID string, leaseToken string, leaseDuration time.Duration) error {
	req := leaseActionRequest{
		WorkerID:   workerID,
		LeaseToken: leaseToken,
		LeaseMS:    leaseDuration.Milliseconds(),
	}
	status, body, err := c.doJSON(ctx, http.MethodPost, "/worker/jobs/"+url.PathEscape(jobID)+"/heartbeat", req, nil)
	if err != nil {
		return err
	}
	if status == http.StatusConflict {
		return domain.ErrInvalidLease
	}
	if status != http.StatusNoContent {
		return parseAPIError(status, body)
	}
	return nil
}

func (c *Client) CompleteJob(ctx context.Context, jobID string, workerID string, leaseToken string, result json.RawMessage) error {
	if len(result) == 0 {
		result = json.RawMessage(`{}`)
	}
	req := leaseActionRequest{
		WorkerID:   workerID,
		LeaseToken: leaseToken,
		Result:     result,
	}
	status, body, err := c.doJSON(ctx, http.MethodPost, "/worker/jobs/"+url.PathEscape(jobID)+"/complete", req, nil)
	if err != nil {
		return err
	}
	if status == http.StatusConflict {
		return domain.ErrInvalidLease
	}
	if status != http.StatusNoContent {
		return parseAPIError(status, body)
	}
	return nil
}

func (c *Client) FailJob(ctx context.Context, jobID string, workerID string, leaseToken string, errMsg string) (*domain.Job, error) {
	var out domain.Job
	req := leaseActionRequest{
		WorkerID:   workerID,
		LeaseToken: leaseToken,
		Error:      errMsg,
	}
	status, body, err := c.doJSON(ctx, http.MethodPost, "/worker/jobs/"+url.PathEscape(jobID)+"/fail", req, &out)
	if err != nil {
		return nil, err
	}
	if status == http.StatusConflict {
		return nil, domain.ErrInvalidLease
	}
	if status != http.StatusOK {
		return nil, parseAPIError(status, body)
	}
	return &out, nil
}

func (c *Client) IsWorkflowCanceled(ctx context.Context, id string) (bool, error) {
	var out struct {
		Canceled bool `json:"canceled"`
	}
	status, body, err := c.doJSON(ctx, http.MethodGet, "/worker/workflows/"+url.PathEscape(id)+"/canceled", nil, &out)
	if err != nil {
		return false, err
	}
	if status != http.StatusOK {
		return false, parseAPIError(status, body)
	}
	return out.Canceled, nil
}

func (c *Client) doJSON(ctx context.Context, method string, path string, payload any, out any) (int, []byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, err
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	if out != nil && len(raw) > 0 && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, raw, err
		}
	}
	return resp.StatusCode, raw, nil
}

func parseAPIError(status int, body []byte) error {
	var errResp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &errResp); err == nil && errResp.Error != "" {
		if status == http.StatusNotFound {
			return fmt.Errorf("%w: %s", domain.ErrNotFound, errResp.Error)
		}
		if strings.Contains(errResp.Error, domain.ErrCycleDetected.Error()) {
			return fmt.Errorf("%w: %s", domain.ErrCycleDetected, errResp.Error)
		}
		return fmt.Errorf("api status %d: %s", status, errResp.Error)
	}
	return fmt.Errorf("api status %d", status)
}
