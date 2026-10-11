package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

var (
	ErrNoTask       = errors.New("no task available")
	ErrLeaseExpired = errors.New("task lease expired")
	ErrNotFound     = errors.New("resource not found")
)

type ServerClient struct {
	baseURL    string
	httpClient *http.Client
	workerID   string
	logger     *slog.Logger
}

func NewServerClient(baseURL string, logger *slog.Logger) *ServerClient {
	return &ServerClient{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
		logger: logger,
	}
}

func (c *ServerClient) SetWorkerID(id string) {
	c.workerID = id
}

// WorkerID returns the registered worker ID.
func (c *ServerClient) WorkerID() string {
	return c.workerID
}

func (c *ServerClient) doRequest(ctx context.Context, method, path string, body any, resp interface{}) error {
	var reqBody io.Reader
	if body != nil {
		jsonBytes, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("failed to marshal request body: %w", err)
		}
		reqBody = bytes.NewReader(jsonBytes)
	}

	url := c.baseURL + path
	req, err := http.NewRequestWithContext(ctx, method, url, reqBody)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.workerID != "" {
		req.Header.Set("X-Worker-ID", c.workerID)
	}

	res, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("request failed: %w", err)
	}
	defer res.Body.Close()

	if res.StatusCode == http.StatusNoContent {
		if path == "/api/v1/tasks/claim" {
			return ErrNoTask
		}
		return nil
	}

	if res.StatusCode >= 400 {
		resBody, _ := io.ReadAll(res.Body)
		switch res.StatusCode {
		case http.StatusNotFound:
			return ErrNotFound
		case http.StatusConflict:
			return ErrLeaseExpired
		default:
			return fmt.Errorf("HTTP %d: %s", res.StatusCode, string(resBody))
		}
	}

	if resp != nil && res.StatusCode != http.StatusNoContent {
		if err := json.NewDecoder(res.Body).Decode(resp); err != nil {
			return fmt.Errorf("failed to decode response: %w", err)
		}
	}

	return nil
}

func (c *ServerClient) Register(ctx context.Context, name string, capabilities []string, maxConcurrency int) (*model.Worker, error) {
	req := RegisterWorkerRequest{
		Name:           name,
		Capabilities:   capabilities,
		MaxConcurrency: maxConcurrency,
	}
	var worker model.Worker
	err := c.doRequest(ctx, http.MethodPost, "/api/v1/workers/register", req, &worker)
	if err == nil {
		c.workerID = worker.ID
	}
	return &worker, err
}

func (c *ServerClient) Deregister(ctx context.Context) error {
	if c.workerID == "" {
		return nil
	}
	path := fmt.Sprintf("/api/v1/workers/%s", c.workerID)
	return c.doRequest(ctx, http.MethodDelete, path, nil, nil)
}

// ListWorkers queries GET /api/v1/workers to retrieve all currently registered workers.
func (c *ServerClient) ListWorkers(ctx context.Context) ([]model.Worker, error) {
	var workers []model.Worker
	err := c.doRequest(ctx, http.MethodGet, "/api/v1/workers", nil, &workers)
	if err != nil {
		return nil, err
	}
	return workers, nil
}

func (c *ServerClient) HeartbeatWorker(ctx context.Context) error {
	if c.workerID == "" {
		return errors.New("worker ID not set")
	}
	path := fmt.Sprintf("/api/v1/workers/%s/heartbeat", c.workerID)
	return c.doRequest(ctx, http.MethodPost, path, nil, nil)
}

func (c *ServerClient) ClaimTask(ctx context.Context, taskTypes []string) (*model.Task, error) {
	req := ClaimTaskRequest{
		WorkerID:  c.workerID,
		TaskTypes: taskTypes,
	}
	var task model.Task
	err := c.doRequest(ctx, http.MethodPost, "/api/v1/tasks/claim", req, &task)
	if err != nil {
		return nil, err
	}
	return &task, nil
}

func (c *ServerClient) StartTask(ctx context.Context, taskID, leaseID string) error {
	req := StartTaskRequest{
		LeaseID: leaseID,
	}
	path := fmt.Sprintf("/api/v1/tasks/%s/start", taskID)
	return c.doRequest(ctx, http.MethodPost, path, req, nil)
}

func (c *ServerClient) CompleteTask(ctx context.Context, taskID, leaseID string, result map[string]any) error {
	req := CompleteTaskRequest{
		LeaseID: leaseID,
		Result:  result,
	}
	path := fmt.Sprintf("/api/v1/tasks/%s/complete", taskID)
	return c.doRequest(ctx, http.MethodPost, path, req, nil)
}

func (c *ServerClient) FailTask(ctx context.Context, taskID, leaseID string, errorMsg string) error {
	req := FailTaskRequest{
		LeaseID:      leaseID,
		ErrorMessage: errorMsg,
	}
	path := fmt.Sprintf("/api/v1/tasks/%s/fail", taskID)
	return c.doRequest(ctx, http.MethodPost, path, req, nil)
}

func (c *ServerClient) HeartbeatTask(ctx context.Context, taskID, leaseID string) (*HeartbeatResponse, error) {
	req := HeartbeatTaskRequest{
		LeaseID: leaseID,
	}
	var hbResp HeartbeatResponse
	path := fmt.Sprintf("/api/v1/tasks/%s/heartbeat", taskID)
	err := c.doRequest(ctx, http.MethodPost, path, req, &hbResp)
	if err != nil {
		return nil, err
	}
	return &hbResp, nil
}

// CreateWorkflow submits a new workflow definition to the server.
func (c *ServerClient) CreateWorkflow(ctx context.Context, req CreateWorkflowRequest) (*WorkflowDetailResponse, error) {
	var resp WorkflowDetailResponse
	err := c.doRequest(ctx, http.MethodPost, "/api/v1/workflows", req, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

// StartWorkflow transitions a workflow to RUNNING and enqueues root tasks.
func (c *ServerClient) StartWorkflow(ctx context.Context, workflowID string) error {
	path := fmt.Sprintf("/api/v1/workflows/%s/start", workflowID)
	return c.doRequest(ctx, http.MethodPost, path, nil, nil)
}

// GetWorkflow fetches detailed status and tasks of a workflow.
func (c *ServerClient) GetWorkflow(ctx context.Context, workflowID string) (*WorkflowDetailResponse, error) {
	var resp WorkflowDetailResponse
	path := fmt.Sprintf("/api/v1/workflows/%s", workflowID)
	err := c.doRequest(ctx, http.MethodGet, path, nil, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

// GetTaskAttempts retrieves all execution attempt records for a given task.
func (c *ServerClient) GetTaskAttempts(ctx context.Context, taskID string) ([]TaskAttemptResponse, error) {
	var attempts []TaskAttemptResponse
	path := fmt.Sprintf("/api/v1/tasks/%s/attempts", taskID)
	err := c.doRequest(ctx, http.MethodGet, path, nil, &attempts)
	if err != nil {
		return nil, err
	}
	return attempts, nil
}

// GetTask queries GET /api/v1/tasks/{id} to retrieve current task state.
func (c *ServerClient) GetTask(ctx context.Context, taskID string) (*model.Task, error) {
	path := fmt.Sprintf("/api/v1/tasks/%s", taskID)
	var task model.Task
	err := c.doRequest(ctx, http.MethodGet, path, nil, &task)
	if err != nil {
		return nil, err
	}
	return &task, nil
}

// ApproveTask sends POST /api/v1/tasks/{id}/approve to approve an approval gate task.
func (c *ServerClient) ApproveTask(ctx context.Context, taskID string) (*model.Task, error) {
	path := fmt.Sprintf("/api/v1/tasks/%s/approve", taskID)
	var task model.Task
	err := c.doRequest(ctx, http.MethodPost, path, nil, &task)
	if err != nil {
		return nil, err
	}
	return &task, nil
}

// RejectTask sends POST /api/v1/tasks/{id}/reject to reject an approval gate task.
func (c *ServerClient) RejectTask(ctx context.Context, taskID string) (*model.Task, error) {
	path := fmt.Sprintf("/api/v1/tasks/%s/reject", taskID)
	var task model.Task
	err := c.doRequest(ctx, http.MethodPost, path, nil, &task)
	if err != nil {
		return nil, err
	}
	return &task, nil
}

// ListDLQ queries /api/v1/dlq (with fallback to /api/v1/dead-letter) for dead-lettered tasks.
func (c *ServerClient) ListDLQ(ctx context.Context, workflowID string) ([]DeadLetterResponse, error) {
	path := "/api/v1/dlq"
	if workflowID != "" {
		path += "?workflow_id=" + url.QueryEscape(workflowID)
	}
	var resp []DeadLetterResponse
	err := c.doRequest(ctx, http.MethodGet, path, nil, &resp)
	if err != nil {
		fallbackPath := "/api/v1/dead-letter"
		if workflowID != "" {
			fallbackPath += "?workflow_id=" + url.QueryEscape(workflowID)
		}
		if errFallback := c.doRequest(ctx, http.MethodGet, fallbackPath, nil, &resp); errFallback == nil {
			return resp, nil
		}
		return nil, err
	}
	return resp, nil
}

// RetryDLQ triggers replay of a dead-lettered task via POST /api/v1/dlq/{id}/retry.
func (c *ServerClient) RetryDLQ(ctx context.Context, dlqID string) (*model.Task, error) {
	path := fmt.Sprintf("/api/v1/dlq/%s/retry", dlqID)
	var task model.Task
	err := c.doRequest(ctx, http.MethodPost, path, nil, &task)
	if err != nil {
		fallbackPath := fmt.Sprintf("/api/v1/dead-letter/%s/retry", dlqID)
		if errFallback := c.doRequest(ctx, http.MethodPost, fallbackPath, nil, &task); errFallback == nil {
			return &task, nil
		}
		return nil, err
	}
	return &task, nil
}


