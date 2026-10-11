package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// HTTPClient manages communication with the AEGIS server REST API.
type HTTPClient struct {
	baseURL    string
	httpClient *http.Client
}

func NewHTTPClient(serverURL string) *HTTPClient {
	serverURL = strings.TrimRight(serverURL, "/")
	return &HTTPClient{
		baseURL: serverURL,
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
		},
	}
}

func (c *HTTPClient) doRequest(ctx context.Context, method, path string, body any, target any) error {
	fullURL := c.baseURL + path
	var bodyReader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("failed to encode request body: %w", err)
		}
		bodyReader = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to connect to AEGIS server at %s: %w", c.baseURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBytes, _ := io.ReadAll(resp.Body)
		var errResp struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		if json.Unmarshal(respBytes, &errResp) == nil && errResp.Message != "" {
			return fmt.Errorf("server error (HTTP %d, %s): %s", resp.StatusCode, errResp.Code, errResp.Message)
		}
		return fmt.Errorf("server returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}

	if target != nil && resp.StatusCode != http.StatusNoContent {
		if err := json.NewDecoder(resp.Body).Decode(target); err != nil {
			return fmt.Errorf("failed to decode response: %w", err)
		}
	}
	return nil
}

// CreateWorkflow posts a new workflow definition to /api/v1/workflows.
func (c *HTTPClient) CreateWorkflow(ctx context.Context, reqBody map[string]any) (*WorkflowDetailResponse, error) {
	var resp WorkflowDetailResponse
	err := c.doRequest(ctx, http.MethodPost, "/api/v1/workflows", reqBody, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

// ListWorkflows retrieves all workflows from /api/v1/workflows.
func (c *HTTPClient) ListWorkflows(ctx context.Context, status string, limit, offset int) ([]WorkflowResponse, error) {
	path := "/api/v1/workflows"
	params := url.Values{}
	if status != "" {
		params.Set("status", status)
	}
	if limit > 0 {
		params.Set("limit", fmt.Sprintf("%d", limit))
	}
	if offset > 0 {
		params.Set("offset", fmt.Sprintf("%d", offset))
	}
	if len(params) > 0 {
		path += "?" + params.Encode()
	}

	var resp []WorkflowResponse
	err := c.doRequest(ctx, http.MethodGet, path, nil, &resp)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// GetWorkflow retrieves a single workflow with tasks from /api/v1/workflows/{id}.
func (c *HTTPClient) GetWorkflow(ctx context.Context, id string) (*WorkflowDetailResponse, error) {
	path := fmt.Sprintf("/api/v1/workflows/%s", url.PathEscape(id))
	var resp WorkflowDetailResponse
	err := c.doRequest(ctx, http.MethodGet, path, nil, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

// StartWorkflow initiates execution of a workflow via POST /api/v1/workflows/{id}/start.
func (c *HTTPClient) StartWorkflow(ctx context.Context, id string) (*WorkflowResponse, error) {
	path := fmt.Sprintf("/api/v1/workflows/%s/start", url.PathEscape(id))
	var resp WorkflowResponse
	err := c.doRequest(ctx, http.MethodPost, path, nil, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

// CancelWorkflow terminates a workflow via POST /api/v1/workflows/{id}/cancel.
func (c *HTTPClient) CancelWorkflow(ctx context.Context, id string) (*WorkflowResponse, error) {
	path := fmt.Sprintf("/api/v1/workflows/%s/cancel", url.PathEscape(id))
	var resp WorkflowResponse
	err := c.doRequest(ctx, http.MethodPost, path, nil, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

// ListWorkers queries /api/v1/workers to retrieve registered workers.
func (c *HTTPClient) ListWorkers(ctx context.Context, status string) ([]WorkerResponse, error) {
	path := "/api/v1/workers"
	if status != "" {
		path += "?status=" + url.QueryEscape(status)
	}
	var resp []WorkerResponse
	err := c.doRequest(ctx, http.MethodGet, path, nil, &resp)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// ListDLQ queries /api/v1/dlq to list dead-lettered tasks.
func (c *HTTPClient) ListDLQ(ctx context.Context, workflowID string, limit, offset int) ([]DeadLetterResponse, error) {
	path := "/api/v1/dlq"
	params := url.Values{}
	if workflowID != "" {
		params.Set("workflowId", workflowID)
	}
	if limit > 0 {
		params.Set("limit", fmt.Sprintf("%d", limit))
	}
	if offset > 0 {
		params.Set("offset", fmt.Sprintf("%d", offset))
	}
	if len(params) > 0 {
		path += "?" + params.Encode()
	}

	var resp []DeadLetterResponse
	err := c.doRequest(ctx, http.MethodGet, path, nil, &resp)
	if err != nil {
		// Fallback check against /api/v1/dead-letter if dlq returns 404
		errFallback := c.doRequest(ctx, http.MethodGet, "/api/v1/dead-letter", nil, &resp)
		if errFallback == nil {
			return resp, nil
		}
		return nil, err
	}
	return resp, nil
}
