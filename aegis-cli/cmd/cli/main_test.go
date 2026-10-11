package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCLIHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := run([]string{"--help"}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("expected no error for --help, got: %v", err)
	}
	out := stdout.String()
	if !strings.Contains(out, "AEGIS Workflow Orchestrator CLI") {
		t.Errorf("expected help output to contain title, got: %s", out)
	}
	if !strings.Contains(out, "workflow create") {
		t.Errorf("expected help output to describe workflow create, got: %s", out)
	}
}

func TestWorkflowCommands(t *testing.T) {
	now := time.Now().UTC()
	mockWorkflow := WorkflowResponse{
		ID:         "11111111-1111-1111-1111-111111111111",
		Name:       "Test-Workflow",
		Status:     "PENDING",
		Priority:   5,
		CreatedAt:  &now,
		TotalTasks: 2,
	}

	mockTasks := []TaskResponse{
		{
			ID:         "22222222-2222-2222-2222-222222222222",
			WorkflowID: "11111111-1111-1111-1111-111111111111",
			Name:       "task-1",
			Type:       "HTTP",
			Status:     "COMPLETED",
			Priority:   5,
			RetryCount: 0,
			MaxRetries: 3,
			DependsOn:  []string{},
		},
		{
			ID:         "33333333-3333-3333-3333-333333333333",
			WorkflowID: "11111111-1111-1111-1111-111111111111",
			Name:       "task-2",
			Type:       "SHELL",
			Status:     "PENDING",
			Priority:   5,
			RetryCount: 0,
			MaxRetries: 3,
			DependsOn:  []string{"task-1"},
		},
	}

	mockDetail := WorkflowDetailResponse{
		Workflow: mockWorkflow,
		Tasks:    mockTasks,
		TaskStatusCounts: map[string]int{
			"COMPLETED": 1,
			"PENDING":   1,
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workflows":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(mockDetail)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/workflows":
			_ = json.NewEncoder(w).Encode([]WorkflowResponse{mockWorkflow})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/workflows/11111111-1111-1111-1111-111111111111":
			_ = json.NewEncoder(w).Encode(mockDetail)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workflows/11111111-1111-1111-1111-111111111111/start":
			started := mockWorkflow
			started.Status = "RUNNING"
			_ = json.NewEncoder(w).Encode(started)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workflows/11111111-1111-1111-1111-111111111111/cancel":
			cancelled := mockWorkflow
			cancelled.Status = "CANCELLED"
			_ = json.NewEncoder(w).Encode(cancelled)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	t.Run("workflow list table", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"--server", server.URL, "workflow", "list"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("workflow list failed: %v", err)
		}
		out := stdout.String()
		if !strings.Contains(out, "WORKFLOW ID") || !strings.Contains(out, "Test-Workflow") {
			t.Errorf("unexpected output: %s", out)
		}
	})

	t.Run("workflow list json", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"--server", server.URL, "--format", "json", "workflow", "list"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("workflow list json failed: %v", err)
		}
		var wfs []WorkflowResponse
		if err := json.Unmarshal(stdout.Bytes(), &wfs); err != nil {
			t.Fatalf("invalid json output: %v, raw: %s", err, stdout.String())
		}
		if len(wfs) != 1 || wfs[0].Name != "Test-Workflow" {
			t.Errorf("unexpected workflows: %+v", wfs)
		}
	})

	t.Run("workflow get", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"--server", server.URL, "workflow", "get", "11111111-1111-1111-1111-111111111111"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("workflow get failed: %v", err)
		}
		out := stdout.String()
		if !strings.Contains(out, "Workflow ID:   11111111-1111-1111-1111-111111111111") {
			t.Errorf("expected workflow ID in get output: %s", out)
		}
		if !strings.Contains(out, "task-1") || !strings.Contains(out, "task-2") {
			t.Errorf("expected tasks listed in get output: %s", out)
		}
	})

	t.Run("workflow start", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"--server", server.URL, "workflow", "start", "11111111-1111-1111-1111-111111111111"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("workflow start failed: %v", err)
		}
		out := stdout.String()
		if !strings.Contains(out, "Workflow started") || !strings.Contains(out, "RUNNING") {
			t.Errorf("unexpected start output: %s", out)
		}
	})

	t.Run("workflow cancel", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"--server", server.URL, "workflow", "cancel", "11111111-1111-1111-1111-111111111111"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("workflow cancel failed: %v", err)
		}
		out := stdout.String()
		if !strings.Contains(out, "Workflow cancelled") || !strings.Contains(out, "CANCELLED") {
			t.Errorf("unexpected cancel output: %s", out)
		}
	})

	t.Run("workflow create from file", func(t *testing.T) {
		tmpDir := t.TempDir()
		jsonPath := filepath.Join(tmpDir, "wf.json")
		wfJSON := `{"name":"Test-Workflow","description":"CLI Test","tasks":[{"name":"task-1","type":"HTTP"}]}`
		if err := os.WriteFile(jsonPath, []byte(wfJSON), 0644); err != nil {
			t.Fatalf("failed to write temp wf file: %v", err)
		}

		var stdout, stderr bytes.Buffer
		err := run([]string{"--server", server.URL, "workflow", "create", "-f", jsonPath}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("workflow create failed: %v", err)
		}
		out := stdout.String()
		if !strings.Contains(out, "Workflow created successfully") {
			t.Errorf("unexpected create output: %s", out)
		}
	})

	t.Run("task list", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"--server", server.URL, "task", "list", "11111111-1111-1111-1111-111111111111"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("task list failed: %v", err)
		}
		out := stdout.String()
		if !strings.Contains(out, "TASK ID") || !strings.Contains(out, "task-1") || !strings.Contains(out, "task-2") {
			t.Errorf("unexpected task list output: %s", out)
		}
	})
}

func TestWorkerAndDLQCommands(t *testing.T) {
	now := time.Now().UTC()
	mockWorkers := []WorkerResponse{
		{
			ID:              "aaaa-1111",
			Name:            "worker-agent-1",
			Status:          "ACTIVE",
			Capabilities:    []string{"HTTP", "SHELL"},
			MaxConcurrency:  8,
			CurrentTasks:    2,
			RegisteredAt:    &now,
			LastHeartbeatAt: &now,
		},
	}

	mockDLQ := []DeadLetterResponse{
		{
			ID:             "dddd-9999",
			TaskID:         "task-dlq-1",
			WorkflowID:     "wf-dlq-1",
			TaskName:       "failing-task",
			Reason:         "MaxRetriesExceeded",
			TotalAttempts:  3,
			DeadLetteredAt: &now,
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/workers":
			_ = json.NewEncoder(w).Encode(mockWorkers)
		case "/api/v1/dlq":
			_ = json.NewEncoder(w).Encode(mockDLQ)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	t.Run("worker list table", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"--server", server.URL, "worker", "list"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("worker list failed: %v", err)
		}
		out := stdout.String()
		if !strings.Contains(out, "WORKER ID") || !strings.Contains(out, "worker-agent-1") || !strings.Contains(out, "2/8") {
			t.Errorf("unexpected worker list output: %s", out)
		}
	})

	t.Run("dlq list table", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"--server", server.URL, "dlq", "list"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("dlq list failed: %v", err)
		}
		out := stdout.String()
		if !strings.Contains(out, "DLQ ID") || !strings.Contains(out, "failing-task") || !strings.Contains(out, "MaxRetriesExceeded") {
			t.Errorf("unexpected dlq list output: %s", out)
		}
	})
}

func TestErrors(t *testing.T) {
	var stdout, stderr bytes.Buffer

	// Unknown command
	err := run([]string{"unknowncmd"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "unknown command") {
		t.Errorf("expected unknown command error, got: %v", err)
	}

	// Missing args for workflow create
	err = run([]string{"workflow", "create"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "must be specified with -f") {
		t.Errorf("expected missing file error, got: %v", err)
	}

	// Missing ID for workflow get
	err = run([]string{"workflow", "get"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "workflow ID is required") {
		t.Errorf("expected missing workflow ID error, got: %v", err)
	}

	// Connection failure
	err = run([]string{"--server", "http://127.0.0.1:54321", "workflow", "list"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "failed to connect") {
		t.Errorf("expected connection failure error, got: %v", err)
	}
}
