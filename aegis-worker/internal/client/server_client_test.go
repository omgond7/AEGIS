package client

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

func setupTestClient(t *testing.T, handler http.HandlerFunc) (*ServerClient, *httptest.Server) {
	server := httptest.NewServer(handler)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	c := NewServerClient(server.URL, logger)
	return c, server
}

func TestServerClient_Register(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/workers/register" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		
		var req RegisterWorkerRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		if req.Name == "test-worker" && req.MaxConcurrency == 5 {
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{
				ID:             "worker-123",
				Name:           req.Name,
				MaxConcurrency: req.MaxConcurrency,
			})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	})
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	worker, err := c.Register(ctx, "test-worker", []string{"STANDARD"}, 5)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if worker.ID != "worker-123" {
		t.Errorf("expected worker ID 'worker-123', got '%s'", worker.ID)
	}
	if c.workerID != "worker-123" {
		t.Errorf("expected client workerID 'worker-123', got '%s'", c.workerID)
	}
}

func TestServerClient_ClaimTask(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/tasks/claim" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(model.Task{
			ID:   "task-123",
			Name: "test-task",
		})
	})
	defer server.Close()

	c.SetWorkerID("worker-123")
	
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	task, err := c.ClaimTask(ctx, []string{"STANDARD"})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if task.ID != "task-123" {
		t.Errorf("expected task ID 'task-123', got '%s'", task.ID)
	}
}

func TestServerClient_ClaimTask_NoTask(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	task, err := c.ClaimTask(ctx, []string{"STANDARD"})
	if err != ErrNoTask {
		t.Fatalf("expected ErrNoTask, got %v", err)
	}
	if task != nil {
		t.Errorf("expected nil task, got %v", task)
	}
}

func TestServerClient_StartTask_LeaseExpired(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict) // 409 Conflict
	})
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err := c.StartTask(ctx, "task-123", "lease-123")
	if err != ErrLeaseExpired {
		t.Fatalf("expected ErrLeaseExpired, got %v", err)
	}
}

func TestServerClient_ListWorkers(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/workers" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode([]model.Worker{
			{ID: "w-1", Name: "worker-1", Status: string(model.WorkerStatusActive)},
			{ID: "w-2", Name: "worker-2", Status: string(model.WorkerStatusActive)},
		})
	})
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	workers, err := c.ListWorkers(ctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(workers) != 2 {
		t.Fatalf("expected 2 workers, got %d", len(workers))
	}
	if workers[0].ID != "w-1" || workers[1].ID != "w-2" {
		t.Fatalf("unexpected workers returned: %v", workers)
	}
}

func TestServerClient_WorkerID(t *testing.T) {
	c := NewServerClient("http://localhost:8080", slog.Default())
	if c.WorkerID() != "" {
		t.Fatalf("expected empty worker ID, got %s", c.WorkerID())
	}
	c.SetWorkerID("w-test-123")
	if c.WorkerID() != "w-test-123" {
		t.Fatalf("expected 'w-test-123', got %s", c.WorkerID())
	}
}

func TestServerClient_GetTask(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/tasks/task-999" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(model.Task{
			ID:     "task-999",
			Name:   "approval-gate",
			Type:   model.TaskTypeApproval,
			Status: model.TaskStatusRunning,
		})
	})
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	task, err := c.GetTask(ctx, "task-999")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if task.ID != "task-999" || task.Status != model.TaskStatusRunning {
		t.Fatalf("unexpected task returned: %+v", task)
	}
}

func TestServerClient_ApproveAndRejectTask(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case "/api/v1/tasks/t-appr/approve":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Task{
				ID:     "t-appr",
				Status: model.TaskStatusSucceeded,
			})
		case "/api/v1/tasks/t-rej/reject":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Task{
				ID:           "t-rej",
				Status:       model.TaskStatusFailed,
				ErrorMessage: "rejected by manager",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	apprTask, err := c.ApproveTask(ctx, "t-appr")
	if err != nil {
		t.Fatalf("expected no error approving task, got: %v", err)
	}
	if apprTask.Status != model.TaskStatusSucceeded {
		t.Errorf("expected SUCCEEDED status, got: %s", apprTask.Status)
	}

	rejTask, err := c.RejectTask(ctx, "t-rej")
	if err != nil {
		t.Fatalf("expected no error rejecting task, got: %v", err)
	}
	if rejTask.Status != model.TaskStatusFailed || rejTask.ErrorMessage != "rejected by manager" {
		t.Errorf("expected FAILED status with error message, got: %+v", rejTask)
	}
}

