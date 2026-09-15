package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

func TestWorker_ProcessTask_FullFlow(t *testing.T) {
	var (
		registered  int32
		taskClaimed int32
		taskStarted int32
		hbCalled    int32
		completed   int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			atomic.StoreInt32(&registered, 1)
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-full", Name: "full-worker"})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/w-full/heartbeat":
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/claim":
			if atomic.CompareAndSwapInt32(&taskClaimed, 0, 1) {
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(model.Task{
					ID:             "t-full",
					LeaseID:        "l-full",
					Type:           model.TaskTypeStandard,
					TimeoutSeconds: 5,
					Payload: map[string]any{
						"sleep_ms": 100,
						"result":   map[string]any{"data": "computed"},
					},
				})
			} else {
				w.WriteHeader(http.StatusNoContent)
			}

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-full/start":
			atomic.StoreInt32(&taskStarted, 1)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-full/heartbeat":
			atomic.AddInt32(&hbCalled, 1)
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(client.HeartbeatResponse{Cancelled: false})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-full/complete":
			atomic.StoreInt32(&completed, 1)
			var req map[string]any
			json.NewDecoder(r.Body).Decode(&req)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	cfg.HeartbeatInterval = 30 * time.Millisecond // fast heartbeat for testing
	w := NewWorker(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// Wait for task completion
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&completed) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if atomic.LoadInt32(&taskStarted) != 1 {
		t.Fatal("expected task to have started")
	}
	if atomic.LoadInt32(&completed) != 1 {
		t.Fatal("expected task to have completed")
	}
	if atomic.LoadInt32(&hbCalled) < 1 {
		t.Fatal("expected task heartbeat to be called at least once")
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer shutdownCancel()
	if err := w.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("clean shutdown failed: %v", err)
	}
}

func TestWorker_ProcessTask_FailPayload(t *testing.T) {
	var (
		taskClaimed int32
		taskFailed  int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-fail", Name: "fail-worker"})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/claim":
			if atomic.CompareAndSwapInt32(&taskClaimed, 0, 1) {
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(model.Task{
					ID:      "t-fail",
					LeaseID: "l-fail",
					Type:    model.TaskTypeStandard,
					Payload: map[string]any{"fail": true},
				})
			} else {
				w.WriteHeader(http.StatusNoContent)
			}

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-fail/start":
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-fail/fail":
			atomic.StoreInt32(&taskFailed, 1)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	w := NewWorker(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&taskFailed) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if atomic.LoadInt32(&taskFailed) != 1 {
		t.Fatal("expected task to be marked failed on server")
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer shutdownCancel()
	_ = w.Shutdown(shutdownCtx)
}

func TestWorker_ProcessTask_UnregisteredTaskType(t *testing.T) {
	var (
		taskClaimed int32
		taskFailed  int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-unreg", Name: "unreg-worker"})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/claim":
			if atomic.CompareAndSwapInt32(&taskClaimed, 0, 1) {
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(model.Task{
					ID:      "t-unreg",
					LeaseID: "l-unreg",
					Type:    model.TaskType("NON_EXISTENT_TYPE"),
				})
			} else {
				w.WriteHeader(http.StatusNoContent)
			}

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-unreg/start":
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-unreg/fail":
			atomic.StoreInt32(&taskFailed, 1)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	w := NewWorker(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&taskFailed) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if atomic.LoadInt32(&taskFailed) != 1 {
		t.Fatal("expected task with unknown type to be marked failed on server")
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer shutdownCancel()
	_ = w.Shutdown(shutdownCtx)
}
