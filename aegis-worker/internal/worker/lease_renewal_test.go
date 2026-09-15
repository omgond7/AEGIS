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

func TestLeaseRenewal_HeartbeatExtendsLease(t *testing.T) {
	var (
		taskClaimed int32
		hbCount     int32
		completed   int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-renew", Name: "renew-worker"})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/w-renew/heartbeat":
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/claim":
			if atomic.CompareAndSwapInt32(&taskClaimed, 0, 1) {
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(model.Task{
					ID:      "t-renew",
					LeaseID: "l-renew",
					Type:    model.TaskTypeStandard,
					Payload: map[string]any{"sleep_ms": 120},
				})
			} else {
				w.WriteHeader(http.StatusNoContent)
			}

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-renew/start":
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-renew/heartbeat":
			atomic.AddInt32(&hbCount, 1)
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(client.HeartbeatResponse{Cancelled: false})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-renew/complete":
			atomic.StoreInt32(&completed, 1)
			w.WriteHeader(http.StatusOK)

		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	cfg.HeartbeatInterval = 30 * time.Millisecond
	w := NewWorker(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&completed) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if atomic.LoadInt32(&completed) != 1 {
		t.Fatal("expected task to complete after heartbeat lease renewals")
	}

	if count := atomic.LoadInt32(&hbCount); count < 2 {
		t.Fatalf("expected at least 2 lease renewal heartbeats, got %d", count)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer shutdownCancel()
	_ = w.Shutdown(shutdownCtx)
}

func TestLeaseRenewal_ExpiredLeaseCancelsTaskAndDropsGracefully(t *testing.T) {
	var (
		taskClaimed int32
		taskStarted int32
		hbCalled    int32
		failCalled  int32
		compCalled  int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-exp", Name: "exp-worker"})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/claim":
			if atomic.CompareAndSwapInt32(&taskClaimed, 0, 1) {
				w.WriteHeader(http.StatusOK)
				// Task intends to sleep for 3000ms
				json.NewEncoder(w).Encode(model.Task{
					ID:      "t-exp",
					LeaseID: "l-exp",
					Type:    model.TaskTypeStandard,
					Payload: map[string]any{"sleep_ms": 3000},
				})
			} else {
				w.WriteHeader(http.StatusNoContent)
			}

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-exp/start":
			atomic.StoreInt32(&taskStarted, 1)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-exp/heartbeat":
			atomic.AddInt32(&hbCalled, 1)
			// Server returns 409 Conflict (lease expired/lost)
			w.WriteHeader(http.StatusConflict)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-exp/fail":
			atomic.StoreInt32(&failCalled, 1)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-exp/complete":
			atomic.StoreInt32(&compCalled, 1)
			w.WriteHeader(http.StatusOK)

		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	cfg.HeartbeatInterval = 25 * time.Millisecond
	w := NewWorker(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	// Wait until task starts and heartbeat triggers 409
	start := time.Now()
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&hbCalled) >= 1 && w.ActiveTasksCount() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	elapsed := time.Since(start)

	// Task was configured for 3000ms, but should have been cancelled and dropped in < 500ms
	if elapsed > 1*time.Second {
		t.Fatalf("task was not cancelled promptly on lease loss: took %v", elapsed)
	}

	if atomic.LoadInt32(&hbCalled) < 1 {
		t.Fatal("expected heartbeat to be called")
	}

	// Acceptance criteria 2 & 3:
	// The worker must DROP the task gracefully on lease loss, meaning it must NOT call FailTask or CompleteTask
	if atomic.LoadInt32(&failCalled) != 0 {
		t.Fatal("worker should NOT call FailTask when lease is lost; task must be dropped gracefully")
	}
	if atomic.LoadInt32(&compCalled) != 0 {
		t.Fatal("worker should NOT call CompleteTask when lease is lost; task must be dropped gracefully")
	}
	if w.ActiveTasksCount() != 0 {
		t.Fatalf("expected active tasks to be 0 after drop, got %d", w.ActiveTasksCount())
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer shutdownCancel()
	_ = w.Shutdown(shutdownCtx)
}

func TestLeaseRenewal_TaskCancelledByServerDropsGracefully(t *testing.T) {
	var (
		taskClaimed int32
		hbCalled    int32
		failCalled  int32
		compCalled  int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-cancel", Name: "cancel-worker"})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/claim":
			if atomic.CompareAndSwapInt32(&taskClaimed, 0, 1) {
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(model.Task{
					ID:      "t-cancel",
					LeaseID: "l-cancel",
					Type:    model.TaskTypeStandard,
					Payload: map[string]any{"sleep_ms": 3000},
				})
			} else {
				w.WriteHeader(http.StatusNoContent)
			}

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-cancel/start":
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-cancel/heartbeat":
			atomic.AddInt32(&hbCalled, 1)
			w.WriteHeader(http.StatusOK)
			// Server notifies worker that task was cancelled
			json.NewEncoder(w).Encode(client.HeartbeatResponse{Cancelled: true})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-cancel/fail":
			atomic.StoreInt32(&failCalled, 1)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-cancel/complete":
			atomic.StoreInt32(&compCalled, 1)
			w.WriteHeader(http.StatusOK)

		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	cfg.HeartbeatInterval = 25 * time.Millisecond
	w := NewWorker(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	// Wait until task is dropped
	start := time.Now()
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&hbCalled) >= 1 && w.ActiveTasksCount() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	elapsed := time.Since(start)

	if elapsed > 1*time.Second {
		t.Fatalf("task was not cancelled promptly on server cancellation: took %v", elapsed)
	}

	if atomic.LoadInt32(&failCalled) != 0 {
		t.Fatal("worker should NOT call FailTask when task is cancelled by server")
	}
	if atomic.LoadInt32(&compCalled) != 0 {
		t.Fatal("worker should NOT call CompleteTask when task is cancelled by server")
	}
	if w.ActiveTasksCount() != 0 {
		t.Fatalf("expected 0 active tasks, got %d", w.ActiveTasksCount())
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer shutdownCancel()
	_ = w.Shutdown(shutdownCtx)
}

func TestLeaseRenewal_StartTaskLeaseExpired(t *testing.T) {
	var (
		taskClaimed int32
		failCalled  int32
		compCalled  int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-startexp", Name: "startexp-worker"})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/claim":
			if atomic.CompareAndSwapInt32(&taskClaimed, 0, 1) {
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(model.Task{
					ID:      "t-startexp",
					LeaseID: "l-startexp",
					Type:    model.TaskTypeStandard,
				})
			} else {
				w.WriteHeader(http.StatusNoContent)
			}

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-startexp/start":
			// StartTask returns 409 Conflict (lease already expired)
			w.WriteHeader(http.StatusConflict)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-startexp/fail":
			atomic.StoreInt32(&failCalled, 1)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-startexp/complete":
			atomic.StoreInt32(&compCalled, 1)
			w.WriteHeader(http.StatusOK)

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

	time.Sleep(100 * time.Millisecond)

	if atomic.LoadInt32(&failCalled) != 0 {
		t.Fatal("worker should NOT call FailTask when start fails due to lease expiry")
	}
	if atomic.LoadInt32(&compCalled) != 0 {
		t.Fatal("worker should NOT call CompleteTask when start fails due to lease expiry")
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer shutdownCancel()
	_ = w.Shutdown(shutdownCtx)
}
