package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/config"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

func setupTestServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	return httptest.NewServer(handler)
}

func testConfig(serverURL string) *config.Config {
	return &config.Config{
		ServerURL:         serverURL,
		WorkerName:        "test-worker",
		MaxConcurrency:    2,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 50 * time.Millisecond,
		TaskTypes:         "STANDARD",
		ShutdownTimeout:   500 * time.Millisecond,
	}
}

func TestWorker_GracefulShutdown_DrainsActiveTasks(t *testing.T) {
	var (
		registered   int32
		deregistered int32
		taskClaimed  int32
		taskStarted  int32
		taskFinished int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			atomic.StoreInt32(&registered, 1)
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-1", Name: "test-worker"})

		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/workers/w-1":
			atomic.StoreInt32(&deregistered, 1)
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/w-1/heartbeat":
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/claim":
			// Dispense exactly 1 task, then 204
			if atomic.CompareAndSwapInt32(&taskClaimed, 0, 1) {
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(model.Task{
					ID:      "t-1",
					LeaseID: "l-1",
					Type:    model.TaskTypeStandard,
					Payload: map[string]any{"sleep_ms": 100},
				})
			} else {
				w.WriteHeader(http.StatusNoContent)
			}

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-1/start":
			atomic.StoreInt32(&taskStarted, 1)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-1/complete":
			atomic.StoreInt32(&taskFinished, 1)
			w.WriteHeader(http.StatusOK)

		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	w := NewWorker(cfg, logger)

	workerCtx, cancelWorker := context.WithCancel(context.Background())
	defer cancelWorker()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// Wait for task to be claimed and started
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&taskStarted) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt32(&taskStarted) != 1 {
		t.Fatal("task was never started")
	}

	// Trigger shutdown with ample timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutdownCancel()

	if err := w.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("expected clean shutdown without error, got: %v", err)
	}

	// Verify task completed successfully before shutdown finished
	if atomic.LoadInt32(&taskFinished) != 1 {
		t.Fatal("expected active task to complete before worker shutdown")
	}

	// Verify worker deregistered
	if atomic.LoadInt32(&deregistered) != 1 {
		t.Fatal("expected worker to deregister from server during shutdown")
	}

	if w.ActiveTasksCount() != 0 {
		t.Fatalf("expected 0 active tasks after shutdown, got %d", w.ActiveTasksCount())
	}
}

func TestWorker_GracefulShutdown_TimeoutEnforced(t *testing.T) {
	var (
		taskStarted  int32
		taskFinished int32
		deregistered int32
		taskClaimed  int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-hang", Name: "hang-worker"})

		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/workers/w-hang":
			atomic.StoreInt32(&deregistered, 1)
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/claim":
			if atomic.CompareAndSwapInt32(&taskClaimed, 0, 1) {
				w.WriteHeader(http.StatusOK)
				// Task simulates 3 seconds of work
				json.NewEncoder(w).Encode(model.Task{
					ID:      "t-hang",
					LeaseID: "l-hang",
					Type:    model.TaskTypeStandard,
					Payload: map[string]any{"sleep_ms": 3000},
				})
			} else {
				w.WriteHeader(http.StatusNoContent)
			}

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-hang/start":
			atomic.StoreInt32(&taskStarted, 1)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/t-hang/complete":
			atomic.StoreInt32(&taskFinished, 1)
			w.WriteHeader(http.StatusOK)

		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	w := NewWorker(cfg, logger)

	workerCtx, cancelWorker := context.WithCancel(context.Background())
	defer cancelWorker()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// Wait for task to start
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&taskStarted) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt32(&taskStarted) != 1 {
		t.Fatal("task was never started")
	}

	// Shutdown with a very short timeout (60ms) while task takes 3000ms
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer shutdownCancel()

	start := time.Now()
	err := w.Shutdown(shutdownCtx)
	duration := time.Since(start)

	// Verify shutdown completed close to timeout and didn't wait the full 3000ms
	if duration > 1*time.Second {
		t.Fatalf("shutdown took %v, expected under 1s due to enforced timeout", duration)
	}

	if !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("expected ErrShutdownTimeout, got: %v", err)
	}

	// Task should not have completed
	if atomic.LoadInt32(&taskFinished) == 1 {
		t.Fatal("hanging task should not have completed")
	}

	// Deregister should still be called even on timeout
	if atomic.LoadInt32(&deregistered) != 1 {
		t.Fatal("expected deregistration to still occur when shutdown times out")
	}
}

func TestWorker_GracefulShutdown_Idempotent(t *testing.T) {
	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-idem", Name: "idem-worker"})
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	w := NewWorker(cfg, logger)

	if err := w.Start(context.Background()); err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()
			_ = w.Shutdown(ctx)
		}()
	}
	wg.Wait()
}

func TestWorker_GracefulShutdown_IdleWorkerDeregisters(t *testing.T) {
	var deregistered int32
	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-idle", Name: "idle-worker"})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/workers/w-idle":
			atomic.StoreInt32(&deregistered, 1)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/claim":
			w.WriteHeader(http.StatusNoContent) // idle
		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	w := NewWorker(cfg, logger)

	workerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer shutdownCancel()

	if err := w.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("expected nil error on idle worker shutdown, got: %v", err)
	}

	if atomic.LoadInt32(&deregistered) != 1 {
		t.Fatal("expected idle worker to deregister from server during shutdown")
	}
}

func TestWorker_GracefulShutdown_UnstartedWorker(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig("http://localhost:19999")
	w := NewWorker(cfg, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	// Calling shutdown on an unstarted worker must not panic or error
	err := w.Shutdown(ctx)
	if err != nil {
		t.Fatalf("expected nil error on unstarted worker shutdown, got: %v", err)
	}
}
