package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

func TestWorker_RegistrationAndDiscovery(t *testing.T) {
	var (
		mu           sync.Mutex
		workers      = make(map[string]model.Worker)
		hbCount      int32
		regCount     int32
		deregCount   int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			atomic.AddInt32(&regCount, 1)
			var req map[string]any
			json.NewDecoder(r.Body).Decode(&req)

			workerID := "w-reg-1"
			worker := model.Worker{
				ID:             workerID,
				Name:           req["name"].(string),
				Status:         string(model.WorkerStatusActive),
				MaxConcurrency: int(req["max_concurrency"].(float64)),
			}
			workers[workerID] = worker

			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(worker)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/workers":
			list := make([]model.Worker, 0, len(workers))
			for _, wk := range workers {
				list = append(list, wk)
			}
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(list)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/w-reg-1/heartbeat":
			atomic.AddInt32(&hbCount, 1)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/workers/w-reg-1":
			atomic.AddInt32(&deregCount, 1)
			delete(workers, "w-reg-1")
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg := testConfig(server.URL)
	cfg.WorkerName = "discovery-worker"
	cfg.HeartbeatInterval = 30 * time.Millisecond // fast heartbeat for testing
	w := NewWorker(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Worker registers on start
	if err := w.Start(ctx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	if w.ID() != "w-reg-1" {
		t.Fatalf("expected worker ID 'w-reg-1', got '%s'", w.ID())
	}

	// 2. Acceptance Criteria 1: GET /api/v1/workers shows registered worker
	discovered, err := w.Client().ListWorkers(ctx)
	if err != nil {
		t.Fatalf("failed to list workers: %v", err)
	}
	if len(discovered) != 1 || discovered[0].ID != "w-reg-1" {
		t.Fatalf("expected 1 worker with ID 'w-reg-1', got: %v", discovered)
	}
	if discovered[0].Name != "discovery-worker" {
		t.Fatalf("expected worker name 'discovery-worker', got '%s'", discovered[0].Name)
	}

	// 3. Acceptance Criteria 2: Worker heartbeats periodically
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&hbCount) >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if count := atomic.LoadInt32(&hbCount); count < 2 {
		t.Fatalf("expected at least 2 worker heartbeats, got %d", count)
	}

	// 4. Acceptance Criteria 3: Deregistration removes worker from server on shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer shutdownCancel()

	if err := w.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}

	if atomic.LoadInt32(&deregCount) != 1 {
		t.Fatal("expected deregistration to be called on shutdown")
	}

	// Verify GET /api/v1/workers no longer shows deregistered worker
	afterDereg, err := w.Client().ListWorkers(context.Background())
	if err != nil {
		t.Fatalf("failed to list workers after deregistration: %v", err)
	}
	if len(afterDereg) != 0 {
		t.Fatalf("expected 0 active workers after deregistration, got %d", len(afterDereg))
	}
}

func TestWorker_HeartbeatFailureRecovery(t *testing.T) {
	var (
		hbCount    int32
		hbFailures int32
	)

	server := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(model.Worker{ID: "w-hbrecov", Name: "hbrecov-worker"})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workers/w-hbrecov/heartbeat":
			count := atomic.AddInt32(&hbCount, 1)
			if count <= 2 {
				atomic.AddInt32(&hbFailures, 1)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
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
	cfg.HeartbeatInterval = 25 * time.Millisecond
	w := NewWorker(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	// Wait for at least 3 heartbeat attempts
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&hbCount) >= 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	if atomic.LoadInt32(&hbFailures) != 2 {
		t.Fatalf("expected 2 heartbeat failures, got %d", atomic.LoadInt32(&hbFailures))
	}
	if atomic.LoadInt32(&hbCount) < 3 {
		t.Fatalf("expected loop to continue after failure, total attempts: %d", atomic.LoadInt32(&hbCount))
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer shutdownCancel()
	_ = w.Shutdown(shutdownCtx)
}
