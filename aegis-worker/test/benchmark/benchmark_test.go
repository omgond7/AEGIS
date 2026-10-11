package benchmark

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

// mockBenchmarkServer provides a high-throughput in-memory server for micro-benchmarking.
type mockBenchmarkServer struct {
	mu        sync.Mutex
	tasks     map[string]*model.Task
	queue     []*model.Task
	completed int
}

func newMockBenchmarkServer(taskCount int) *mockBenchmarkServer {
	s := &mockBenchmarkServer{
		tasks: make(map[string]*model.Task),
		queue: make([]*model.Task, 0, taskCount),
	}
	now := time.Now()
	for i := 0; i < taskCount; i++ {
		tID := fmt.Sprintf("bench-task-%d", i)
		t := &model.Task{
			ID:           tID,
			Name:         fmt.Sprintf("task-%d", i),
			Type:         "STANDARD",
			Status:       model.TaskStatusQueued,
			Priority:     i % 10,
			QueuedAt:     &now,
			LeaseVersion: 0,
		}
		s.tasks[tID] = t
		s.queue = append(s.queue, t)
	}
	return s
}

func startBenchmarkServer(s *mockBenchmarkServer) *httptest.Server {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		s.mu.Lock()
		defer s.mu.Unlock()

		switch r.URL.Path {
		case "/api/v1/workers/register":
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(model.Worker{
				ID:             "bench-worker-1",
				Name:           "benchmark-worker",
				Status:         "ACTIVE",
				MaxConcurrency: 50,
			})
		case "/api/v1/tasks/claim":
			if len(s.queue) > 0 {
				task := s.queue[0]
				s.queue = s.queue[1:]
				leaseID := fmt.Sprintf("lease-%d", time.Now().UnixNano())
				task.Status = model.TaskStatusLeased
				task.LeaseID = leaseID
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(task)
			} else {
				w.WriteHeader(http.StatusNoContent)
			}
		default:
			if r.Method == http.MethodPost {
				// Complete task endpoint
				s.completed++
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "SUCCEEDED"})
			} else {
				w.WriteHeader(http.StatusNotFound)
			}
		}
	})
	return httptest.NewServer(handler)
}

// BenchmarkClaimLatency measures the latency of task claiming via the REST client.
func BenchmarkClaimLatency(b *testing.B) {
	s := newMockBenchmarkServer(b.N + 100)
	ts := startBenchmarkServer(s)
	defer ts.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := client.NewServerClient(ts.URL, logger)
	ctx := context.Background()

	_, _ = c.Register(ctx, "bench-worker", []string{"STANDARD"}, 10)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		t, err := c.ClaimTask(ctx, []string{"STANDARD"})
		if err != nil || t == nil {
			break
		}
	}
}

// BenchmarkTaskThroughput measures end-to-end task throughput (claim + complete loop).
func BenchmarkTaskThroughput(b *testing.B) {
	s := newMockBenchmarkServer(b.N + 100)
	ts := startBenchmarkServer(s)
	defer ts.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := client.NewServerClient(ts.URL, logger)
	ctx := context.Background()

	_, _ = c.Register(ctx, "bench-worker", []string{"STANDARD"}, 10)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		t, err := c.ClaimTask(ctx, []string{"STANDARD"})
		if err != nil || t == nil {
			break
		}
		_ = c.CompleteTask(ctx, t.ID, t.LeaseID, map[string]any{"result": "ok"})
	}
}
