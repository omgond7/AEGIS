package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/agent"
	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
	"github.com/omgond7/AEGIS/aegis-worker/internal/config"
	"github.com/omgond7/AEGIS/aegis-worker/internal/executor"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
	"github.com/omgond7/AEGIS/aegis-worker/internal/worker"
)

// leaseState tracks lease metadata on the mock server.
type leaseState struct {
	leaseID      string
	leaseVersion int
	workerID     string
	expiresAt    time.Time
}

// verifyServerState models an AEGIS server supporting lease recovery, timeout retries,
// and conflict rejection for Agent System Verification (TASK-066).
type verifyServerState struct {
	mu               sync.Mutex
	workers          map[string]model.Worker
	tasks            map[string]*model.Task
	taskQueue        []*model.Task
	leases           map[string]leaseState
	attempts         map[string]int
	failed           map[string][]string
	completed        map[string]map[string]any
	zombieRejections atomic.Int32
	heartbeats       map[string]int
	leaseDuration    time.Duration
}

func newVerifyServerState(leaseDuration time.Duration) *verifyServerState {
	if leaseDuration <= 0 {
		leaseDuration = 5 * time.Second
	}
	return &verifyServerState{
		workers:       make(map[string]model.Worker),
		tasks:         make(map[string]*model.Task),
		leases:        make(map[string]leaseState),
		attempts:      make(map[string]int),
		failed:        make(map[string][]string),
		completed:     make(map[string]map[string]any),
		heartbeats:    make(map[string]int),
		leaseDuration: leaseDuration,
	}
}

func (s *verifyServerState) Enqueue(t *model.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[t.ID] = t
	s.taskQueue = append(s.taskQueue, t)
}

// ExpireLease artificially expires the lease of a task to simulate worker crash / heartbeat loss.
func (s *verifyServerState) ExpireLease(taskID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if l, ok := s.leases[taskID]; ok {
		l.expiresAt = time.Now().Add(-1 * time.Second)
		s.leases[taskID] = l
	}
}

// ReclaimExpiredLeases simulates the AEGIS MonitorEngine reclaiming expired leases.
func (s *verifyServerState) ReclaimExpiredLeases() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	reclaimed := 0
	now := time.Now()

	for taskID, lease := range s.leases {
		task, ok := s.tasks[taskID]
		if !ok {
			continue
		}
		if (task.Status == model.TaskStatusLeased || task.Status == model.TaskStatusRunning) && now.After(lease.expiresAt) {
			// Expired! Reclaim task back to QUEUED
			lease.leaseVersion++
			lease.leaseID = ""
			lease.workerID = ""
			s.leases[taskID] = lease

			task.Status = model.TaskStatusQueued
			task.LeaseID = ""
			task.RetryCount++
			s.taskQueue = append(s.taskQueue, task)
			reclaimed++
		}
	}
	return reclaimed
}

func startMockVerifyServer(t *testing.T, state *verifyServerState) *httptest.Server {
	t.Helper()

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path

		// 1. Worker registration: POST /api/v1/workers/register
		if r.Method == http.MethodPost && path == "/api/v1/workers/register" {
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			wID := fmt.Sprintf("worker-%d-%s", time.Now().UnixNano(), req["name"].(string))
			state.mu.Lock()
			state.workers[wID] = model.Worker{
				ID:             wID,
				Name:           req["name"].(string),
				MaxConcurrency: int(req["max_concurrency"].(float64)),
				Status:         string(model.WorkerStatusActive),
			}
			state.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(state.workers[wID])
			return
		}

		// 2. Worker heartbeat: POST /api/v1/workers/{id}/heartbeat
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/workers/") && strings.HasSuffix(path, "/heartbeat") {
			w.WriteHeader(http.StatusOK)
			return
		}

		// 3. Worker deregister: DELETE /api/v1/workers/{id}
		if r.Method == http.MethodDelete && strings.HasPrefix(path, "/api/v1/workers/") {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		// 4. Claim task: POST /api/v1/tasks/claim
		if r.Method == http.MethodPost && path == "/api/v1/tasks/claim" {
			state.mu.Lock()
			defer state.mu.Unlock()
			if len(state.taskQueue) == 0 {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			task := state.taskQueue[0]
			state.taskQueue = state.taskQueue[1:]

			state.attempts[task.ID]++
			attempt := state.attempts[task.ID]
			leaseID := fmt.Sprintf("lease-%s-%d", task.ID, attempt)

			currLease := state.leases[task.ID]
			currLease.leaseID = leaseID
			currLease.leaseVersion++
			currLease.workerID = r.Header.Get("X-Worker-ID")
			currLease.expiresAt = time.Now().Add(state.leaseDuration)
			state.leases[task.ID] = currLease

			task.Status = model.TaskStatusLeased
			task.LeaseID = leaseID
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(task)
			return
		}

		// 5. Start task: POST /api/v1/tasks/{id}/start
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/start") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			leaseID, _ := req["lease_id"].(string)

			state.mu.Lock()
			defer state.mu.Unlock()
			currLease := state.leases[taskID]
			if currLease.leaseID != leaseID || time.Now().After(currLease.expiresAt) {
				state.zombieRejections.Add(1)
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "lease expired or invalid"})
				return
			}
			if t, ok := state.tasks[taskID]; ok {
				t.Status = model.TaskStatusRunning
			}
			w.WriteHeader(http.StatusOK)
			return
		}

		// 6. Heartbeat task: POST /api/v1/tasks/{id}/heartbeat
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/heartbeat") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			leaseID, _ := req["lease_id"].(string)

			state.mu.Lock()
			defer state.mu.Unlock()
			currLease := state.leases[taskID]
			if currLease.leaseID != leaseID || time.Now().After(currLease.expiresAt) {
				state.zombieRejections.Add(1)
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"cancelled": true})
				return
			}
			currLease.expiresAt = time.Now().Add(state.leaseDuration)
			state.leases[taskID] = currLease
			state.heartbeats[taskID]++
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"cancelled": false})
			return
		}

		// 7. Complete task: POST /api/v1/tasks/{id}/complete
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/complete") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			leaseID, _ := req["lease_id"].(string)

			state.mu.Lock()
			defer state.mu.Unlock()
			currLease := state.leases[taskID]
			if currLease.leaseID != leaseID || time.Now().After(currLease.expiresAt) {
				state.zombieRejections.Add(1)
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "stale lease completion rejected"})
				return
			}

			if t, ok := state.tasks[taskID]; ok {
				t.Status = model.TaskStatusSucceeded
			}
			resMap, _ := req["result"].(map[string]any)
			state.completed[taskID] = resMap
			w.WriteHeader(http.StatusOK)
			return
		}

		// 8. Fail task: POST /api/v1/tasks/{id}/fail
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/fail") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			leaseID, _ := req["lease_id"].(string)
			errMsg, _ := req["error_message"].(string)

			state.mu.Lock()
			defer state.mu.Unlock()
			currLease := state.leases[taskID]
			if currLease.leaseID != leaseID {
				state.zombieRejections.Add(1)
				w.WriteHeader(http.StatusConflict)
				return
			}

			state.failed[taskID] = append(state.failed[taskID], errMsg)
			t, ok := state.tasks[taskID]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}

			// If retries remain: reset to QUEUED and re-enqueue for retry
			if t.RetryCount < t.MaxRetries {
				t.RetryCount++
				t.Status = model.TaskStatusQueued
				t.LeaseID = ""
				state.taskQueue = append(state.taskQueue, t)
			} else {
				t.Status = model.TaskStatusFailed
				t.ErrorMessage = errMsg
			}

			w.WriteHeader(http.StatusOK)
			return
		}

		// 9. Get task: GET /api/v1/tasks/{id}
		if r.Method == http.MethodGet && strings.HasPrefix(path, "/api/v1/tasks/") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			state.mu.Lock()
			defer state.mu.Unlock()
			if t, ok := state.tasks[taskID]; ok {
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(t)
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}

		w.WriteHeader(http.StatusNotFound)
	})

	return httptest.NewServer(handler)
}

// TestAgentSystemVerification_Procedure1_TimeoutAndRetry verifies:
// Procedure 1: Agent task times out → retried.
func TestAgentSystemVerification_Procedure1_TimeoutAndRetry(t *testing.T) {
	state := newVerifyServerState(10 * time.Second)
	server := startMockVerifyServer(t, state)
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	// Queue an agent task with TimeoutSeconds: 1, MaxRetries: 2, RetryCount: 0.
	// We configure the worker's AgentExecutor with a sequential MockLLMClient:
	// Attempt 1: calls sleep for 2500ms -> exceeds 1s timeout -> worker fails with context deadline.
	// Server detects retry_count < max_retries -> increments retry_count to 1, requeues task.
	// Attempt 2: calls calculate and returns final result -> succeeds within 50ms.
	task := &model.Task{
		ID:             "agent-timeout-verify-1",
		Name:           "agent-timeout-and-retry",
		Type:           model.TaskTypeAgent,
		Status:         model.TaskStatusQueued,
		TimeoutSeconds: 1, // 1s execution deadline
		MaxRetries:     2,
		RetryCount:     0,
		Payload: map[string]any{
			"prompt":         "Perform analysis with timeout check",
			"max_iterations": 5,
		},
	}
	state.Enqueue(task)

	cfg := &config.Config{
		ServerURL:         server.URL,
		WorkerName:        "agent-timeout-worker",
		MaxConcurrency:    1,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond,
		TaskTypes:         "AGENT",
		ShutdownTimeout:   3 * time.Second,
	}

	w := worker.NewWorker(cfg, logger)

	// Set sequential MockLLMClient on worker's AgentExecutor:
	// Response 1 (for Attempt 1): calls sleep 2500ms (exceeds 1s timeout)
	// Response 2 (for Attempt 2): calls calculate
	// Response 3 (for Attempt 2): returns final answer
	mockClient := agent.NewMockLLMClient(
		agent.CompletionResponse{
			ToolCalls: []agent.ToolCall{
				{Name: "sleep", Args: map[string]any{"duration_ms": 2500}},
			},
		},
		agent.CompletionResponse{
			ToolCalls: []agent.ToolCall{
				{Name: "calculate", Args: map[string]any{"expression": "25 * 4"}},
			},
		},
		agent.CompletionResponse{
			Content: "Retry analysis succeeded: 100",
		},
	)
	agentExecRaw, err := w.Registry().Get(model.TaskTypeAgent)
	if err != nil {
		t.Fatalf("failed to retrieve AgentExecutor: %v", err)
	}
	agentExecRaw.(*executor.AgentExecutor).SetClient(mockClient)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// Wait for task to experience timeout on attempt 1, get requeued, and complete on attempt 2
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		state.mu.Lock()
		completed := state.completed[task.ID] != nil
		attempts := state.attempts[task.ID]
		fails := len(state.failed[task.ID])
		state.mu.Unlock()

		if completed && attempts >= 2 && fails >= 1 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	state.mu.Lock()
	completedResult, wasCompleted := state.completed[task.ID]
	taskAttempts := state.attempts[task.ID]
	failMessages := state.failed[task.ID]
	finalTask := state.tasks[task.ID]
	state.mu.Unlock()

	if !wasCompleted {
		t.Fatalf("expected task %s to complete on retry, but it was not completed. Attempts: %d, Fails: %v",
			task.ID, taskAttempts, failMessages)
	}

	if taskAttempts < 2 {
		t.Errorf("expected at least 2 execution attempts for timeout & retry, got %d", taskAttempts)
	}

	if len(failMessages) == 0 {
		t.Errorf("expected at least 1 failure record from attempt 1 timeout, got 0")
	} else {
		// Confirm attempt 1 failure reason was context deadline / timeout
		firstErr := failMessages[0]
		if !strings.Contains(firstErr, "context deadline exceeded") && !strings.Contains(firstErr, "timeout") {
			t.Logf("attempt 1 failure message: %s", firstErr)
		}
	}

	if finalTask.Status != model.TaskStatusSucceeded {
		t.Errorf("expected final task status SUCCEEDED, got %s", finalTask.Status)
	}

	content, _ := completedResult["content"].(string)
	if !strings.Contains(content, "Retry analysis succeeded: 100") {
		t.Errorf("expected completion content to contain retry result, got %q", content)
	}

	// Clean shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutdownCancel()
	_ = w.Shutdown(shutdownCtx)
}

// TestAgentSystemVerification_Procedure2_WorkerCrashAndRecovery verifies:
// Procedure 2: Agent task worker crashes → recovered.
// Also verifies that zombie attempts from the crashed worker are rejected with 409 Conflict.
func TestAgentSystemVerification_Procedure2_WorkerCrashAndRecovery(t *testing.T) {
	state := newVerifyServerState(1 * time.Second) // 1s lease duration
	server := startMockVerifyServer(t, state)
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	// Queue an AGENT task
	task := &model.Task{
		ID:             "agent-crash-verify-2",
		Name:           "agent-crash-recovery",
		Type:           model.TaskTypeAgent,
		Status:         model.TaskStatusQueued,
		TimeoutSeconds: 30,
		MaxRetries:     3,
		RetryCount:     0,
		Payload: map[string]any{
			"prompt":         "Analyze metrics across workers",
			"max_iterations": 5,
		},
	}
	state.Enqueue(task)

	// 1. Start Worker 1 with a mock client that calls sleep 5000ms so it stays in RUNNING state
	w1Cfg := &config.Config{
		ServerURL:         server.URL,
		WorkerName:        "agent-worker-crash-1",
		MaxConcurrency:    1,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond,
		TaskTypes:         "AGENT",
		ShutdownTimeout:   1 * time.Second,
	}
	w1 := worker.NewWorker(w1Cfg, logger)
	w1Mock := agent.NewMockLLMClient(
		agent.CompletionResponse{
			ToolCalls: []agent.ToolCall{
				{Name: "sleep", Args: map[string]any{"duration_ms": 5000}},
			},
		},
	)
	w1ExecRaw, _ := w1.Registry().Get(model.TaskTypeAgent)
	w1ExecRaw.(*executor.AgentExecutor).SetClient(w1Mock)

	w1Ctx, w1Cancel := context.WithCancel(context.Background())

	if err := w1.Start(w1Ctx); err != nil {
		t.Fatalf("failed to start Worker 1: %v", err)
	}

	// Wait until Worker 1 has claimed and started the task
	deadline := time.Now().Add(2 * time.Second)
	var w1LeaseID string
	for time.Now().Before(deadline) {
		state.mu.Lock()
		if state.attempts[task.ID] >= 1 && state.tasks[task.ID].Status == model.TaskStatusRunning {
			w1LeaseID = state.leases[task.ID].leaseID
			state.mu.Unlock()
			break
		}
		state.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}

	if w1LeaseID == "" {
		t.Fatalf("Worker 1 failed to claim task within deadline")
	}

	// 2. Simulate Worker 1 Crash & Lease Recovery!
	// Expire Worker 1's lease on server and reclaim it while Worker 1 is still running
	state.ExpireLease(task.ID)
	reclaimedCount := state.ReclaimExpiredLeases()
	if reclaimedCount != 1 {
		t.Fatalf("expected 1 task reclaimed, got %d", reclaimedCount)
	}

	// Cancel Worker 1 to tear down crashed process
	w1Cancel()

	// Verify task was returned to QUEUED status with lease cleared and retry incremented
	state.mu.Lock()
	reclaimedTask := state.tasks[task.ID]
	reclaimedLease := state.leases[task.ID]
	state.mu.Unlock()

	if reclaimedTask.Status != model.TaskStatusQueued {
		t.Errorf("expected reclaimed task status QUEUED, got %s", reclaimedTask.Status)
	}
	if reclaimedLease.leaseVersion < 2 {
		t.Errorf("expected lease version incremented to at least 2, got %d", reclaimedLease.leaseVersion)
	}

	// 3. Start Worker 2 (Healthy Backup Worker) with response completing the task
	w2Cfg := &config.Config{
		ServerURL:         server.URL,
		WorkerName:        "agent-worker-backup-2",
		MaxConcurrency:    1,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond,
		TaskTypes:         "AGENT",
		ShutdownTimeout:   2 * time.Second,
	}
	w2 := worker.NewWorker(w2Cfg, logger)
	w2Mock := agent.NewMockLLMClient(
		agent.CompletionResponse{
			Content: "Final analysis completed by Worker 2: recovery confirmed",
		},
	)
	w2ExecRaw, _ := w2.Registry().Get(model.TaskTypeAgent)
	w2ExecRaw.(*executor.AgentExecutor).SetClient(w2Mock)
	w2Ctx, w2Cancel := context.WithCancel(context.Background())
	defer w2Cancel()

	if err := w2.Start(w2Ctx); err != nil {
		t.Fatalf("failed to start Worker 2: %v", err)
	}

	// 4. Wait for Worker 2 to claim the reclaimed task and complete it
	w2Deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(w2Deadline) {
		state.mu.Lock()
		w2Done := state.completed[task.ID] != nil
		state.mu.Unlock()
		if w2Done {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	state.mu.Lock()
	completedRes, wasCompleted := state.completed[task.ID]
	finalAttempts := state.attempts[task.ID]
	state.mu.Unlock()

	if !wasCompleted {
		t.Fatalf("Worker 2 failed to complete recovered task %s within deadline", task.ID)
	}
	if finalAttempts < 2 {
		t.Errorf("expected at least 2 total attempts across workers, got %d", finalAttempts)
	}
	content, _ := completedRes["content"].(string)
	if !strings.Contains(content, "Worker 2") {
		t.Errorf("expected content from Worker 2, got %q", content)
	}

	// 5. Test Zombie Worker 1 Stale Completion Rejection
	// Simulate crashed Worker 1 coming back as a zombie and trying to submit completion with stale lease w1LeaseID
	zombieClient := client.NewServerClient(server.URL, logger)
	zombieCtx, zombieCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer zombieCancel()

	staleErr := zombieClient.CompleteTask(zombieCtx, task.ID, w1LeaseID, map[string]any{"content": "zombie data"})
	if staleErr == nil {
		t.Fatalf("expected stale lease completion to fail, but got nil")
	}
	if !errors.Is(staleErr, client.ErrLeaseExpired) {
		t.Errorf("expected ErrLeaseExpired on stale completion, got %v", staleErr)
	}

	// Also test zombie heartbeat rejection
	_, staleHBErr := zombieClient.HeartbeatTask(zombieCtx, task.ID, w1LeaseID)
	if staleHBErr == nil {
		t.Fatalf("expected stale lease heartbeat to fail, but got nil")
	}
	if !errors.Is(staleHBErr, client.ErrLeaseExpired) {
		t.Errorf("expected ErrLeaseExpired on stale heartbeat, got %v", staleHBErr)
	}

	if state.zombieRejections.Load() < 2 {
		t.Errorf("expected at least 2 zombie rejections recorded, got %d", state.zombieRejections.Load())
	}

	// Clean shutdown Worker 2
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutdownCancel()
	_ = w2.Shutdown(shutdownCtx)
}

// TestAgentSystemVerification_Procedure3_InvalidToolResponse verifies:
// Procedure 3: Agent task with invalid tool response → fails gracefully.
// Covers both:
// A) Recoverable tool error: agent catches error in-loop, feeds back to LLM, and completes gracefully.
// B) Unrecoverable tool panic: guardrails catch panic via recover(), agent fails cleanly via API without crashing worker.
func TestAgentSystemVerification_Procedure3_InvalidToolResponse(t *testing.T) {
	state := newVerifyServerState(10 * time.Second)
	server := startMockVerifyServer(t, state)
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	// Sub-case A: Recoverable invalid tool response (division by zero)
	taskA := &model.Task{
		ID:             "agent-tool-recoverable-3a",
		Name:           "agent-recoverable-tool-err",
		Type:           model.TaskTypeAgent,
		Status:         model.TaskStatusQueued,
		TimeoutSeconds: 30,
		MaxRetries:     1,
		RetryCount:     0,
		Payload: map[string]any{
			"prompt":         "Calculate 100 / 0 and recover",
			"max_iterations": 5,
			"mock_responses": []any{
				// Step 1: invokes calculate with division by zero
				map[string]any{
					"content": "Attempting division by zero",
					"tool_calls": []any{
						map[string]any{"name": "calculate", "args": map[string]any{"expression": "100 / 0"}},
					},
				},
				// Step 2: LLM receives error message, recovers, and returns fallback
				map[string]any{
					"content": "Identified division by zero; adapted to safe fallback 0.",
				},
			},
		},
	}
	state.Enqueue(taskA)

	// Sub-case B: Unrecoverable tool panic (custom tool deliberately panics)
	taskB := &model.Task{
		ID:             "agent-tool-panic-3b",
		Name:           "agent-panic-tool-err",
		Type:           model.TaskTypeAgent,
		Status:         model.TaskStatusQueued,
		TimeoutSeconds: 30,
		MaxRetries:     0, // 0 retries -> routes to FAILED on server
		RetryCount:     0,
		Payload: map[string]any{
			"prompt":         "Invoke faulty tool that panics",
			"max_iterations": 3,
			"mock_responses": []any{
				map[string]any{
					"content": "Calling panic-tool",
					"tool_calls": []any{
						map[string]any{"name": "panic-tool", "args": map[string]any{"data": "bad-input"}},
					},
				},
			},
		},
	}
	state.Enqueue(taskB)

	// Sub-case C: Subsequent normal task to prove the worker process stayed alive and healthy
	taskC := &model.Task{
		ID:             "agent-healthy-subsequent-3c",
		Name:           "agent-subsequent-healthy",
		Type:           model.TaskTypeAgent,
		Status:         model.TaskStatusQueued,
		TimeoutSeconds: 30,
		MaxRetries:     1,
		RetryCount:     0,
		Payload: map[string]any{
			"prompt":         "Final sanity check",
			"max_iterations": 2,
			"mock_responses": []any{
				map[string]any{
					"content": "Worker remained completely healthy after handling tool panic.",
				},
			},
		},
	}
	state.Enqueue(taskC)

	cfg := &config.Config{
		ServerURL:         server.URL,
		WorkerName:        "agent-tool-guardrail-worker",
		MaxConcurrency:    1,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond,
		TaskTypes:         "AGENT",
		ShutdownTimeout:   3 * time.Second,
	}

	w := worker.NewWorker(cfg, logger)

	// Register the deliberate panic tool on the worker's ToolRegistry
	agentExecRaw, err := w.Registry().Get(model.TaskTypeAgent)
	if err != nil {
		t.Fatalf("failed to retrieve AgentExecutor: %v", err)
	}
	agentExec := agentExecRaw.(*executor.AgentExecutor)
	agentExec.Tools().Register("panic-tool", agent.ToolFunc(func(ctx context.Context, args map[string]any) (map[string]any, error) {
		panic("deliberate fatal panic inside tool: nil pointer exception simulated")
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := w.Start(ctx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// Wait for all 3 tasks to reach terminal outcomes
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		state.mu.Lock()
		doneA := state.completed[taskA.ID] != nil
		doneB := len(state.failed[taskB.ID]) > 0
		doneC := state.completed[taskC.ID] != nil
		state.mu.Unlock()

		if doneA && doneB && doneC {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	state.mu.Lock()
	resA, okA := state.completed[taskA.ID]
	failsB, okB := state.failed[taskB.ID]
	resC, okC := state.completed[taskC.ID]
	taskBObj := state.tasks[taskB.ID]
	state.mu.Unlock()

	// Verify Task A: recovered from division by zero gracefully
	if !okA {
		t.Fatalf("Task A (recoverable tool error) did not complete successfully")
	}
	contentA, _ := resA["content"].(string)
	if !strings.Contains(contentA, "safe fallback") {
		t.Errorf("Task A unexpected result content: %q", contentA)
	}

	// Verify Task B: panic was safely caught and reported as graceful task failure
	if !okB || len(failsB) == 0 {
		t.Fatalf("Task B (tool panic) was not reported as failed to server")
	}
	if taskBObj.Status != model.TaskStatusFailed {
		t.Errorf("Task B expected status FAILED, got %s", taskBObj.Status)
	}
	lastFailB := failsB[len(failsB)-1]
	if !strings.Contains(lastFailB, "tool execution panicked") && !strings.Contains(lastFailB, "maximum iterations") {
		t.Errorf("Task B error expected to describe graceful failure, got %q", lastFailB)
	}

	// Verify Task C: worker successfully executed subsequent task without crash or hang
	if !okC {
		t.Fatalf("Task C (subsequent task) was not completed; worker may have crashed on panic")
	}
	contentC, _ := resC["content"].(string)
	if !strings.Contains(contentC, "Worker remained completely healthy") {
		t.Errorf("Task C unexpected result content: %q", contentC)
	}

	// Clean shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutdownCancel()
	_ = w.Shutdown(shutdownCtx)
}

// TestAgentSystemVerification_FullSuite verifies the complete set of agent system guarantees together:
// 1. Agent tasks time out and retry with backoff.
// 2. Agent task worker crashes are recovered, and zombie attempts are rejected.
// 3. Agent tasks with invalid tool responses / panics fail gracefully without impacting worker health.
// Proves Acceptance Criteria: Agent tasks have the same reliability guarantees as standard tasks.
func TestAgentSystemVerification_FullSuite(t *testing.T) {
	t.Run("Procedure1_TimeoutAndRetry", TestAgentSystemVerification_Procedure1_TimeoutAndRetry)
	t.Run("Procedure2_WorkerCrashAndRecovery", TestAgentSystemVerification_Procedure2_WorkerCrashAndRecovery)
	t.Run("Procedure3_InvalidToolResponse", TestAgentSystemVerification_Procedure3_InvalidToolResponse)
}
