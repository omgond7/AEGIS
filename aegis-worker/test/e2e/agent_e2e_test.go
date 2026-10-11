package e2e

import (
	"context"
	"encoding/json"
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
	"github.com/omgond7/AEGIS/aegis-worker/internal/config"
	"github.com/omgond7/AEGIS/aegis-worker/internal/executor"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
	"github.com/omgond7/AEGIS/aegis-worker/internal/worker"
)

type mockServerState struct {
	mu            sync.Mutex
	workers       map[string]model.Worker
	tasks         map[string]*model.Task
	taskQueue     []*model.Task
	completed     map[string]map[string]any
	failed        map[string]string
	heartbeats    map[string]int
	approvalCalls map[string]int
}

func newMockServerState() *mockServerState {
	return &mockServerState{
		workers:       make(map[string]model.Worker),
		tasks:         make(map[string]*model.Task),
		completed:     make(map[string]map[string]any),
		failed:        make(map[string]string),
		heartbeats:    make(map[string]int),
		approvalCalls: make(map[string]int),
	}
}

func (s *mockServerState) Enqueue(t *model.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[t.ID] = t
	s.taskQueue = append(s.taskQueue, t)
}

func startMockAegisServer(t *testing.T, state *mockServerState) *httptest.Server {
	t.Helper()

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path

		// 1. Worker registration: POST /api/v1/workers/register
		if r.Method == http.MethodPost && path == "/api/v1/workers/register" {
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			wID := fmt.Sprintf("worker-%d", time.Now().UnixNano())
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
			task.Status = model.TaskStatusLeased
			task.LeaseID = fmt.Sprintf("lease-%d", time.Now().UnixNano())
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(task)
			return
		}

		// 5. Start task: POST /api/v1/tasks/{id}/start
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/start") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			state.mu.Lock()
			if t, ok := state.tasks[taskID]; ok {
				t.Status = model.TaskStatusRunning
			}
			state.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}

		// 6. Heartbeat task: POST /api/v1/tasks/{id}/heartbeat
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/heartbeat") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			state.mu.Lock()
			state.heartbeats[taskID]++
			state.mu.Unlock()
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
			state.mu.Lock()
			if t, ok := state.tasks[taskID]; ok {
				t.Status = model.TaskStatusSucceeded
			}
			resMap, _ := req["result"].(map[string]any)
			state.completed[taskID] = resMap
			state.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}

		// 8. Fail task: POST /api/v1/tasks/{id}/fail
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/fail") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			errMsg, _ := req["error_message"].(string)
			state.mu.Lock()
			if t, ok := state.tasks[taskID]; ok {
				t.Status = model.TaskStatusFailed
				t.ErrorMessage = errMsg
			}
			state.failed[taskID] = errMsg
			state.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}

		// 9. Approve task: POST /api/v1/tasks/{id}/approve
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/approve") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			state.mu.Lock()
			if t, ok := state.tasks[taskID]; ok {
				t.Status = model.TaskStatusSucceeded
			}
			state.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "SUCCEEDED"})
			return
		}

		// 10. Reject task: POST /api/v1/tasks/{id}/reject
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/reject") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			state.mu.Lock()
			if t, ok := state.tasks[taskID]; ok {
				t.Status = model.TaskStatusFailed
				t.ErrorMessage = "Rejected via approval API"
			}
			state.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "FAILED"})
			return
		}

		// 11. Get task: GET /api/v1/tasks/{id}
		if r.Method == http.MethodGet && strings.HasPrefix(path, "/api/v1/tasks/") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			state.mu.Lock()
			task, ok := state.tasks[taskID]
			state.approvalCalls[taskID]++
			state.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(task)
			return
		}

		w.WriteHeader(http.StatusNotFound)
	})

	return httptest.NewServer(handler)
}

// TestAgent_EndToEndWorkerExecution verifies that the AEGIS Go worker cleanly processes
// AGENT tasks (with multi-tool execution and safety guardrails) and APPROVAL tasks end-to-end.
func TestAgent_EndToEndWorkerExecution(t *testing.T) {
	state := newMockServerState()
	server := startMockAegisServer(t, state)
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	// 1. Setup multi-turn mock LLM client for Task 1 (3 tool calls)
	resp1 := agent.CompletionResponse{
		Content: "Calling calculate 5 + 5",
		ToolCalls: []agent.ToolCall{
			{Name: "calculate", Args: map[string]any{"expression": "5 + 5"}},
		},
	}
	resp2 := agent.CompletionResponse{
		Content: "Calling echo agent-ready",
		ToolCalls: []agent.ToolCall{
			{Name: "echo", Args: map[string]any{"message": "agent-ready"}},
		},
	}
	resp3 := agent.CompletionResponse{
		Content: "Calling calculate 10 * 3",
		ToolCalls: []agent.ToolCall{
			{Name: "calculate", Args: map[string]any{"expression": "10 * 3"}},
		},
	}
	resp4 := agent.CompletionResponse{
		Content: "E2E Agent Analysis Finished: Results are 10, agent-ready, and 30.",
	}

	task1Client := agent.NewMockLLMClient(resp1, resp2, resp3, resp4)

	// Task 1: AGENT task with 3 sequential tool calls
	task1 := &model.Task{
		ID:             "agent-task-3tools",
		Name:           "agent-tool-orchestrator",
		Type:           model.TaskTypeAgent,
		Status:         model.TaskStatusQueued,
		TimeoutSeconds: 30,
		Payload: map[string]any{
			"prompt":         "Run 3 steps",
			"max_iterations": 10,
		},
	}
	state.Enqueue(task1)

	// Task 2: AGENT task that exceeds max iterations limit
	task2 := &model.Task{
		ID:             "agent-task-max-iter",
		Name:           "agent-infinite-loop",
		Type:           model.TaskTypeAgent,
		Status:         model.TaskStatusQueued,
		TimeoutSeconds: 30,
		Payload: map[string]any{
			"prompt":         "Loop endlessly",
			"max_iterations": 2, // Strict limit of 2 iterations
			"mock_responses": []any{
				map[string]any{
					"tool_calls": []any{
						map[string]any{"name": "echo", "args": map[string]any{"message": "step1"}},
					},
				},
				map[string]any{
					"tool_calls": []any{
						map[string]any{"name": "echo", "args": map[string]any{"message": "step2"}},
					},
				},
				map[string]any{
					"tool_calls": []any{
						map[string]any{"name": "echo", "args": map[string]any{"message": "step3"}},
					},
				},
			},
		},
	}
	state.Enqueue(task2)

	// Task 3: AGENT task with invalid tool response recovering gracefully
	task3 := &model.Task{
		ID:             "agent-task-error-recovery",
		Name:           "agent-error-recovery",
		Type:           model.TaskTypeAgent,
		Status:         model.TaskStatusQueued,
		TimeoutSeconds: 30,
		Payload: map[string]any{
			"prompt":         "Divide by zero and recover",
			"max_iterations": 5,
			"mock_responses": []any{
				map[string]any{
					"content": "Trying division by zero",
					"tool_calls": []any{
						map[string]any{"name": "calculate", "args": map[string]any{"expression": "42 / 0"}},
					},
				},
				map[string]any{
					"content": "Gracefully recovered from calculation error: division by zero.",
				},
			},
		},
	}
	state.Enqueue(task3)

	// Task 4: APPROVAL task that suspends and is approved via API
	task4 := &model.Task{
		ID:             "approval-gate-deploy",
		Name:           "human-approval-gate",
		Type:           model.TaskTypeApproval,
		Status:         model.TaskStatusQueued,
		TimeoutSeconds: 3600,
		Payload: map[string]any{
			"poll_interval_ms": 15,
		},
	}
	state.Enqueue(task4)

	// 2. Configure and start Worker
	cfg := &config.Config{
		ServerURL:         server.URL,
		WorkerName:        "e2e-agent-worker",
		MaxConcurrency:    4,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond,
		TaskTypes:         "AGENT,APPROVAL,STANDARD",
		ShutdownTimeout:   5 * time.Second,
	}

	w := worker.NewWorker(cfg, logger)

	// Register task1 mock LLM client in the worker's AgentExecutor
	agentExec, err := w.Registry().Get(model.TaskTypeAgent)
	if err != nil {
		t.Fatalf("failed to get AgentExecutor from worker registry: %v", err)
	}
	agentExec.(*executor.AgentExecutor).SetClient(task1Client)

	// Update ApprovalExecutor poll interval to 15ms for fast test execution
	apprExec, err := w.Registry().Get(model.TaskTypeApproval)
	if err != nil {
		t.Fatalf("failed to get ApprovalExecutor from worker registry: %v", err)
	}
	apprExec.(*executor.ApprovalExecutor).SetPollInterval(15 * time.Millisecond)

	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// In the background, approve Task 4 once claimed and waiting (demonstrating suspension + approval)
	var approvalDelivered atomic.Bool
	go func() {
		for i := 0; i < 100; i++ {
			time.Sleep(10 * time.Millisecond)
			state.mu.Lock()
			t4Active := state.tasks["approval-gate-deploy"].Status == model.TaskStatusRunning || state.tasks["approval-gate-deploy"].Status == model.TaskStatusLeased
			state.mu.Unlock()
			if t4Active {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		apiClient := w.Client()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := apiClient.ApproveTask(ctx, "approval-gate-deploy")
		if err == nil {
			approvalDelivered.Store(true)
		}
	}()

	// 3. Wait for all 4 tasks to be processed by the worker
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		state.mu.Lock()
		task1Done := state.completed["agent-task-3tools"] != nil
		task2Failed := state.failed["agent-task-max-iter"] != ""
		task3Done := state.completed["agent-task-error-recovery"] != nil
		task4Done := state.tasks["approval-gate-deploy"].Status == model.TaskStatusSucceeded
		state.mu.Unlock()

		if task1Done && task2Failed && task3Done && task4Done {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 4. Assertions on results

	// Verify Task 1: completed with 3 tool calls and correct output
	state.mu.Lock()
	res1, ok1 := state.completed["agent-task-3tools"]
	state.mu.Unlock()
	if !ok1 {
		t.Fatalf("Task 1 (agent 3 tool calls) was not marked completed on server")
	}
	if !strings.Contains(res1["content"].(string), "E2E Agent Analysis Finished") {
		t.Errorf("Task 1 content unexpected: %v", res1["content"])
	}
	if res1["tool_calls_executed"].(float64) != 3 && res1["tool_calls_executed"] != 3 {
		t.Errorf("Task 1 tool_calls_executed want 3, got: %v", res1["tool_calls_executed"])
	}

	// Verify Task 2: failed due to max iterations limit
	state.mu.Lock()
	err2, ok2 := state.failed["agent-task-max-iter"]
	state.mu.Unlock()
	if !ok2 {
		t.Fatalf("Task 2 (max iterations) was not marked failed on server")
	}
	if !strings.Contains(err2, "maximum iterations limit exceeded") {
		t.Errorf("Task 2 error expected to mention max iterations limit, got: %s", err2)
	}

	// Verify Task 3: completed with graceful recovery from division by zero
	state.mu.Lock()
	res3, ok3 := state.completed["agent-task-error-recovery"]
	state.mu.Unlock()
	if !ok3 {
		t.Fatalf("Task 3 (invalid tool response) was not marked completed on server")
	}
	if !strings.Contains(res3["content"].(string), "Gracefully recovered") {
		t.Errorf("Task 3 content unexpected: %v", res3["content"])
	}

	// Verify Task 4: approved via API and completed
	if !approvalDelivered.Load() {
		t.Fatalf("approval was not delivered to Task 4")
	}
	state.mu.Lock()
	t4Status := state.tasks["approval-gate-deploy"].Status
	apprQueries := state.approvalCalls["approval-gate-deploy"]
	state.mu.Unlock()
	if t4Status != model.TaskStatusSucceeded {
		t.Errorf("Task 4 status want SUCCEEDED, got: %s", t4Status)
	}
	if apprQueries < 2 {
		t.Errorf("Task 4 expected to be queried at least twice while waiting for approval, got: %d", apprQueries)
	}

	// 5. Clean shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer shutdownCancel()
	if err := w.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("worker shutdown failed: %v", err)
	}
}
