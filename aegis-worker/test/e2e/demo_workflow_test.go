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
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
	"github.com/omgond7/AEGIS/aegis-worker/internal/config"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
	"github.com/omgond7/AEGIS/aegis-worker/internal/worker"
	"github.com/omgond7/AEGIS/aegis-worker/internal/workflow"
)

// mockDagServer simulates the AEGIS Server workflow DAG engine for end-to-end demo execution.
type mockDagServer struct {
	mu           sync.Mutex
	workflows    map[string]*client.WorkflowResponse
	tasks        map[string]*model.Task
	taskDeps     map[string][]string // taskID -> list of taskIDs it depends on
	taskNameMap  map[string]string   // taskName -> taskID
	taskQueue    []*model.Task
	completedMap map[string]map[string]any
	heartbeats   map[string]int
}

func newMockDagServer() *mockDagServer {
	return &mockDagServer{
		workflows:    make(map[string]*client.WorkflowResponse),
		tasks:        make(map[string]*model.Task),
		taskDeps:     make(map[string][]string),
		taskNameMap:  make(map[string]string),
		completedMap: make(map[string]map[string]any),
		heartbeats:   make(map[string]int),
	}
}

func startMockDagServer(t *testing.T, s *mockDagServer) *httptest.Server {
	t.Helper()

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path

		// 1. Worker registration: POST /api/v1/workers/register
		if r.Method == http.MethodPost && path == "/api/v1/workers/register" {
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			wID := fmt.Sprintf("worker-%d", time.Now().UnixNano())
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(model.Worker{
				ID:             wID,
				Name:           req["name"].(string),
				MaxConcurrency: int(req["max_concurrency"].(float64)),
				Status:         string(model.WorkerStatusActive),
			})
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

		// 4. Create workflow: POST /api/v1/workflows
		if r.Method == http.MethodPost && path == "/api/v1/workflows" {
			var req client.CreateWorkflowRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			s.mu.Lock()
			wfID := fmt.Sprintf("wf-%d", time.Now().UnixNano())
			wfResp := &client.WorkflowResponse{
				ID:         wfID,
				Name:       req.Name,
				Status:     "PENDING",
				TotalTasks: len(req.Tasks),
			}
			s.workflows[wfID] = wfResp

			createdTasks := make([]client.WorkflowTaskResponse, 0, len(req.Tasks))
			for i, tReq := range req.Tasks {
				taskID := fmt.Sprintf("task-%s-%d", tReq.Name, i+1)
				s.taskNameMap[tReq.Name] = taskID

				modelTask := &model.Task{
					ID:             taskID,
					WorkflowID:     wfID,
					Name:           tReq.Name,
					Type:           model.TaskType(tReq.Type),
					Status:         model.TaskStatusPending,
					Payload:        tReq.Payload,
					TimeoutSeconds: 3600,
				}
				s.tasks[taskID] = modelTask

				createdTasks = append(createdTasks, client.WorkflowTaskResponse{
					ID:         taskID,
					WorkflowID: wfID,
					Name:       tReq.Name,
					Type:       tReq.Type,
					Status:     "PENDING",
					Payload:    tReq.Payload,
					DependsOn:  tReq.DependsOn,
				})
			}

			// Map dependencies using resolved task IDs
			for _, tReq := range req.Tasks {
				taskID := s.taskNameMap[tReq.Name]
				for _, depName := range tReq.DependsOn {
					depID := s.taskNameMap[depName]
					s.taskDeps[taskID] = append(s.taskDeps[taskID], depID)
				}
			}
			s.mu.Unlock()

			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(client.WorkflowDetailResponse{
				Workflow: *wfResp,
				Tasks:    createdTasks,
			})
			return
		}

		// 5. Start workflow: POST /api/v1/workflows/{id}/start
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/workflows/") && strings.HasSuffix(path, "/start") {
			parts := strings.Split(path, "/")
			wfID := parts[4]
			s.mu.Lock()
			if wf, ok := s.workflows[wfID]; ok {
				wf.Status = "RUNNING"
			}
			// Enqueue root tasks (no dependencies)
			for taskID, task := range s.tasks {
				if task.WorkflowID == wfID && len(s.taskDeps[taskID]) == 0 {
					task.Status = model.TaskStatusQueued
					s.taskQueue = append(s.taskQueue, task)
				}
			}
			s.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}

		// 6. Get workflow detail: GET /api/v1/workflows/{id}
		if r.Method == http.MethodGet && strings.HasPrefix(path, "/api/v1/workflows/") {
			parts := strings.Split(path, "/")
			wfID := parts[4]
			s.mu.Lock()
			wf, ok := s.workflows[wfID]
			if !ok {
				s.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				return
			}
			var tasks []client.WorkflowTaskResponse
			for _, t := range s.tasks {
				if t.WorkflowID == wfID {
					tasks = append(tasks, client.WorkflowTaskResponse{
						ID:         t.ID,
						WorkflowID: t.WorkflowID,
						Name:       t.Name,
						Type:       string(t.Type),
						Status:     string(t.Status),
						Result:     t.Result,
					})
				}
			}
			s.mu.Unlock()

			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(client.WorkflowDetailResponse{
				Workflow: *wf,
				Tasks:    tasks,
			})
			return
		}

		// 7. Claim task: POST /api/v1/tasks/claim
		if r.Method == http.MethodPost && path == "/api/v1/tasks/claim" {
			s.mu.Lock()
			defer s.mu.Unlock()
			if len(s.taskQueue) == 0 {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			task := s.taskQueue[0]
			s.taskQueue = s.taskQueue[1:]
			task.Status = model.TaskStatusLeased
			task.LeaseID = fmt.Sprintf("lease-%d", time.Now().UnixNano())
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(task)
			return
		}

		// 8. Start task: POST /api/v1/tasks/{id}/start
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/start") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			s.mu.Lock()
			if t, ok := s.tasks[taskID]; ok {
				t.Status = model.TaskStatusRunning
			}
			s.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}

		// 9. Task heartbeat: POST /api/v1/tasks/{id}/heartbeat
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/heartbeat") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			s.mu.Lock()
			s.heartbeats[taskID]++
			s.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"cancelled": false})
			return
		}

		// 10. Complete task: POST /api/v1/tasks/{id}/complete
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/complete") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			resMap, _ := req["result"].(map[string]any)

			s.mu.Lock()
			s.markTaskCompleted(taskID, resMap)
			s.mu.Unlock()

			w.WriteHeader(http.StatusOK)
			return
		}

		// 11. Approve task: POST /api/v1/tasks/{id}/approve
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/approve") {
			parts := strings.Split(path, "/")
			taskID := parts[4]

			s.mu.Lock()
			s.markTaskCompleted(taskID, map[string]any{
				"approved_by": "qa-director@aegis.internal",
				"decision":    "APPROVED_FOR_PUBLICATION",
			})
			s.mu.Unlock()

			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "SUCCEEDED"})
			return
		}

		// 12. Get task: GET /api/v1/tasks/{id}
		if r.Method == http.MethodGet && strings.HasPrefix(path, "/api/v1/tasks/") {
			parts := strings.Split(path, "/")
			taskID := parts[4]
			s.mu.Lock()
			task, ok := s.tasks[taskID]
			s.mu.Unlock()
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

// markTaskCompleted transitions a task to SUCCEEDED and unlocks downstream ready dependencies.
func (s *mockDagServer) markTaskCompleted(taskID string, result map[string]any) {
	task, ok := s.tasks[taskID]
	if !ok {
		return
	}
	task.Status = model.TaskStatusSucceeded
	task.Result = result
	s.completedMap[taskID] = result

	// Evaluate downstream tasks whose dependencies are now all SUCCEEDED
	wfID := task.WorkflowID
	allTasksComplete := true

	for downID, downTask := range s.tasks {
		if downTask.WorkflowID != wfID {
			continue
		}
		if downTask.Status != model.TaskStatusSucceeded {
			allTasksComplete = false
		}
		if downTask.Status == model.TaskStatusPending {
			// Check if all dependencies are SUCCEEDED
			deps := s.taskDeps[downID]
			ready := true
			for _, depID := range deps {
				if depTask, exists := s.tasks[depID]; !exists || depTask.Status != model.TaskStatusSucceeded {
					ready = false
					break
				}
			}
			if ready {
				downTask.Status = model.TaskStatusQueued
				s.taskQueue = append(s.taskQueue, downTask)
			}
		}
	}

	if allTasksComplete {
		if wf, exists := s.workflows[wfID]; exists {
			wf.Status = "COMPLETED"
		}
	}
}

// TestDemoWorkflow_EndToEndExecution verifies the complete 4-task Agent Demo Workflow:
// 1. Task 1: Standard task (extract data)
// 2. Task 2: Agent task (analyze data using mock LLM with tool calls)
// 3. Task 3: Approval task (human reviews analysis)
// 4. Task 4: Standard task (publish results)
//
// Acceptance Criteria: Demo workflow runs end-to-end with visible agent execution.
func TestDemoWorkflow_EndToEndExecution(t *testing.T) {
	dagServer := newMockDagServer()
	server := startMockDagServer(t, dagServer)
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	apiClient := client.NewServerClient(server.URL, logger)

	ctx := context.Background()

	// Step 1: Submit the canonical 4-task Agent Demo Workflow
	req := workflow.NewAgentDemoWorkflowRequest("q4-financial-demo-workflow")
	wfDetail, err := apiClient.CreateWorkflow(ctx, req)
	if err != nil {
		t.Fatalf("failed to create agent demo workflow: %v", err)
	}

	workflowID := wfDetail.Workflow.ID
	if workflowID == "" {
		t.Fatalf("created workflow returned empty ID")
	}
	t.Logf("Created demo workflow %s with %d tasks", workflowID, len(wfDetail.Tasks))

	// Step 2: Start the workflow -> root task (extract-data) is enqueued
	if err := apiClient.StartWorkflow(ctx, workflowID); err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}

	// Step 3: Configure and launch the AEGIS Go worker
	cfg := &config.Config{
		ServerURL:         server.URL,
		WorkerName:        "agent-demo-worker",
		MaxConcurrency:    3,
		PollInterval:      15 * time.Millisecond,
		HeartbeatInterval: 25 * time.Millisecond,
		TaskTypes:         "STANDARD,AGENT,APPROVAL",
		ShutdownTimeout:   3 * time.Second,
	}

	w := worker.NewWorker(cfg, logger)

	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// Step 4: Background watcher that simulates human approval when Task 3 (human-approval) is active
	go func() {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			dagServer.mu.Lock()
			apprTaskID := dagServer.taskNameMap[workflow.TaskHumanApproval]
			var isWaiting bool
			if apprTaskID != "" {
				if t, ok := dagServer.tasks[apprTaskID]; ok {
					isWaiting = (t.Status == model.TaskStatusRunning || t.Status == model.TaskStatusLeased)
				}
			}
			dagServer.mu.Unlock()

			if isWaiting {
				// Simulate human review and approve via API
				time.Sleep(40 * time.Millisecond)
				_, _ = apiClient.ApproveTask(context.Background(), apprTaskID)
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()

	// Step 5: Wait for all 4 tasks and the entire workflow to reach COMPLETED
	deadline := time.Now().Add(6 * time.Second)
	var finalDetail *client.WorkflowDetailResponse

	for time.Now().Before(deadline) {
		detail, err := apiClient.GetWorkflow(ctx, workflowID)
		if err == nil && detail.Workflow.Status == "COMPLETED" {
			finalDetail = detail
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	if finalDetail == nil {
		dagServer.mu.Lock()
		for id, task := range dagServer.tasks {
			t.Logf("Task %s (%s): status=%s", task.Name, id, task.Status)
		}
		dagServer.mu.Unlock()
		t.Fatalf("demo workflow did not reach COMPLETED status within deadline")
	}

	// Step 6: Verify Acceptance Criteria — end-to-end execution with visible agent execution
	t.Logf("Demo Workflow %s reached COMPLETED successfully!", workflowID)

	taskStatuses := make(map[string]string)
	for _, tsk := range finalDetail.Tasks {
		taskStatuses[tsk.Name] = tsk.Status
	}

	// Verify all 4 tasks succeeded
	if taskStatuses[workflow.TaskExtractData] != "SUCCEEDED" {
		t.Errorf("Task 1 (%s) expected SUCCEEDED, got %s", workflow.TaskExtractData, taskStatuses[workflow.TaskExtractData])
	}
	if taskStatuses[workflow.TaskAnalyzeData] != "SUCCEEDED" {
		t.Errorf("Task 2 (%s) expected SUCCEEDED, got %s", workflow.TaskAnalyzeData, taskStatuses[workflow.TaskAnalyzeData])
	}
	if taskStatuses[workflow.TaskHumanApproval] != "SUCCEEDED" {
		t.Errorf("Task 3 (%s) expected SUCCEEDED, got %s", workflow.TaskHumanApproval, taskStatuses[workflow.TaskHumanApproval])
	}
	if taskStatuses[workflow.TaskPublishReport] != "SUCCEEDED" {
		t.Errorf("Task 4 (%s) expected SUCCEEDED, got %s", workflow.TaskPublishReport, taskStatuses[workflow.TaskPublishReport])
	}

	// Verify Task 2 produced visible agent analysis output
	dagServer.mu.Lock()
	agentTaskID := dagServer.taskNameMap[workflow.TaskAnalyzeData]
	agentResult := dagServer.completedMap[agentTaskID]
	dagServer.mu.Unlock()

	agentContent, err := workflow.ExtractAgentAnalysisResult(agentResult)
	if err != nil {
		t.Fatalf("failed to extract visible agent analysis output: %v", err)
	}

	t.Logf("Visible Agent Execution Result:\n%s", agentContent)

	expectedAnalysisPhrase := "Analysis Complete: Total sales is 950 across North, South, and West regions"
	if !strings.Contains(agentContent, expectedAnalysisPhrase) {
		t.Errorf("agent analysis result missing expected synthesis phrase, got:\n%s", agentContent)
	}

	// Step 7: Clean worker shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutdownCancel()
	if err := w.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("worker shutdown failed: %v", err)
	}
}
