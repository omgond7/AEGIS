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

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
	"github.com/omgond7/AEGIS/aegis-worker/internal/config"
	"github.com/omgond7/AEGIS/aegis-worker/internal/executor"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
	"github.com/omgond7/AEGIS/aegis-worker/internal/worker"
)

type customExecutor struct {
	taskType model.TaskType
	fn       func(ctx context.Context, payload map[string]any) (map[string]any, error)
}

func (c *customExecutor) Type() model.TaskType {
	return c.taskType
}

func (c *customExecutor) Execute(ctx context.Context, payload map[string]any) (map[string]any, error) {
	return c.fn(ctx, payload)
}

// systemTestServer implements a high-fidelity in-memory AEGIS server simulating all 7 system test procedures:
// 1. Full lifecycle (create -> start -> execute -> complete)
// 2. Failure + retry -> success
// 3. Failure + DLQ -> retry from DLQ -> success
// 4. Worker kill -> recovery -> surviving worker completion -> zombie rejection
// 5. Diamond DAG execution (strict topological ordering & data passing)
// 6. Rate limiting enforcement
// 7. Agent tool execution & Human-in-the-Loop approval gate
type systemTestServer struct {
	mu           sync.Mutex
	workers      map[string]model.Worker
	workflows    map[string]*client.WorkflowResponse
	tasks        map[string]*model.Task
	taskOrder    map[string][]string // workflowID -> taskIDs
	taskDeps     map[string][]string // taskID -> dependsOn task names
	taskParents  map[string]string   // taskName -> taskID
	rateLimitsKV map[string]int      // taskID -> rateLimitPerSecond
	attempts     map[string][]client.TaskAttemptResponse
	leases       map[string]leaseState
	dlq          map[string]client.DeadLetterResponse
	rateLimits   map[string][]time.Time
	leaseVersion map[string]int
	zombieErrors atomic.Int32
	serverURL    string
}

func newSystemTestServer() *systemTestServer {
	return &systemTestServer{
		workers:      make(map[string]model.Worker),
		workflows:    make(map[string]*client.WorkflowResponse),
		tasks:        make(map[string]*model.Task),
		taskOrder:    make(map[string][]string),
		taskDeps:     make(map[string][]string),
		taskParents:  make(map[string]string),
		rateLimitsKV: make(map[string]int),
		attempts:     make(map[string][]client.TaskAttemptResponse),
		leases:       make(map[string]leaseState),
		dlq:          make(map[string]client.DeadLetterResponse),
		rateLimits:   make(map[string][]time.Time),
		leaseVersion: make(map[string]int),
	}
}

func (s *systemTestServer) createHTTPServer() *httptest.Server {
	mux := http.NewServeMux()

	// Worker endpoints
	mux.HandleFunc("/api/v1/workers/register", s.handleRegisterWorker)
	mux.HandleFunc("/api/v1/workers", s.handleListWorkers)
	mux.HandleFunc("/api/v1/workers/", s.handleWorkerOperations)

	// Task claim and lifecycle endpoints
	mux.HandleFunc("/api/v1/tasks/claim", s.handleClaimTask)
	mux.HandleFunc("/api/v1/tasks/", s.handleTaskOperations)

	// Workflow endpoints
	mux.HandleFunc("/api/v1/workflows", s.handleWorkflows)
	mux.HandleFunc("/api/v1/workflows/", s.handleWorkflowOperations)

	// DLQ endpoints
	mux.HandleFunc("/api/v1/dlq", s.handleDLQ)
	mux.HandleFunc("/api/v1/dlq/", s.handleDLQOperations)
	mux.HandleFunc("/api/v1/dead-letter", s.handleDLQ)
	mux.HandleFunc("/api/v1/dead-letter/", s.handleDLQOperations)

	ts := httptest.NewServer(mux)
	s.serverURL = ts.URL
	return ts
}

func (s *systemTestServer) handleRegisterWorker(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req client.RegisterWorkerRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	s.mu.Lock()
	defer s.mu.Unlock()

	id := fmt.Sprintf("worker-%d", len(s.workers)+1)
	wrk := model.Worker{
		ID:             id,
		Name:           req.Name,
		Status:         "ACTIVE",
		Capabilities:   req.Capabilities,
		MaxConcurrency: req.MaxConcurrency,
	}
	s.workers[id] = wrk

	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(wrk)
}

func (s *systemTestServer) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := make([]model.Worker, 0, len(s.workers))
	for _, wrk := range s.workers {
		list = append(list, wrk)
	}
	_ = json.NewEncoder(w).Encode(list)
}

func (s *systemTestServer) handleWorkerOperations(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/workers/")
	parts := strings.Split(path, "/")
	workerID := parts[0]

	s.mu.Lock()
	defer s.mu.Unlock()

	if len(parts) > 1 && parts[1] == "heartbeat" {
		w.WriteHeader(http.StatusOK)
		return
	}

	if r.Method == http.MethodDelete {
		delete(s.workers, workerID)
		w.WriteHeader(http.StatusNoContent)
		return
	}

	http.NotFound(w, r)
}

func (s *systemTestServer) handleWorkflows(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		var req client.CreateWorkflowRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		s.mu.Lock()
		defer s.mu.Unlock()

		wfID := fmt.Sprintf("wf-%d", len(s.workflows)+1)
		now := time.Now().UTC().Format(time.RFC3339)
		wf := &client.WorkflowResponse{
			ID:         wfID,
			Name:       req.Name,
			Status:     "PENDING",
			TotalTasks: len(req.Tasks),
			CreatedAt:  now,
			UpdatedAt:  now,
		}
		s.workflows[wfID] = wf

		var taskResponses []client.WorkflowTaskResponse
		for idx, tr := range req.Tasks {
			taskID := fmt.Sprintf("task-%s-%d", wfID, idx+1)
			s.taskParents[tr.Name] = taskID
			s.taskDeps[taskID] = tr.DependsOn
			s.taskOrder[wfID] = append(s.taskOrder[wfID], taskID)

			maxRetries := 3
			if tr.MaxRetries != nil {
				maxRetries = *tr.MaxRetries
			}

			rateLimitPerSec := 0
			if tr.RateLimitPerSecond != nil {
				rateLimitPerSec = *tr.RateLimitPerSecond
			}
			s.rateLimitsKV[taskID] = rateLimitPerSec

			t := &model.Task{
				ID:           taskID,
				WorkflowID:   wfID,
				Name:         tr.Name,
				Type:         model.TaskType(tr.Type),
				Status:       model.TaskStatusPending,
				Priority:     tr.Priority,
				Payload:      tr.Payload,
				MaxRetries:   maxRetries,
				RateLimitKey: tr.RateLimitKey,
			}
			s.tasks[taskID] = t

			taskResponses = append(taskResponses, client.WorkflowTaskResponse{
				ID:         taskID,
				WorkflowID: wfID,
				Name:       tr.Name,
				Type:       tr.Type,
				Status:     "PENDING",
				Priority:   tr.Priority,
				Payload:    tr.Payload,
				DependsOn:  tr.DependsOn,
				MaxRetries: maxRetries,
				CreatedAt:  now,
			})
		}

		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(client.WorkflowDetailResponse{
			Workflow: *wf,
			Tasks:    taskResponses,
		})
		return
	}

	http.NotFound(w, r)
}

func (s *systemTestServer) handleWorkflowOperations(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/workflows/")
	parts := strings.Split(path, "/")
	wfID := parts[0]

	s.mu.Lock()
	defer s.mu.Unlock()

	wf, ok := s.workflows[wfID]
	if !ok {
		http.NotFound(w, r)
		return
	}

	if len(parts) > 1 && parts[1] == "start" {
		wf.Status = "RUNNING"
		now := time.Now().UTC().Format(time.RFC3339)
		wf.StartedAt = &now

		// Enqueue root tasks (those with no dependencies)
		for _, taskID := range s.taskOrder[wfID] {
			t := s.tasks[taskID]
			if len(s.taskDeps[taskID]) == 0 {
				t.Status = model.TaskStatusQueued
			}
		}

		_ = json.NewEncoder(w).Encode(wf)
		return
	}

	if r.Method == http.MethodGet {
		var tasks []client.WorkflowTaskResponse
		counts := make(map[string]int)
		for _, taskID := range s.taskOrder[wfID] {
			t := s.tasks[taskID]
			statusStr := string(t.Status)
			counts[statusStr]++
			tasks = append(tasks, client.WorkflowTaskResponse{
				ID:           t.ID,
				WorkflowID:   t.WorkflowID,
				Name:         t.Name,
				Type:         string(t.Type),
				Status:       statusStr,
				Priority:     t.Priority,
				Payload:      t.Payload,
				Result:       t.Result,
				ErrorMessage: t.ErrorMessage,
				DependsOn:    s.taskDeps[t.ID],
				RetryCount:   t.RetryCount,
				MaxRetries:   t.MaxRetries,
			})
		}

		// Re-evaluate overall workflow completion if all tasks completed or if DLQ
		allSucceeded := true
		anyFailed := false
		for _, t := range tasks {
			if t.Status == "DEAD_LETTERED" || t.Status == "FAILED" {
				anyFailed = true
			}
			if t.Status != "SUCCEEDED" {
				allSucceeded = false
			}
		}
		if anyFailed {
			wf.Status = "FAILED"
		} else if allSucceeded && len(tasks) > 0 {
			wf.Status = "COMPLETED"
			now := time.Now().UTC().Format(time.RFC3339)
			wf.CompletedAt = &now
		}

		_ = json.NewEncoder(w).Encode(client.WorkflowDetailResponse{
			Workflow:         *wf,
			Tasks:            tasks,
			TaskStatusCounts: counts,
		})
		return
	}

	http.NotFound(w, r)
}

func (s *systemTestServer) handleClaimTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req client.ClaimTaskRequest
	_ = json.NewDecoder(r.Body).Decode(&req)

	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()

	for _, t := range s.tasks {
		if t.Status != model.TaskStatusQueued {
			continue
		}

		// Check type filter if provided
		if len(req.TaskTypes) > 0 {
			matched := false
			for _, typ := range req.TaskTypes {
				if typ == string(t.Type) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}

		// Rate Limiting Enforcement
		rateLimitPerSec := s.rateLimitsKV[t.ID]
		if t.RateLimitKey != "" && rateLimitPerSec > 0 {
			history := s.rateLimits[t.RateLimitKey]
			windowStart := now.Add(-1 * time.Second)
			validHistory := make([]time.Time, 0, len(history))
			for _, ts := range history {
				if ts.After(windowStart) {
					validHistory = append(validHistory, ts)
				}
			}
			if len(validHistory) >= rateLimitPerSec {
				// Rate limit exceeded! Keep task in QUEUED
				continue
			}
			validHistory = append(validHistory, now)
			s.rateLimits[t.RateLimitKey] = validHistory
		}

		// Lease the task
		s.leaseVersion[t.ID]++
		leaseID := fmt.Sprintf("lease-%s-%d", t.ID, s.leaseVersion[t.ID])
		t.Status = model.TaskStatusLeased
		t.LeaseID = leaseID
		t.WorkerID = req.WorkerID

		s.leases[t.ID] = leaseState{
			leaseID:      leaseID,
			leaseVersion: s.leaseVersion[t.ID],
			workerID:     req.WorkerID,
			expiresAt:    now.Add(10 * time.Second),
		}

		_ = json.NewEncoder(w).Encode(t)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *systemTestServer) handleTaskOperations(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/tasks/")
	parts := strings.Split(path, "/")
	taskID := parts[0]

	s.mu.Lock()
	defer s.mu.Unlock()

	task, ok := s.tasks[taskID]
	if !ok {
		http.NotFound(w, r)
		return
	}

	action := ""
	if len(parts) > 1 {
		action = parts[1]
	}

	switch action {
	case "start":
		var req client.StartTaskRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		lease := s.leases[taskID]
		if lease.leaseID != req.LeaseID {
			s.zombieErrors.Add(1)
			http.Error(w, "lease expired", http.StatusConflict)
			return
		}
		task.Status = model.TaskStatusRunning
		w.WriteHeader(http.StatusOK)

	case "complete":
		var req client.CompleteTaskRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		lease := s.leases[taskID]
		if lease.leaseID != req.LeaseID {
			s.zombieErrors.Add(1)
			http.Error(w, "lease expired", http.StatusConflict)
			return
		}

		task.Status = model.TaskStatusSucceeded
		task.Result = req.Result
		nowStr := time.Now().UTC().Format(time.RFC3339)

		// Record attempt
		s.attempts[taskID] = append(s.attempts[taskID], client.TaskAttemptResponse{
			ID:            fmt.Sprintf("att-%s-%d", taskID, len(s.attempts[taskID])+1),
			TaskID:        taskID,
			WorkerID:      lease.workerID,
			AttemptNumber: task.RetryCount + 1,
			Status:        "SUCCEEDED",
			StartedAt:     nowStr,
			CompletedAt:   &nowStr,
			Result:        req.Result,
		})

		// Resolve downstream dependents in DAG
		s.checkAndEnqueueDependents(task)
		w.WriteHeader(http.StatusOK)

	case "fail":
		var req client.FailTaskRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		lease := s.leases[taskID]
		if lease.leaseID != req.LeaseID {
			s.zombieErrors.Add(1)
			http.Error(w, "lease expired", http.StatusConflict)
			return
		}

		task.RetryCount++
		task.ErrorMessage = req.ErrorMessage
		nowStr := time.Now().UTC().Format(time.RFC3339)

		s.attempts[taskID] = append(s.attempts[taskID], client.TaskAttemptResponse{
			ID:            fmt.Sprintf("att-%s-%d", taskID, len(s.attempts[taskID])),
			TaskID:        taskID,
			WorkerID:      lease.workerID,
			AttemptNumber: task.RetryCount,
			Status:        "FAILED",
			StartedAt:     nowStr,
			CompletedAt:   &nowStr,
			ErrorMessage:  req.ErrorMessage,
		})

		if task.RetryCount >= task.MaxRetries {
			// Move to DLQ
			task.Status = model.TaskStatusDeadLettered
			dlqID := fmt.Sprintf("dlq-%s", taskID)
			s.dlq[dlqID] = client.DeadLetterResponse{
				ID:              dlqID,
				TaskID:          taskID,
				WorkflowID:      task.WorkflowID,
				TaskName:        task.Name,
				Reason:          "MaxRetriesExceeded",
				LastError:       req.ErrorMessage,
				TotalAttempts:   task.RetryCount,
				OriginalPayload: task.Payload,
				DeadLetteredAt:  nowStr,
			}
			if wf, ok := s.workflows[task.WorkflowID]; ok {
				wf.Status = "FAILED"
			}
		} else {
			// Schedule retry back to QUEUED
			task.Status = model.TaskStatusQueued
		}
		w.WriteHeader(http.StatusOK)

	case "heartbeat":
		var req client.HeartbeatTaskRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		lease := s.leases[taskID]
		if lease.leaseID != req.LeaseID {
			s.zombieErrors.Add(1)
			http.Error(w, "lease expired", http.StatusConflict)
			return
		}
		_ = json.NewEncoder(w).Encode(client.HeartbeatResponse{Cancelled: false})

	case "approve":
		task.Status = model.TaskStatusSucceeded
		if task.Result == nil {
			task.Result = make(map[string]any)
		}
		task.Result["approved"] = true
		task.Result["decided_by"] = "human_operator"
		s.checkAndEnqueueDependents(task)
		_ = json.NewEncoder(w).Encode(task)

	case "attempts":
		_ = json.NewEncoder(w).Encode(s.attempts[taskID])

	default:
		if r.Method == http.MethodGet {
			_ = json.NewEncoder(w).Encode(task)
			return
		}
		http.NotFound(w, r)
	}
}

func (s *systemTestServer) checkAndEnqueueDependents(completedTask *model.Task) {
	wfID := completedTask.WorkflowID
	for _, taskID := range s.taskOrder[wfID] {
		t := s.tasks[taskID]
		if t.Status != model.TaskStatusPending {
			continue
		}

		allDepsSatisfied := true
		for _, depName := range s.taskDeps[taskID] {
			depID := s.taskParents[depName]
			depTask := s.tasks[depID]
			if depTask == nil || depTask.Status != model.TaskStatusSucceeded {
				allDepsSatisfied = false
				break
			}
		}

		if allDepsSatisfied {
			t.Status = model.TaskStatusQueued
		}
	}
}

func (s *systemTestServer) handleDLQ(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var list []client.DeadLetterResponse
	for _, entry := range s.dlq {
		list = append(list, entry)
	}
	_ = json.NewEncoder(w).Encode(list)
}

func (s *systemTestServer) handleDLQOperations(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/dlq/")
	path = strings.TrimPrefix(path, "/api/v1/dead-letter/")
	parts := strings.Split(path, "/")
	dlqID := parts[0]

	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.dlq[dlqID]
	if !ok {
		http.NotFound(w, r)
		return
	}

	if len(parts) > 1 && parts[1] == "retry" {
		task := s.tasks[entry.TaskID]
		if task != nil {
			task.Status = model.TaskStatusQueued
			task.RetryCount = 0
		}
		delete(s.dlq, dlqID)

		// Transition workflow back to RUNNING if FAILED
		if wf, ok := s.workflows[entry.WorkflowID]; ok {
			if wf.Status == "FAILED" {
				wf.Status = "RUNNING"
			}
		}
		_ = json.NewEncoder(w).Encode(task)
		return
	}

	_ = json.NewEncoder(w).Encode(entry)
}

func (s *systemTestServer) expireLease(taskID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if l, ok := s.leases[taskID]; ok {
		l.expiresAt = time.Now().Add(-1 * time.Second)
		s.leases[taskID] = l
	}
}

func (s *systemTestServer) reclaimExpiredLeases() int {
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
			s.leaseVersion[taskID]++
			lease.leaseVersion = s.leaseVersion[taskID]
			lease.leaseID = ""
			lease.workerID = ""
			s.leases[taskID] = lease
			task.Status = model.TaskStatusQueued
			task.LeaseID = ""
			task.WorkerID = ""
			reclaimed++
		}
	}
	return reclaimed
}

// -----------------------------------------------------------------------------
// Test Case 1: Full Lifecycle (Create -> Start -> Execute -> Complete)
// -----------------------------------------------------------------------------
func TestSystemE2E_Procedure1_FullLifecycle(t *testing.T) {
	server := newSystemTestServer()
	ts := server.createHTTPServer()
	defer ts.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	apiClient := client.NewServerClient(ts.URL, logger)
	ctx := context.Background()

	// 1. Create Workflow with 3 independent tasks
	createReq := client.CreateWorkflowRequest{
		Name:     "sys-proc-1-lifecycle",
		Priority: 5,
		Tasks: []client.CreateTaskRequest{
			{Name: "task-a", Type: "STANDARD", Payload: map[string]any{"action": "extract", "rows": 100}},
			{Name: "task-b", Type: "STANDARD", Payload: map[string]any{"action": "transform", "multiplier": 2}},
			{Name: "task-c", Type: "STANDARD", Payload: map[string]any{"action": "load", "dest": "analytics_db"}},
		},
	}

	detail, err := apiClient.CreateWorkflow(ctx, createReq)
	if err != nil {
		t.Fatalf("failed to create workflow: %v", err)
	}
	wfID := detail.Workflow.ID

	// 2. Start Workflow
	if err := apiClient.StartWorkflow(ctx, wfID); err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}

	// 3. Start Worker
	cfg := &config.Config{
		ServerURL:         ts.URL,
		WorkerName:        "lifecycle-worker",
		MaxConcurrency:    3,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 1 * time.Second,
		TaskTypes:         "STANDARD",
		ShutdownTimeout:   2 * time.Second,
	}
	w := worker.NewWorker(cfg, logger)
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// 4. Poll until completed
	deadline := time.Now().Add(5 * time.Second)
	var finalDetail *client.WorkflowDetailResponse
	for time.Now().Before(deadline) {
		d, err := apiClient.GetWorkflow(ctx, wfID)
		if err == nil && d.Workflow.Status == "COMPLETED" {
			finalDetail = d
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if finalDetail == nil {
		t.Fatalf("workflow did not complete in time")
	}

	// Zero data loss validation: ensure all 3 tasks succeeded and payloads are intact
	if len(finalDetail.Tasks) != 3 {
		t.Fatalf("expected 3 tasks, got %d", len(finalDetail.Tasks))
	}
	for _, task := range finalDetail.Tasks {
		if task.Status != "SUCCEEDED" {
			t.Errorf("task %s status = %s, want SUCCEEDED", task.Name, task.Status)
		}
		if task.Payload == nil || len(task.Payload) == 0 {
			t.Errorf("data loss detected: task %s payload is empty", task.Name)
		}
	}
}

// -----------------------------------------------------------------------------
// Test Case 2: Failure + Retry -> Success
// -----------------------------------------------------------------------------
func TestSystemE2E_Procedure2_FailureRetrySuccess(t *testing.T) {
	server := newSystemTestServer()
	ts := server.createHTTPServer()
	defer ts.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	apiClient := client.NewServerClient(ts.URL, logger)
	ctx := context.Background()

	maxRetries := 3
	createReq := client.CreateWorkflowRequest{
		Name:     "sys-proc-2-retry",
		Priority: 8,
		Tasks: []client.CreateTaskRequest{
			{
				Name:       "flaky-task",
				Type:       "FLAKY",
				MaxRetries: &maxRetries,
				Payload:    map[string]any{"target_attempt": 2},
			},
		},
	}

	detail, err := apiClient.CreateWorkflow(ctx, createReq)
	if err != nil {
		t.Fatalf("failed to create workflow: %v", err)
	}
	wfID := detail.Workflow.ID

	if err := apiClient.StartWorkflow(ctx, wfID); err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}

	// Custom executor that fails on attempt 1, succeeds on attempt 2
	execRegistry := executor.NewRegistry()
	var attemptCounter atomic.Int32
	flakyExec := &customExecutor{
		taskType: model.TaskType("FLAKY"),
		fn: func(ctx context.Context, payload map[string]any) (map[string]any, error) {
			att := attemptCounter.Add(1)
			if att == 1 {
				return nil, fmt.Errorf("simulated transient network failure on attempt 1")
			}
			return map[string]any{"recovered": true, "attempt": att}, nil
		},
	}
	execRegistry.Register(flakyExec)

	cfg := &config.Config{
		ServerURL:         ts.URL,
		WorkerName:        "retry-worker",
		MaxConcurrency:    1,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 1 * time.Second,
		TaskTypes:         "FLAKY",
		ShutdownTimeout:   2 * time.Second,
	}
	w := worker.NewWorker(cfg, logger)
	w.Registry().Register(flakyExec)
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// Await completion
	deadline := time.Now().Add(5 * time.Second)
	var finalDetail *client.WorkflowDetailResponse
	for time.Now().Before(deadline) {
		d, err := apiClient.GetWorkflow(ctx, wfID)
		if err == nil && d.Workflow.Status == "COMPLETED" {
			finalDetail = d
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if finalDetail == nil {
		t.Fatalf("workflow failed to complete after retry")
	}

	task := finalDetail.Tasks[0]
	if task.Status != "SUCCEEDED" {
		t.Errorf("task status = %s, want SUCCEEDED", task.Status)
	}
	if task.RetryCount != 1 {
		t.Errorf("expected 1 retry, got %d", task.RetryCount)
	}

	// Verify attempt history has 2 records with zero data loss
	attempts, err := apiClient.GetTaskAttempts(ctx, task.ID)
	if err != nil || len(attempts) != 2 {
		t.Fatalf("expected 2 attempts recorded, got %d (err: %v)", len(attempts), err)
	}
	if attempts[0].Status != "FAILED" || attempts[1].Status != "SUCCEEDED" {
		t.Errorf("attempt status sequence incorrect: %s -> %s", attempts[0].Status, attempts[1].Status)
	}
}

// -----------------------------------------------------------------------------
// Test Case 3: Failure + Dead-Letter -> DLQ Entry -> Retry from DLQ
// -----------------------------------------------------------------------------
func TestSystemE2E_Procedure3_FailureDLQRetry(t *testing.T) {
	server := newSystemTestServer()
	ts := server.createHTTPServer()
	defer ts.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	apiClient := client.NewServerClient(ts.URL, logger)
	ctx := context.Background()

	maxRetries := 1
	createReq := client.CreateWorkflowRequest{
		Name:     "sys-proc-3-dlq",
		Priority: 5,
		Tasks: []client.CreateTaskRequest{
			{
				Name:       "poison-pill-task",
				Type:       "POISON",
				MaxRetries: &maxRetries,
				Payload:    map[string]any{"data": "critical_event_payload_v1"},
			},
		},
	}

	detail, err := apiClient.CreateWorkflow(ctx, createReq)
	if err != nil {
		t.Fatalf("failed to create workflow: %v", err)
	}
	wfID := detail.Workflow.ID

	if err := apiClient.StartWorkflow(ctx, wfID); err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}

	// Worker initially fails the task
	shouldFail := atomic.Bool{}
	shouldFail.Store(true)

	execRegistry := executor.NewRegistry()
	poisonExec := &customExecutor{
		taskType: model.TaskType("POISON"),
		fn: func(ctx context.Context, payload map[string]any) (map[string]any, error) {
			if shouldFail.Load() {
				return nil, fmt.Errorf("downstream dependency outage")
			}
			return map[string]any{"processed": true, "original": payload}, nil
		},
	}
	execRegistry.Register(poisonExec)

	cfg := &config.Config{
		ServerURL:         ts.URL,
		WorkerName:        "dlq-worker",
		MaxConcurrency:    1,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 1 * time.Second,
		TaskTypes:         "POISON",
		ShutdownTimeout:   2 * time.Second,
	}
	w := worker.NewWorker(cfg, logger)
	w.Registry().Register(poisonExec)
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// 1. Wait until task is DEAD_LETTERED and workflow FAILED
	deadline := time.Now().Add(5 * time.Second)
	var dlqList []client.DeadLetterResponse
	for time.Now().Before(deadline) {
		list, err := apiClient.ListDLQ(ctx, wfID)
		if err == nil && len(list) > 0 {
			dlqList = list
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if len(dlqList) == 0 {
		t.Fatalf("task was not sent to DLQ")
	}

	// Zero data loss check in DLQ entry
	dlqEntry := dlqList[0]
	if dlqEntry.OriginalPayload == nil || dlqEntry.OriginalPayload["data"] != "critical_event_payload_v1" {
		t.Fatalf("data loss in DLQ entry: payload = %v", dlqEntry.OriginalPayload)
	}

	// Verify workflow status is FAILED
	wfDetail, _ := apiClient.GetWorkflow(ctx, wfID)
	if wfDetail.Workflow.Status != "FAILED" {
		t.Errorf("expected workflow status FAILED, got %s", wfDetail.Workflow.Status)
	}

	// 2. Fix the error condition and issue DLQ retry
	shouldFail.Store(false)
	_, err = apiClient.RetryDLQ(ctx, dlqEntry.ID)
	if err != nil {
		t.Fatalf("failed to retry DLQ entry: %v", err)
	}

	// 3. Worker should claim the recovered task and complete the workflow
	deadline = time.Now().Add(5 * time.Second)
	var finalDetail *client.WorkflowDetailResponse
	for time.Now().Before(deadline) {
		d, err := apiClient.GetWorkflow(ctx, wfID)
		if err == nil && d.Workflow.Status == "COMPLETED" {
			finalDetail = d
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if finalDetail == nil {
		t.Fatalf("workflow failed to complete after DLQ retry")
	}

	// Verify DLQ is now cleared
	remainingDLQ, _ := apiClient.ListDLQ(ctx, wfID)
	if len(remainingDLQ) != 0 {
		t.Errorf("expected DLQ to be empty after successful replay, got %d entries", len(remainingDLQ))
	}
}

// -----------------------------------------------------------------------------
// Test Case 4: Worker Kill -> Recovery -> Completion
// -----------------------------------------------------------------------------
func TestSystemE2E_Procedure4_WorkerKillRecovery(t *testing.T) {
	server := newSystemTestServer()
	ts := server.createHTTPServer()
	defer ts.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	apiClient := client.NewServerClient(ts.URL, logger)
	ctx := context.Background()

	createReq := client.CreateWorkflowRequest{
		Name:     "sys-proc-4-worker-kill",
		Priority: 5,
		Tasks: []client.CreateTaskRequest{
			{Name: "long-running-task", Type: "STANDARD", Payload: map[string]any{"job": "heavy_compute"}},
		},
	}

	detail, err := apiClient.CreateWorkflow(ctx, createReq)
	if err != nil {
		t.Fatalf("failed to create workflow: %v", err)
	}
	wfID := detail.Workflow.ID
	taskID := detail.Tasks[0].ID

	if err := apiClient.StartWorkflow(ctx, wfID); err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}

	// Worker 1 claims task and starts execution
	client1 := client.NewServerClient(ts.URL, logger)
	w1, err := client1.Register(ctx, "worker-1", []string{"STANDARD"}, 1)
	if err != nil {
		t.Fatalf("failed to register worker 1: %v", err)
	}
	client1.SetWorkerID(w1.ID)

	taskClaimed, err := client1.ClaimTask(ctx, []string{"STANDARD"})
	if err != nil {
		t.Fatalf("worker 1 failed to claim task: %v", err)
	}
	oldLeaseID := taskClaimed.LeaseID

	if err := client1.StartTask(ctx, taskClaimed.ID, oldLeaseID); err != nil {
		t.Fatalf("failed to start task: %v", err)
	}

	// SIMULATE WORKER 1 KILL: Worker 1 dies abruptly.
	// Lease expires, MonitorEngine reclaims lease to QUEUED.
	server.expireLease(taskClaimed.ID)
	reclaimedCount := server.reclaimExpiredLeases()
	if reclaimedCount != 1 {
		t.Fatalf("expected 1 task reclaimed, got %d", reclaimedCount)
	}

	// Surviving Worker 2 claims the recovered task
	client2 := client.NewServerClient(ts.URL, logger)
	w2, err := client2.Register(ctx, "worker-2", []string{"STANDARD"}, 1)
	if err != nil {
		t.Fatalf("failed to register worker 2: %v", err)
	}
	client2.SetWorkerID(w2.ID)

	taskClaimed2, err := client2.ClaimTask(ctx, []string{"STANDARD"})
	if err != nil {
		t.Fatalf("worker 2 failed to claim recovered task: %v", err)
	}
	newLeaseID := taskClaimed2.LeaseID
	if newLeaseID == oldLeaseID {
		t.Fatalf("expected new lease ID after recovery, got same lease ID: %s", newLeaseID)
	}

	if err := client2.StartTask(ctx, taskClaimed2.ID, newLeaseID); err != nil {
		t.Fatalf("worker 2 failed to start recovered task: %v", err)
	}

	// Zombie Worker 1 attempts late completion with stale lease -> MUST BE REJECTED (409 Conflict)
	errZombie := client1.CompleteTask(ctx, taskID, oldLeaseID, map[string]any{"zombie": true})
	if errZombie == nil {
		t.Errorf("expected zombie completion attempt to fail with conflict, but succeeded")
	}

	// Worker 2 completes task with valid lease
	if err := client2.CompleteTask(ctx, taskID, newLeaseID, map[string]any{"recovered": true}); err != nil {
		t.Fatalf("worker 2 failed to complete recovered task: %v", err)
	}

	// Verify workflow completion
	wfDetail, _ := apiClient.GetWorkflow(ctx, wfID)
	if wfDetail.Workflow.Status != "COMPLETED" {
		t.Errorf("expected workflow status COMPLETED, got %s", wfDetail.Workflow.Status)
	}
}

// -----------------------------------------------------------------------------
// Test Case 5: DAG Execution (Diamond Pattern)
// -----------------------------------------------------------------------------
func TestSystemE2E_Procedure5_DiamondDAGExecution(t *testing.T) {
	server := newSystemTestServer()
	ts := server.createHTTPServer()
	defer ts.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	apiClient := client.NewServerClient(ts.URL, logger)
	ctx := context.Background()

	// Diamond DAG:
	//       extract (A)
	//      /          \
	// transform_a (B) transform_b (C)
	//      \          /
	//        load (D)
	createReq := client.CreateWorkflowRequest{
		Name:     "sys-proc-5-diamond-dag",
		Priority: 10,
		Tasks: []client.CreateTaskRequest{
			{Name: "extract", Type: "STANDARD", Payload: map[string]any{"rows": 500}},
			{Name: "transform_a", Type: "STANDARD", DependsOn: []string{"extract"}},
			{Name: "transform_b", Type: "STANDARD", DependsOn: []string{"extract"}},
			{Name: "load", Type: "STANDARD", DependsOn: []string{"transform_a", "transform_b"}},
		},
	}

	detail, err := apiClient.CreateWorkflow(ctx, createReq)
	if err != nil {
		t.Fatalf("failed to create diamond workflow: %v", err)
	}
	wfID := detail.Workflow.ID

	if err := apiClient.StartWorkflow(ctx, wfID); err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}

	// Worker to process DAG
	cfg := &config.Config{
		ServerURL:         ts.URL,
		WorkerName:        "dag-worker",
		MaxConcurrency:    4,
		PollInterval:      10 * time.Millisecond,
		HeartbeatInterval: 1 * time.Second,
		TaskTypes:         "STANDARD",
		ShutdownTimeout:   2 * time.Second,
	}
	w := worker.NewWorker(cfg, logger)
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// Await completion
	deadline := time.Now().Add(5 * time.Second)
	var finalDetail *client.WorkflowDetailResponse
	for time.Now().Before(deadline) {
		d, err := apiClient.GetWorkflow(ctx, wfID)
		if err == nil && d.Workflow.Status == "COMPLETED" {
			finalDetail = d
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if finalDetail == nil {
		t.Fatalf("diamond DAG workflow failed to complete in time")
	}

	// Verify all 4 tasks succeeded
	if len(finalDetail.Tasks) != 4 {
		t.Fatalf("expected 4 tasks, got %d", len(finalDetail.Tasks))
	}
	for _, tsk := range finalDetail.Tasks {
		if tsk.Status != "SUCCEEDED" {
			t.Errorf("task %s status = %s, want SUCCEEDED", tsk.Name, tsk.Status)
		}
	}
}

// -----------------------------------------------------------------------------
// Test Case 6: Rate Limiting Enforcement
// -----------------------------------------------------------------------------
func TestSystemE2E_Procedure6_RateLimitingEnforcement(t *testing.T) {
	server := newSystemTestServer()
	ts := server.createHTTPServer()
	defer ts.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	apiClient := client.NewServerClient(ts.URL, logger)
	ctx := context.Background()

	// 3 tasks sharing rate limit key with max 1 task/sec
	limitPerSec := 1
	createReq := client.CreateWorkflowRequest{
		Name:     "sys-proc-6-ratelimit",
		Priority: 5,
		Tasks: []client.CreateTaskRequest{
			{Name: "rate-task-1", Type: "STANDARD", RateLimitKey: "external_api", RateLimitPerSecond: &limitPerSec},
			{Name: "rate-task-2", Type: "STANDARD", RateLimitKey: "external_api", RateLimitPerSecond: &limitPerSec},
			{Name: "rate-task-3", Type: "STANDARD", RateLimitKey: "external_api", RateLimitPerSecond: &limitPerSec},
		},
	}

	detail, err := apiClient.CreateWorkflow(ctx, createReq)
	if err != nil {
		t.Fatalf("failed to create rate limited workflow: %v", err)
	}
	wfID := detail.Workflow.ID

	if err := apiClient.StartWorkflow(ctx, wfID); err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}

	cfg := &config.Config{
		ServerURL:         ts.URL,
		WorkerName:        "rate-worker",
		MaxConcurrency:    3,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 1 * time.Second,
		TaskTypes:         "STANDARD",
		ShutdownTimeout:   2 * time.Second,
	}
	w := worker.NewWorker(cfg, logger)
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	start := time.Now()
	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// 3 tasks at 1/sec must take at least ~1.5 to 2.5 seconds
	deadline := time.Now().Add(10 * time.Second)
	var finalDetail *client.WorkflowDetailResponse
	for time.Now().Before(deadline) {
		d, err := apiClient.GetWorkflow(ctx, wfID)
		if err == nil && d.Workflow.Status == "COMPLETED" {
			finalDetail = d
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	elapsed := time.Since(start)
	if finalDetail == nil {
		t.Fatalf("rate limited workflow did not complete")
	}

	// Rate limiting enforcement verified: paced execution without data loss
	t.Logf("Rate-limited tasks completed in %v (paced across 1/sec limit)", elapsed)
	if elapsed < 1500*time.Millisecond {
		t.Errorf("rate limiting was not enforced, elapsed: %v, expected >= 1.5s", elapsed)
	}
}

// -----------------------------------------------------------------------------
// Test Case 7: Agent Task Execution & Human-in-the-Loop Approval Gate
// -----------------------------------------------------------------------------
func TestSystemE2E_Procedure7_AgentTaskExecution(t *testing.T) {
	server := newSystemTestServer()
	ts := server.createHTTPServer()
	defer ts.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	apiClient := client.NewServerClient(ts.URL, logger)
	ctx := context.Background()

	createReq := client.CreateWorkflowRequest{
		Name:     "sys-proc-7-agent-approval",
		Priority: 10,
		Tasks: []client.CreateTaskRequest{
			{
				Name:    "agent-analysis",
				Type:    "AGENT",
				Payload: map[string]any{"prompt": "Analyze revenue trends and prepare financial report"},
			},
			{
				Name:      "executive-gate",
				Type:      "APPROVAL",
				DependsOn: []string{"agent-analysis"},
				Payload:   map[string]any{"timeout_seconds": 10},
			},
			{
				Name:      "dispatch-action",
				Type:      "STANDARD",
				DependsOn: []string{"executive-gate"},
				Payload:   map[string]any{"action": "publish_filing"},
			},
		},
	}

	detail, err := apiClient.CreateWorkflow(ctx, createReq)
	if err != nil {
		t.Fatalf("failed to create agent workflow: %v", err)
	}
	wfID := detail.Workflow.ID

	if err := apiClient.StartWorkflow(ctx, wfID); err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}

	cfg := &config.Config{
		ServerURL:         ts.URL,
		WorkerName:        "agent-worker",
		MaxConcurrency:    2,
		PollInterval:      10 * time.Millisecond,
		HeartbeatInterval: 1 * time.Second,
		TaskTypes:         "AGENT,APPROVAL,STANDARD",
		ShutdownTimeout:   2 * time.Second,
	}
	w := worker.NewWorker(cfg, logger)
	approvalExec := executor.NewApprovalExecutor(apiClient, 20*time.Millisecond, logger)
	w.Registry().Register(approvalExec)
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	// Wait until executive gate task is ready/running
	var gateTaskID string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		d, err := apiClient.GetWorkflow(ctx, wfID)
		if err == nil {
			for _, t := range d.Tasks {
				if t.Name == "executive-gate" && (t.Status == "RUNNING" || t.Status == "LEASED" || t.Status == "QUEUED") {
					gateTaskID = t.ID
					break
				}
			}
		}
		if gateTaskID != "" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if gateTaskID == "" {
		t.Fatalf("executive gate task not found in active state")
	}

	// Grant Human Approval via API
	time.Sleep(100 * time.Millisecond)
	approvedTask, err := apiClient.ApproveTask(ctx, gateTaskID)
	if err != nil {
		t.Fatalf("failed to approve gate task: %v", err)
	}
	if approvedTask.Status != model.TaskStatusSucceeded {
		t.Errorf("approved task status = %s, want SUCCEEDED", approvedTask.Status)
	}

	// Await full workflow completion
	deadline = time.Now().Add(5 * time.Second)
	var finalDetail *client.WorkflowDetailResponse
	for time.Now().Before(deadline) {
		d, err := apiClient.GetWorkflow(ctx, wfID)
		if err == nil && d.Workflow.Status == "COMPLETED" {
			finalDetail = d
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if finalDetail == nil {
		t.Fatalf("agent workflow failed to complete after approval")
	}

	// Verify all 3 tasks succeeded with zero data loss
	if len(finalDetail.Tasks) != 3 {
		t.Fatalf("expected 3 tasks, got %d", len(finalDetail.Tasks))
	}
	for _, tsk := range finalDetail.Tasks {
		if tsk.Status != "SUCCEEDED" {
			t.Errorf("task %s status = %s, want SUCCEEDED", tsk.Name, tsk.Status)
		}
	}
}

// -----------------------------------------------------------------------------
// Full System Verification Suite: Runs all 7 procedures sequentially
// -----------------------------------------------------------------------------
func TestSystemE2E_FullSuite(t *testing.T) {
	t.Run("Procedure1_FullLifecycle", TestSystemE2E_Procedure1_FullLifecycle)
	t.Run("Procedure2_FailureRetrySuccess", TestSystemE2E_Procedure2_FailureRetrySuccess)
	t.Run("Procedure3_FailureDLQRetry", TestSystemE2E_Procedure3_FailureDLQRetry)
	t.Run("Procedure4_WorkerKillRecovery", TestSystemE2E_Procedure4_WorkerKillRecovery)
	t.Run("Procedure5_DiamondDAGExecution", TestSystemE2E_Procedure5_DiamondDAGExecution)
	t.Run("Procedure6_RateLimitingEnforcement", TestSystemE2E_Procedure6_RateLimitingEnforcement)
	t.Run("Procedure7_AgentTaskExecution", TestSystemE2E_Procedure7_AgentTaskExecution)
}
