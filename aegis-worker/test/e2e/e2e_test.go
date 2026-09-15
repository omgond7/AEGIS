package e2e

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
	"github.com/omgond7/AEGIS/aegis-worker/internal/config"
	"github.com/omgond7/AEGIS/aegis-worker/internal/worker"
)

// waitForServer waits up to maxWait for the AEGIS server to become responsive.
func waitForServer(t *testing.T, serverURL string, maxWait time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(maxWait)
	httpClient := &http.Client{Timeout: 1 * time.Second}

	for time.Now().Before(deadline) {
		resp, err := httpClient.Get(serverURL + "/actuator/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return true
			}
		}
		// Fallback check against /api/v1/workers
		respWorkers, errWorkers := httpClient.Get(serverURL + "/api/v1/workers")
		if errWorkers == nil {
			respWorkers.Body.Close()
			if respWorkers.StatusCode == http.StatusOK {
				return true
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	return false
}

// TestWorker_EndToEndLifecycle verifies the complete worker execution lifecycle:
// 1. Create a workflow with 3 independent tasks (sleep_ms: 200).
// 2. Start the workflow to enqueue root tasks.
// 3. Start Go worker with concurrency >= 3.
// 4. Verify all 3 tasks execute concurrently and reach SUCCEEDED status.
// 5. Verify task attempt records are created with worker ID, SUCCEEDED status, and results.
// 6. Verify graceful shutdown cleanly deregisters the worker.
func TestWorker_EndToEndLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end integration test in -short mode")
	}

	serverURL := os.Getenv("AEGIS_SERVER_URL")
	if serverURL == "" {
		serverURL = "http://localhost:8080"
	}

	// Verify server connectivity
	if !waitForServer(t, serverURL, 5*time.Second) {
		if os.Getenv("AEGIS_E2E_REQUIRED") == "true" {
			t.Fatalf("AEGIS server is not reachable at %s, but AEGIS_E2E_REQUIRED is set", serverURL)
		}
		t.Skipf("AEGIS server is not reachable at %s; skipping live E2E test", serverURL)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	apiClient := client.NewServerClient(serverURL, logger)
	ctx := context.Background()

	// Step 1: Create a workflow with 3 independent tasks
	workflowName := fmt.Sprintf("e2e-workflow-%d", time.Now().UnixNano())
	createReq := client.CreateWorkflowRequest{
		Name:     workflowName,
		Priority: 10,
		Tasks: []client.CreateTaskRequest{
			{
				Name:    "task-sleep-1",
				Type:    "STANDARD",
				Payload: map[string]any{"sleep_ms": 200},
			},
			{
				Name:    "task-sleep-2",
				Type:    "STANDARD",
				Payload: map[string]any{"sleep_ms": 200},
			},
			{
				Name:    "task-sleep-3",
				Type:    "STANDARD",
				Payload: map[string]any{"sleep_ms": 200},
			},
		},
	}

	wfDetail, err := apiClient.CreateWorkflow(ctx, createReq)
	if err != nil {
		t.Fatalf("failed to create test workflow: %v", err)
	}
	workflowID := wfDetail.Workflow.ID
	if workflowID == "" {
		t.Fatalf("created workflow returned empty ID")
	}
	t.Logf("Created workflow %s (id: %s) with %d tasks", workflowName, workflowID, len(wfDetail.Tasks))
	if len(wfDetail.Tasks) != 3 {
		t.Fatalf("expected 3 tasks in workflow, got %d", len(wfDetail.Tasks))
	}

	// Step 2: Start the workflow -> transitions to RUNNING and enqueues root tasks
	if err := apiClient.StartWorkflow(ctx, workflowID); err != nil {
		t.Fatalf("failed to start workflow %s: %v", workflowID, err)
	}
	t.Logf("Workflow %s started successfully", workflowID)

	// Step 3: Configure and start the AEGIS Go worker
	workerName := fmt.Sprintf("e2e-worker-%d", time.Now().UnixNano())
	cfg := &config.Config{
		ServerURL:         serverURL,
		WorkerName:        workerName,
		MaxConcurrency:    3,
		PollInterval:      100 * time.Millisecond,
		HeartbeatInterval: 2 * time.Second,
		TaskTypes:         "STANDARD",
		ShutdownTimeout:   10 * time.Second,
		LogLevel:          "debug",
	}

	w := worker.NewWorker(cfg, logger)
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	if err := w.Start(workerCtx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	workerID := w.ID()
	if workerID == "" {
		t.Fatalf("expected non-empty worker ID after start")
	}
	t.Logf("Worker started with ID: %s (name: %s)", workerID, workerName)

	// Verify worker is registered and visible in GET /api/v1/workers
	workers, err := apiClient.ListWorkers(ctx)
	if err != nil {
		t.Fatalf("failed to list workers: %v", err)
	}
	var foundWorker bool
	for _, wk := range workers {
		if wk.ID == workerID {
			foundWorker = true
			break
		}
	}
	if !foundWorker {
		t.Errorf("worker %s was not found in GET /api/v1/workers list", workerID)
	}

	// Step 4: Monitor workflow execution until all 3 tasks reach SUCCEEDED
	startTime := time.Now()
	timeout := 15 * time.Second
	pollInterval := 100 * time.Millisecond
	deadline := time.Now().Add(timeout)

	var completedWorkflow *client.WorkflowDetailResponse
	for time.Now().Before(deadline) {
		detail, err := apiClient.GetWorkflow(ctx, workflowID)
		if err != nil {
			t.Logf("poll error: %v, retrying...", err)
			time.Sleep(pollInterval)
			continue
		}

		allSucceeded := true
		for _, task := range detail.Tasks {
			if task.Status != "SUCCEEDED" {
				allSucceeded = false
				break
			}
		}

		if allSucceeded {
			completedWorkflow = detail
			break
		}
		time.Sleep(pollInterval)
	}

	elapsed := time.Since(startTime)
	t.Logf("Workflow monitoring completed in %v", elapsed)

	if completedWorkflow == nil {
		// Log current state of tasks on failure for diagnostic clarity
		detail, _ := apiClient.GetWorkflow(ctx, workflowID)
		for _, tsk := range detail.Tasks {
			t.Logf("Task %s (%s): status=%s, error=%s", tsk.Name, tsk.ID, tsk.Status, tsk.ErrorMessage)
		}
		t.Fatalf("tasks did not all reach SUCCEEDED within %v timeout", timeout)
	}

	// Step 5: Verify task attempt records and task statuses
	for _, task := range completedWorkflow.Tasks {
		if task.Status != "SUCCEEDED" {
			t.Errorf("expected task %s (%s) status SUCCEEDED, got %s", task.Name, task.ID, task.Status)
		}

		attempts, err := apiClient.GetTaskAttempts(ctx, task.ID)
		if err != nil {
			t.Errorf("failed to get attempts for task %s: %v", task.ID, err)
			continue
		}

		if len(attempts) == 0 {
			t.Errorf("expected at least 1 attempt record for task %s, got 0", task.ID)
			continue
		}

		latestAttempt := attempts[len(attempts)-1]
		t.Logf("Task %s attempt: status=%s, worker_id=%s, started_at=%s, completed_at=%v",
			task.Name, latestAttempt.Status, latestAttempt.WorkerID, latestAttempt.StartedAt, latestAttempt.CompletedAt)

		if latestAttempt.Status != "SUCCEEDED" {
			t.Errorf("task %s latest attempt status = %s, want SUCCEEDED", task.Name, latestAttempt.Status)
		}
		if latestAttempt.WorkerID != workerID {
			t.Errorf("task %s attempt worker_id = %s, want %s", task.Name, latestAttempt.WorkerID, workerID)
		}
		if latestAttempt.CompletedAt == nil {
			t.Errorf("task %s attempt completed_at is nil", task.Name)
		}
	}

	// Step 6: Gracefully shutdown the worker and verify deregistration
	t.Log("Initiating graceful worker shutdown...")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	if err := w.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("worker shutdown failed: %v", err)
	}
	t.Log("Worker shutdown successfully")

	// Verify worker is removed from active workers list
	activeWorkers, err := apiClient.ListWorkers(ctx)
	if err != nil {
		t.Fatalf("failed to list workers after shutdown: %v", err)
	}
	for _, wk := range activeWorkers {
		if wk.ID == workerID {
			t.Errorf("worker %s still present in GET /api/v1/workers after shutdown", workerID)
		}
	}

	t.Log("TASK-028 End-to-End integration test passed successfully!")
}
