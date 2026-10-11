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
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

// mockPartitionServer simulates the AEGIS Server state machine for network partition
// and stale lease rejection testing (TASK-069).
type mockPartitionServer struct {
	mu             sync.Mutex
	tasks          map[string]*model.Task
	activeLeases   map[string]string // taskID -> current leaseID
	leaseVersions  map[string]int    // taskID -> leaseVersion
	completedTasks map[string]bool
	staleAttempts  int
	reclaimedCount int
}

func newMockPartitionServer() *mockPartitionServer {
	return &mockPartitionServer{
		tasks:          make(map[string]*model.Task),
		activeLeases:   make(map[string]string),
		leaseVersions:  make(map[string]int),
		completedTasks: make(map[string]bool),
	}
}

func startMockPartitionServer(t *testing.T, s *mockPartitionServer) *httptest.Server {
	t.Helper()

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		w.Header().Set("Content-Type", "application/json")

		s.mu.Lock()
		defer s.mu.Unlock()

		// 1. Worker registration: POST /api/v1/workers/register
		if r.Method == http.MethodPost && path == "/api/v1/workers/register" {
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			wID := fmt.Sprintf("worker-%d", time.Now().UnixNano())
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(model.Worker{
				ID:             wID,
				Name:           req["name"].(string),
				Status:         "ACTIVE",
				MaxConcurrency: 5,
			})
			return
		}

		// 2. Claim task: POST /api/v1/tasks/claim
		if r.Method == http.MethodPost && path == "/api/v1/tasks/claim" {
			for taskID, tObj := range s.tasks {
				if tObj.Status == model.TaskStatusQueued {
					leaseID := fmt.Sprintf("lease-%d", time.Now().UnixNano())
					s.leaseVersions[taskID]++
					s.activeLeases[taskID] = leaseID

					tObj.Status = model.TaskStatusLeased
					tObj.LeaseID = leaseID
					tObj.LeaseVersion = s.leaseVersions[taskID]

					w.WriteHeader(http.StatusOK)
					_ = json.NewEncoder(w).Encode(tObj)
					return
				}
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}

		// 3. Start task: POST /api/v1/tasks/{id}/start
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/start") {
			taskID := strings.TrimSuffix(strings.TrimPrefix(path, "/api/v1/tasks/"), "/start")
			var req struct {
				LeaseID      string `json:"lease_id"`
				LeaseIdCamel string `json:"leaseId"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			reqLease := req.LeaseID
			if reqLease == "" {
				reqLease = req.LeaseIdCamel
			}

			currentLease := s.activeLeases[taskID]
			if currentLease != reqLease {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"code":    "LEASE_EXPIRED",
					"message": "Task lease has expired or been reclaimed",
				})
				return
			}

			if tObj, ok := s.tasks[taskID]; ok {
				tObj.Status = model.TaskStatusRunning
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(tObj)
			} else {
				w.WriteHeader(http.StatusNotFound)
			}
			return
		}

		// 4. Complete task: POST /api/v1/tasks/{id}/complete
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/api/v1/tasks/") && strings.HasSuffix(path, "/complete") {
			taskID := strings.TrimSuffix(strings.TrimPrefix(path, "/api/v1/tasks/"), "/complete")
			var req struct {
				LeaseID      string         `json:"lease_id"`
				LeaseIdCamel string         `json:"leaseId"`
				Result       map[string]any `json:"result"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			reqLease := req.LeaseID
			if reqLease == "" {
				reqLease = req.LeaseIdCamel
			}

			currentLease := s.activeLeases[taskID]
			// Strict check: if lease doesn't match active lease, reject with 409 Conflict
			if currentLease != reqLease {
				s.staleAttempts++
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"code":    "LEASE_EXPIRED",
					"message": "Stale completion rejected: lease has expired or been superseded",
				})
				return
			}

			if tObj, ok := s.tasks[taskID]; ok {
				tObj.Status = model.TaskStatusSucceeded
				s.completedTasks[taskID] = true
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(tObj)
			} else {
				w.WriteHeader(http.StatusNotFound)
			}
			return
		}

		// Fallback
		w.WriteHeader(http.StatusNotFound)
	})

	return httptest.NewServer(handler)
}

// TestNetworkPartition_StaleCompletionRejected_MockServer verifies TASK-069 procedure:
// 1. Worker claims task (lease_id = X)
// 2. Disconnect worker / partition simulated
// 3. Leases expire, monitor reclaims (lease_version increments, lease_id = Y granted to worker 2)
// 4. Reconnect worker
// 5. Old completion attempt with lease_id = X is rejected with HTTP 409 Conflict (ErrLeaseExpired)
func TestNetworkPartition_StaleCompletionRejected_MockServer(t *testing.T) {
	mockServer := newMockPartitionServer()
	ts := startMockPartitionServer(t, mockServer)
	defer ts.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()

	// Seed task into mock server
	taskID := "task-part-test-01"
	mockServer.tasks[taskID] = &model.Task{
		ID:           taskID,
		Name:         "partition-task-1",
		Status:       model.TaskStatusQueued,
		Type:         "STANDARD",
		LeaseVersion: 0,
	}

	// Step 1: Worker 1 registers and claims task
	worker1Client := client.NewServerClient(ts.URL, logger)
	_, err := worker1Client.Register(ctx, "worker-1", []string{"STANDARD"}, 5)
	if err != nil {
		t.Fatalf("failed to register worker-1: %v", err)
	}

	taskW1, err := worker1Client.ClaimTask(ctx, []string{"STANDARD"})
	if err != nil {
		t.Fatalf("worker-1 failed to claim task: %v", err)
	}
	if taskW1.ID != taskID {
		t.Fatalf("expected task ID %s, got %s", taskID, taskW1.ID)
	}
	if taskW1.LeaseID == "" {
		t.Fatalf("expected lease ID for worker-1, got empty string")
	}
	leaseIDX := taskW1.LeaseID

	err = worker1Client.StartTask(ctx, taskID, leaseIDX)
	if err != nil {
		t.Fatalf("worker-1 failed to start task: %v", err)
	}

	// Step 2 & 3: Simulate network partition & lease expiration / reclamation
	// Heartbeat ceases -> MonitorEngine reclaims task back to QUEUED
	mockServer.mu.Lock()
	mockServer.tasks[taskID].Status = model.TaskStatusQueued
	mockServer.tasks[taskID].LeaseID = ""
	mockServer.activeLeases[taskID] = ""
	mockServer.reclaimedCount++
	mockServer.mu.Unlock()

	// Worker 2 registers and claims reclaimed task (acquires lease_id = Y)
	worker2Client := client.NewServerClient(ts.URL, logger)
	_, err = worker2Client.Register(ctx, "worker-2", []string{"STANDARD"}, 5)
	if err != nil {
		t.Fatalf("failed to register worker-2: %v", err)
	}

	taskW2, err := worker2Client.ClaimTask(ctx, []string{"STANDARD"})
	if err != nil {
		t.Fatalf("worker-2 failed to claim reclaimed task: %v", err)
	}
	if taskW2.LeaseID == "" {
		t.Fatalf("expected lease ID for worker-2, got empty string")
	}
	leaseIDY := taskW2.LeaseID
	if leaseIDY == leaseIDX {
		t.Fatalf("expected new lease ID Y != X, but got identical lease ID: %s", leaseIDY)
	}

	err = worker2Client.StartTask(ctx, taskID, leaseIDY)
	if err != nil {
		t.Fatalf("worker-2 failed to start task: %v", err)
	}

	// Step 4 & 5: Worker 1 re-establishes connectivity and attempts completion with stale lease_id = X
	staleErr := worker1Client.CompleteTask(ctx, taskID, leaseIDX, map[string]any{
		"worker": "worker-1",
		"status": "zombie_result",
	})

	// Assert: Stale completion MUST be rejected with ErrLeaseExpired (HTTP 409 Conflict)
	if staleErr == nil {
		t.Fatalf("expected stale completion to fail with ErrLeaseExpired, but got nil")
	}
	if !errors.Is(staleErr, client.ErrLeaseExpired) {
		t.Fatalf("expected error ErrLeaseExpired, got: %v", staleErr)
	}

	// Verify server recorded stale rejection
	mockServer.mu.Lock()
	if mockServer.staleAttempts != 1 {
		t.Fatalf("expected 1 stale attempt rejected, got %d", mockServer.staleAttempts)
	}
	mockServer.mu.Unlock()

	// Step 6: Worker 2 completes task with active lease_id = Y -> succeeds with 200 OK
	validErr := worker2Client.CompleteTask(ctx, taskID, leaseIDY, map[string]any{
		"worker": "worker-2",
		"status": "valid_result",
	})
	if validErr != nil {
		t.Fatalf("expected worker-2 completion to succeed, got: %v", validErr)
	}

	mockServer.mu.Lock()
	if !mockServer.completedTasks[taskID] {
		t.Fatalf("expected task %s to be successfully completed by worker-2", taskID)
	}
	mockServer.mu.Unlock()
}

// TestNetworkPartition_LiveServer_IfAvailable runs the live cluster end-to-end check
// against a live AEGIS server if reachable.
func TestNetworkPartition_LiveServer_IfAvailable(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in -short mode")
	}

	serverURL := os.Getenv("AEGIS_SERVER_URL")
	if serverURL == "" {
		serverURL = "http://localhost:8080"
	}

	if !waitForServer(t, serverURL, 2*time.Second) {
		if os.Getenv("AEGIS_E2E_REQUIRED") == "true" {
			t.Fatalf("AEGIS server is not reachable at %s, but AEGIS_E2E_REQUIRED is set", serverURL)
		}
		t.Skipf("AEGIS server is not reachable at %s; skipping live partition E2E test", serverURL)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	apiClient := client.NewServerClient(serverURL, logger)
	ctx := context.Background()

	// Create workflow with 1 task
	wfName := fmt.Sprintf("partition-live-wf-%d", time.Now().UnixNano())
	createReq := client.CreateWorkflowRequest{
		Name:     wfName,
		Priority: 10,
		Tasks: []client.CreateTaskRequest{
			{
				Name:    "task-partition-1",
				Type:    "STANDARD",
				Payload: map[string]any{"sleep_ms": 1000},
			},
		},
	}
	wfResp, err := apiClient.CreateWorkflow(ctx, createReq)
	if err != nil {
		t.Fatalf("failed to create workflow: %v", err)
	}

	err = apiClient.StartWorkflow(ctx, wfResp.Workflow.ID)
	if err != nil {
		t.Fatalf("failed to start workflow: %v", err)
	}

	// Register worker 1 and claim
	_, err = apiClient.Register(ctx, fmt.Sprintf("worker-live-1-%d", time.Now().UnixNano()), []string{"STANDARD"}, 5)
	if err != nil {
		t.Fatalf("failed to register worker 1: %v", err)
	}
	defer apiClient.Deregister(ctx)

	tW1, err := apiClient.ClaimTask(ctx, []string{"STANDARD"})
	if err != nil {
		t.Fatalf("worker 1 failed to claim: %v", err)
	}
	leaseX := tW1.LeaseID

	err = apiClient.StartTask(ctx, tW1.ID, leaseX)
	if err != nil {
		t.Fatalf("worker 1 failed to start task: %v", err)
	}

	// Stale complete attempt test with invalid/old lease
	fakeOldLease := "00000000-0000-0000-0000-000000000000"
	staleErr := apiClient.CompleteTask(ctx, tW1.ID, fakeOldLease, map[string]any{"status": "stale"})
	if staleErr == nil || !errors.Is(staleErr, client.ErrLeaseExpired) {
		t.Fatalf("expected ErrLeaseExpired on stale lease, got: %v", staleErr)
	}

	// Valid completion with leaseX
	validErr := apiClient.CompleteTask(ctx, tW1.ID, leaseX, map[string]any{"status": "completed"})
	if validErr != nil {
		t.Fatalf("expected valid completion to succeed, got: %v", validErr)
	}
}
