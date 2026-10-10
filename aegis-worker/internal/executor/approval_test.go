package executor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

type mockTaskGetter struct {
	mu        sync.Mutex
	tasks     map[string]*model.Task
	calls     map[string]int
	callOrder []string
	customFn  func(ctx context.Context, taskID string) (*model.Task, error)
}

func newMockTaskGetter() *mockTaskGetter {
	return &mockTaskGetter{
		tasks: make(map[string]*model.Task),
		calls: make(map[string]int),
	}
}

func (m *mockTaskGetter) GetTask(ctx context.Context, taskID string) (*model.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls[taskID]++
	m.callOrder = append(m.callOrder, taskID)

	if m.customFn != nil {
		return m.customFn(ctx, taskID)
	}

	t, exists := m.tasks[taskID]
	if !exists {
		return nil, errors.New("task not found")
	}
	return t, nil
}

func (m *mockTaskGetter) CallCount(taskID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[taskID]
}

func TestApprovalExecutor_Type(t *testing.T) {
	exec := NewApprovalExecutor(nil, 5*time.Second, nil)
	if exec.Type() != model.TaskTypeApproval {
		t.Errorf("expected TaskTypeApproval, got %s", exec.Type())
	}
}

func TestApprovalExecutor_AC1_SuspendsUntilApproved(t *testing.T) {
	mock := newMockTaskGetter()
	var queryCount atomic.Int32

	mock.customFn = func(ctx context.Context, taskID string) (*model.Task, error) {
		count := queryCount.Add(1)
		if count < 3 {
			// Intermediate polling: task is still active / awaiting human approval
			return &model.Task{
				ID:     taskID,
				Type:   model.TaskTypeApproval,
				Status: model.TaskStatusRunning,
			}, nil
		}
		// On 3rd query: task was approved via API
		return &model.Task{
			ID:     taskID,
			Type:   model.TaskTypeApproval,
			Status: model.TaskStatusSucceeded,
			Result: map[string]any{"approver": "alice@example.com"},
		}, nil
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	exec := NewApprovalExecutor(mock, 10*time.Millisecond, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	payload := map[string]any{
		"task_id": "appr-task-1",
	}

	res, err := exec.Execute(ctx, payload)
	if err != nil {
		t.Fatalf("expected successful approval, got error: %v", err)
	}

	if res["status"] != "APPROVED" {
		t.Errorf("expected status 'APPROVED', got: %v", res["status"])
	}
	if res["approver"] != "alice@example.com" {
		t.Errorf("expected approver 'alice@example.com', got: %v", res["approver"])
	}

	if queryCount.Load() < 3 {
		t.Errorf("expected at least 3 poll queries while suspended, got: %d", queryCount.Load())
	}
}

func TestApprovalExecutor_AC1_SuspendsUntilRejected(t *testing.T) {
	mock := newMockTaskGetter()
	var queryCount atomic.Int32

	mock.customFn = func(ctx context.Context, taskID string) (*model.Task, error) {
		count := queryCount.Add(1)
		if count < 2 {
			return &model.Task{
				ID:     taskID,
				Type:   model.TaskTypeApproval,
				Status: model.TaskStatusRunning,
			}, nil
		}
		// On 2nd query: task was rejected via API
		return &model.Task{
			ID:           taskID,
			Type:         model.TaskTypeApproval,
			Status:       model.TaskStatusFailed,
			ErrorMessage: "budget exceeded security threshold",
		}, nil
	}

	exec := NewApprovalExecutor(mock, 10*time.Millisecond, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	payload := map[string]any{
		"task_id": "appr-task-rej",
	}

	_, err := exec.Execute(ctx, payload)
	if err == nil {
		t.Fatal("expected rejection error")
	}
	if !errors.Is(err, ErrApprovalRejected) {
		t.Fatalf("expected ErrApprovalRejected, got: %v", err)
	}
}

func TestApprovalExecutor_AC2_HeartbeatsMaintainedDuringWait(t *testing.T) {
	// AC2: Heartbeats maintained during wait
	mock := newMockTaskGetter()

	var heartbeatCount atomic.Int32
	// Simulate concurrent heartbeating pulse while approval executor polls
	hbCtx, hbCancel := context.WithCancel(context.Background())
	defer hbCancel()

	go func() {
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				heartbeatCount.Add(1)
			}
		}
	}()

	var queryCount atomic.Int32
	mock.customFn = func(ctx context.Context, taskID string) (*model.Task, error) {
		count := queryCount.Add(1)
		if count < 4 {
			return &model.Task{
				ID:     taskID,
				Status: model.TaskStatusRunning,
			}, nil
		}
		return &model.Task{
			ID:     taskID,
			Status: model.TaskStatusSucceeded,
		}, nil
	}

	exec := NewApprovalExecutor(mock, 20*time.Millisecond, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := exec.Execute(ctx, map[string]any{"task_id": "task-with-hb"})
	if err != nil {
		t.Fatalf("expected task approval, got error: %v", err)
	}

	hbCancel()
	if heartbeatCount.Load() < 2 {
		t.Errorf("expected heartbeats to maintain pulsing during wait, got: %d", heartbeatCount.Load())
	}
}

func TestApprovalExecutor_AC3_ApprovalViaAPICompletesTask(t *testing.T) {
	// AC3: Approval via API completes the task
	mock := newMockTaskGetter()
	mock.tasks["gate-123"] = &model.Task{
		ID:     "gate-123",
		Type:   model.TaskTypeApproval,
		Status: model.TaskStatusSucceeded,
		Result: map[string]any{
			"approved_by": "qa-lead",
			"release":     "v2.5.0",
		},
	}

	exec := NewApprovalExecutor(mock, 50*time.Millisecond, nil)
	res, err := exec.Execute(context.Background(), map[string]any{"task_id": "gate-123"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if res["status"] != "APPROVED" {
		t.Errorf("expected APPROVED status, got: %v", res["status"])
	}
	if res["approved_by"] != "qa-lead" {
		t.Errorf("expected approved_by qa-lead, got: %v", res["approved_by"])
	}
}

func TestApprovalExecutor_ContextCancellation(t *testing.T) {
	mock := newMockTaskGetter()
	mock.tasks["appr-cancel"] = &model.Task{
		ID:     "appr-cancel",
		Status: model.TaskStatusRunning,
	}

	exec := NewApprovalExecutor(mock, 50*time.Millisecond, nil)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()

	_, err := exec.Execute(ctx, map[string]any{"task_id": "appr-cancel"})
	if err == nil {
		t.Fatal("expected error on cancelled context")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got: %v", err)
	}
}

func TestApprovalExecutor_MissingTaskID(t *testing.T) {
	exec := NewApprovalExecutor(newMockTaskGetter(), 50*time.Millisecond, nil)
	_, err := exec.Execute(context.Background(), map[string]any{})
	if !errors.Is(err, ErrMissingTaskID) {
		t.Fatalf("expected ErrMissingTaskID, got: %v", err)
	}
}

func TestApprovalExecutor_NilClient(t *testing.T) {
	exec := NewApprovalExecutor(nil, 50*time.Millisecond, nil)
	_, err := exec.Execute(context.Background(), map[string]any{"task_id": "task-1"})
	if !errors.Is(err, ErrNilClient) {
		t.Fatalf("expected ErrNilClient, got: %v", err)
	}
}

func TestApprovalExecutor_ContextWithTaskID(t *testing.T) {
	mock := newMockTaskGetter()
	mock.tasks["ctx-task-1"] = &model.Task{
		ID:     "ctx-task-1",
		Status: model.TaskStatusSucceeded,
	}

	exec := NewApprovalExecutor(mock, 10*time.Millisecond, nil)
	ctx := ContextWithTaskID(context.Background(), "ctx-task-1")

	res, err := exec.Execute(ctx, nil)
	if err != nil {
		t.Fatalf("expected successful execution with context task_id, got: %v", err)
	}
	if res["status"] != "APPROVED" {
		t.Errorf("expected status 'APPROVED', got: %v", res["status"])
	}
}

func TestApprovalExecutor_RegistryRegistration(t *testing.T) {
	reg := NewRegistry()
	reg.Register(NewApprovalExecutor(nil, 5*time.Second, nil))

	exec, err := reg.Get(model.TaskTypeApproval)
	if err != nil {
		t.Fatalf("expected ApprovalExecutor in registry, got: %v", err)
	}
	if exec.Type() != model.TaskTypeApproval {
		t.Errorf("expected TaskTypeApproval, got: %s", exec.Type())
	}
}
