package executor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

type mockExecutor struct {
	taskType model.TaskType
	execute  func(ctx context.Context, payload map[string]any) (map[string]any, error)
}

func (m *mockExecutor) Type() model.TaskType {
	return m.taskType
}

func (m *mockExecutor) Execute(ctx context.Context, payload map[string]any) (map[string]any, error) {
	if m.execute != nil {
		return m.execute(ctx, payload)
	}
	return map[string]any{"mock": true}, nil
}

func TestRegistry_RegisterAndGet(t *testing.T) {
	reg := NewRegistry()

	mock := &mockExecutor{taskType: model.TaskTypeStandard}
	reg.Register(mock)

	exec, err := reg.Get(model.TaskTypeStandard)
	if err != nil {
		t.Fatalf("expected executor, got error: %v", err)
	}
	if exec != mock {
		t.Fatalf("expected retrieved executor to match registered instance")
	}

	types := reg.RegisteredTypes()
	if len(types) != 1 || types[0] != model.TaskTypeStandard {
		t.Fatalf("unexpected registered types: %v", types)
	}
}

func TestRegistry_NotFound(t *testing.T) {
	reg := NewRegistry()

	_, err := reg.Get(model.TaskTypeAgent)
	if !errors.Is(err, ErrExecutorNotFound) {
		t.Fatalf("expected ErrExecutorNotFound, got %v", err)
	}
}

func TestRegistry_ConcurrentAccess(t *testing.T) {
	reg := NewRegistry()
	var wg sync.WaitGroup

	for i := 0; i < 20; i++ {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			tt := model.TaskType(string(rune('A' + idx%5)))
			reg.Register(&mockExecutor{taskType: tt})
		}(i)

		go func(idx int) {
			defer wg.Done()
			tt := model.TaskType(string(rune('A' + idx%5)))
			_, _ = reg.Get(tt)
		}(i)
	}

	wg.Wait()
}

func TestStandardExecutor_Default(t *testing.T) {
	exec := NewStandardExecutor()
	if exec.Type() != model.TaskTypeStandard {
		t.Fatalf("expected STANDARD, got %s", exec.Type())
	}

	res, err := exec.Execute(context.Background(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res["status"] != "completed" {
		t.Fatalf("expected status completed, got %v", res["status"])
	}
	if res["executed_at"] == nil || res["executed_at"] == "" {
		t.Fatalf("expected non-empty executed_at timestamp")
	}
}

func TestStandardExecutor_SleepMs(t *testing.T) {
	exec := NewStandardExecutor()

	start := time.Now()
	res, err := exec.Execute(context.Background(), map[string]any{"sleep_ms": 60})
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if elapsed < 50*time.Millisecond {
		t.Fatalf("expected sleep of at least 50ms, elapsed %v", elapsed)
	}
	if res["status"] != "completed" {
		t.Fatalf("expected status completed, got %v", res["status"])
	}
}

func TestStandardExecutor_FailBoolean(t *testing.T) {
	exec := NewStandardExecutor()

	res, err := exec.Execute(context.Background(), map[string]any{"fail": true})
	if err == nil {
		t.Fatal("expected error when fail: true, got nil")
	}
	if res != nil {
		t.Fatalf("expected nil result on error, got %v", res)
	}
}

func TestStandardExecutor_FailCustomMessage(t *testing.T) {
	exec := NewStandardExecutor()

	_, err := exec.Execute(context.Background(), map[string]any{"fail": "database connection dropped"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if err.Error() != "task execution failed: database connection dropped" {
		t.Fatalf("unexpected error message: %v", err)
	}
}

func TestStandardExecutor_CustomResult(t *testing.T) {
	exec := NewStandardExecutor()

	expectedResult := map[string]any{"output": "processed", "records": 42}
	res, err := exec.Execute(context.Background(), map[string]any{"result": expectedResult})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res["output"] != "processed" || res["records"] != 42 {
		t.Fatalf("expected custom result, got %v", res)
	}
}

func TestStandardExecutor_ContextCancellation(t *testing.T) {
	exec := NewStandardExecutor()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	start := time.Now()
	res, err := exec.Execute(ctx, map[string]any{"sleep_ms": 2000})
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	if res != nil {
		t.Fatalf("expected nil result on cancellation, got %v", res)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("cancellation took too long: %v", elapsed)
	}
}
