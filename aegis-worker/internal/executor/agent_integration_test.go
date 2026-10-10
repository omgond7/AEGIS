package executor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/agent"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

// TestAgentIntegration_Procedure1_ThreeToolCallsReturnsAnswer implements TASK-064 Procedure 1:
// Agent with mock LLM makes 3 tool calls in sequence, then returns the final answer.
func TestAgentIntegration_Procedure1_ThreeToolCallsReturnsAnswer(t *testing.T) {
	// Turn 1: calculate 10 + 20
	resp1 := agent.CompletionResponse{
		Content: "Step 1: Calculating 10 + 20",
		ToolCalls: []agent.ToolCall{
			{Name: "calculate", Args: map[string]any{"expression": "10 + 20"}},
		},
	}
	// Turn 2: echo banner
	resp2 := agent.CompletionResponse{
		Content: "Step 2: Echoing verification banner",
		ToolCalls: []agent.ToolCall{
			{Name: "echo", Args: map[string]any{"message": "AEGIS Agent Verified"}},
		},
	}
	// Turn 3: calculate 30 * 2
	resp3 := agent.CompletionResponse{
		Content: "Step 3: Calculating 30 * 2",
		ToolCalls: []agent.ToolCall{
			{Name: "calculate", Args: map[string]any{"expression": "30 * 2"}},
		},
	}
	// Turn 4: Final answer
	resp4 := agent.CompletionResponse{
		Content: "Completed workflow with results: 30, AEGIS Agent Verified, and 60.",
	}

	mockLLM := agent.NewMockLLMClient(resp1, resp2, resp3, resp4)
	tools := agent.NewDefaultToolRegistry()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	exec := NewAgentExecutor(mockLLM, tools, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	payload := map[string]any{
		"prompt":         "Run 3 steps: add, echo, multiply",
		"max_iterations": 10,
	}

	res, err := exec.Execute(ctx, payload)
	if err != nil {
		t.Fatalf("unexpected execution error: %v", err)
	}

	// Assert final content
	expectedContent := "Completed workflow with results: 30, AEGIS Agent Verified, and 60."
	if res["content"] != expectedContent {
		t.Errorf("expected final content %q, got %q", expectedContent, res["content"])
	}

	// Assert iterations & tool executions
	if res["iterations"] != 4 {
		t.Errorf("expected 4 iterations, got %v", res["iterations"])
	}
	if res["tool_calls_executed"] != 3 {
		t.Errorf("expected exactly 3 tool calls executed, got %v", res["tool_calls_executed"])
	}
	if res["status"] != "completed" {
		t.Errorf("expected status 'completed', got %v", res["status"])
	}

	// Assert message history includes all 3 tool results
	messages, ok := res["messages"].([]agent.Message)
	if !ok {
		t.Fatalf("expected messages slice in output, got %T", res["messages"])
	}

	toolCount := 0
	for _, m := range messages {
		if m.Role == agent.RoleTool {
			toolCount++
		}
	}
	if toolCount != 3 {
		t.Errorf("expected 3 RoleTool messages in history, got %d", toolCount)
	}
}

// TestAgentIntegration_Procedure2_ExceedsMaxIterationsFails implements TASK-064 Procedure 2:
// Agent exceeds max iterations limit and terminates with failure.
func TestAgentIntegration_Procedure2_ExceedsMaxIterationsFails(t *testing.T) {
	// Infinite loop of tool calls
	infiniteResp := agent.CompletionResponse{
		Content: "Need to call tool again...",
		ToolCalls: []agent.ToolCall{
			{Name: "echo", Args: map[string]any{"message": "repeating"}},
		},
	}

	mockLLM := agent.NewMockLLMClient()
	mockLLM.SetFallback(infiniteResp)

	tools := agent.NewDefaultToolRegistry()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	exec := NewAgentExecutor(mockLLM, tools, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	payload := map[string]any{
		"prompt":         "Loop endlessly",
		"max_iterations": 3,
	}

	_, err := exec.Execute(ctx, payload)
	if err == nil {
		t.Fatal("expected execution to fail when exceeding max iterations")
	}

	if !errors.Is(err, agent.ErrMaxIterationsExceeded) {
		t.Fatalf("expected ErrMaxIterationsExceeded, got: %v", err)
	}

	if mockLLM.CallCount() != 3 {
		t.Errorf("expected exactly 3 calls before halting, got %d", mockLLM.CallCount())
	}
}

// TestAgentIntegration_Procedure3_InvalidToolResponseContinuesGracefully implements TASK-064 Procedure 3:
// Agent handles invalid/erroneous tool response (e.g. division by zero, empty output, or unknown tool)
// and continues gracefully to deliver the final answer.
func TestAgentIntegration_Procedure3_InvalidToolResponseContinuesGracefully(t *testing.T) {
	// Turn 1: Model requests division by zero in calculate
	resp1 := agent.CompletionResponse{
		Content: "Attempting division: 10 / 0",
		ToolCalls: []agent.ToolCall{
			{Name: "calculate", Args: map[string]any{"expression": "10 / 0"}},
		},
	}
	// Turn 2: Model receives division-by-zero error, recovers, and explains safely
	resp2 := agent.CompletionResponse{
		Content: "Division by zero was rejected. Result is undefined, but execution handled safely.",
	}

	mockLLM := agent.NewMockLLMClient(resp1, resp2)
	tools := agent.NewDefaultToolRegistry()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	exec := NewAgentExecutor(mockLLM, tools, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	payload := map[string]any{
		"prompt": "Divide 10 by 0",
	}

	res, err := exec.Execute(ctx, payload)
	if err != nil {
		t.Fatalf("expected agent to continue gracefully, got error: %v", err)
	}

	if res["status"] != "completed" {
		t.Errorf("expected status 'completed', got: %v", res["status"])
	}
	if !strings.Contains(res["content"].(string), "Division by zero was rejected") {
		t.Errorf("unexpected content: %v", res["content"])
	}
	if res["iterations"] != 2 {
		t.Errorf("expected 2 iterations, got %v", res["iterations"])
	}
}

// TestAgentIntegration_Procedure4_ApprovalTaskApprovedCompletes implements TASK-064 Procedure 4:
// Approval task suspends while pending, then completes when approved via API.
func TestAgentIntegration_Procedure4_ApprovalTaskApprovedCompletes(t *testing.T) {
	mock := newMockTaskGetter()
	var queryCount atomic.Int32

	mock.customFn = func(ctx context.Context, taskID string) (*model.Task, error) {
		count := queryCount.Add(1)
		if count < 3 {
			// First 2 queries: task is pending human approval
			return &model.Task{
				ID:     taskID,
				Type:   model.TaskTypeApproval,
				Status: model.TaskStatusRunning,
			}, nil
		}
		// 3rd query: task was approved via API
		return &model.Task{
			ID:     taskID,
			Type:   model.TaskTypeApproval,
			Status: model.TaskStatusSucceeded,
			Result: map[string]any{
				"approved_by": "lead-engineer",
				"decision":    "PROCEED_DEPLOYMENT",
			},
		}, nil
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	exec := NewApprovalExecutor(mock, 10*time.Millisecond, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	payload := map[string]any{
		"task_id": "approval-gate-task-42",
	}

	res, err := exec.Execute(ctx, payload)
	if err != nil {
		t.Fatalf("expected approval task to complete, got error: %v", err)
	}

	if res["status"] != "APPROVED" {
		t.Errorf("expected status 'APPROVED', got: %v", res["status"])
	}
	if res["approved_by"] != "lead-engineer" {
		t.Errorf("expected approved_by 'lead-engineer', got: %v", res["approved_by"])
	}
	if res["decision"] != "PROCEED_DEPLOYMENT" {
		t.Errorf("expected decision 'PROCEED_DEPLOYMENT', got: %v", res["decision"])
	}
	if queryCount.Load() < 3 {
		t.Errorf("expected at least 3 polls before approval, got: %d", queryCount.Load())
	}
}

// TestAgentIntegration_EdgeCases verifies edge case handling:
// - Rejection terminates approval task with error
// - Token budget exhaustion halts agent execution
// - Panic in tool is caught and recovered gracefully
func TestAgentIntegration_EdgeCases(t *testing.T) {
	t.Run("ApprovalTaskRejectedFails", func(t *testing.T) {
		mock := newMockTaskGetter()
		mock.tasks["rej-gate"] = &model.Task{
			ID:           "rej-gate",
			Type:         model.TaskTypeApproval,
			Status:       model.TaskStatusFailed,
			ErrorMessage: "security audit failed",
		}

		exec := NewApprovalExecutor(mock, 10*time.Millisecond, nil)
		_, err := exec.Execute(context.Background(), map[string]any{"task_id": "rej-gate"})
		if err == nil {
			t.Fatal("expected rejection error")
		}
		if !errors.Is(err, ErrApprovalRejected) {
			t.Errorf("expected ErrApprovalRejected, got: %v", err)
		}
	})

	t.Run("TokenBudgetExhaustionHalts", func(t *testing.T) {
		resp := agent.CompletionResponse{
			ToolCalls: []agent.ToolCall{
				{Name: "echo", Args: map[string]any{"message": "budget-test"}},
			},
			Usage: agent.TokenUsage{
				TotalTokens: 60,
			},
		}

		mockLLM := agent.NewMockLLMClient()
		mockLLM.SetFallback(resp)

		exec := NewAgentExecutor(mockLLM, agent.NewDefaultToolRegistry(), nil)
		payload := map[string]any{
			"prompt":       "Budget check",
			"token_budget": 100, // 1st iteration: 60, 2nd iteration: 120 > 100
		}

		_, err := exec.Execute(context.Background(), payload)
		if err == nil {
			t.Fatal("expected ErrTokenBudgetExceeded")
		}
		if !errors.Is(err, agent.ErrTokenBudgetExceeded) {
			t.Errorf("expected ErrTokenBudgetExceeded, got: %v", err)
		}
	})

	t.Run("ToolPanicRecovery", func(t *testing.T) {
		tools := agent.NewToolRegistry()
		tools.RegisterWithDef(
			agent.ToolDef{Name: "faulty_sensor", Description: "Throws panic"},
			func(ctx context.Context, args map[string]any) (map[string]any, error) {
				panic("hardware disconnected")
			},
		)

		resp1 := agent.CompletionResponse{
			ToolCalls: []agent.ToolCall{
				{Name: "faulty_sensor", Args: map[string]any{}},
			},
		}
		resp2 := agent.CompletionResponse{
			Content: "Sensor failed with panic; fallback system engaged.",
		}

		mockLLM := agent.NewMockLLMClient(resp1, resp2)
		exec := NewAgentExecutor(mockLLM, tools, nil)

		res, err := exec.Execute(context.Background(), map[string]any{"prompt": "Read sensor"})
		if err != nil {
			t.Fatalf("expected graceful recovery from tool panic, got: %v", err)
		}
		if res["status"] != "completed" {
			t.Errorf("expected completed status, got: %v", res["status"])
		}
	})
}
