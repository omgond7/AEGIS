package agent

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestGuardrails_TokenEstimation(t *testing.T) {
	msgs := []Message{
		{Role: RoleSystem, Content: "You are an agent."},
		{Role: RoleUser, Content: "Calculate 2 + 2"},
	}
	resp := CompletionResponse{
		Content: "I will calculate 2 + 2.",
		ToolCalls: []ToolCall{
			{Name: "calculate", Args: map[string]any{"expression": "2 + 2"}},
		},
	}

	tokens := EstimateTokens(msgs, resp)
	if tokens <= 0 {
		t.Fatalf("expected positive token estimate, got %d", tokens)
	}

	// Empty inputs should still return minimal baseline token count of 1
	zeroTokens := EstimateTokens(nil, CompletionResponse{})
	if zeroTokens != 1 {
		t.Errorf("expected 1 baseline token for empty input, got %d", zeroTokens)
	}
}

func TestGuardrails_EmptyToolResponseRejection(t *testing.T) {
	if !IsEmptyToolResult(nil, "") {
		t.Errorf("expected nil to be detected as empty tool result")
	}
	if !IsEmptyToolResult("", "") {
		t.Errorf("expected empty string to be detected as empty tool result")
	}
	if !IsEmptyToolResult("   ", "") {
		t.Errorf("expected whitespace to be detected as empty tool result")
	}
	if !IsEmptyToolResult(map[string]any{}, "null") {
		t.Errorf("expected null JSON output to be detected as empty tool result")
	}
	if !IsEmptyToolResult(map[string]any{}, `""`) {
		t.Errorf("expected empty quoted string to be detected as empty tool result")
	}
	if IsEmptyToolResult(map[string]any{"result": "valid"}, `{"result":"valid"}`) {
		t.Errorf("expected non-empty output not to be detected as empty tool result")
	}
}

func TestGuardrails_ExecuteTool_EmptyToolName(t *testing.T) {
	output, err := ExecuteToolWithGuardrails(
		context.Background(),
		"",
		func(ctx context.Context, args map[string]any) (map[string]any, error) {
			return map[string]any{"ok": true}, nil
		},
		nil,
		1*time.Second,
		true,
		nil,
	)

	if err == nil {
		t.Fatal("expected error on empty tool name")
	}
	if output != "Error: tool name cannot be empty" {
		t.Errorf("expected empty tool name error message, got: %q", output)
	}
}

func TestGuardrails_ExecuteTool_EmptyToolResponseRejected(t *testing.T) {
	emptyTool := func(ctx context.Context, args map[string]any) (map[string]any, error) {
		// Tool returns nil result without error
		return nil, nil
	}

	output, err := ExecuteToolWithGuardrails(
		context.Background(),
		"empty_tool",
		emptyTool,
		nil,
		1*time.Second,
		true,
		nil,
	)

	if !errors.Is(err, ErrEmptyToolResponse) {
		t.Fatalf("expected ErrEmptyToolResponse, got: %v", err)
	}
	if output != "Error: tool returned empty response" {
		t.Errorf("expected rejection message, got: %q", output)
	}
}

func TestGuardrails_ExecuteTool_PanicRecovery(t *testing.T) {
	panickingTool := func(ctx context.Context, args map[string]any) (map[string]any, error) {
		panic("nil pointer dereference inside tool!")
	}

	output, err := ExecuteToolWithGuardrails(
		context.Background(),
		"panicking_tool",
		panickingTool,
		nil,
		1*time.Second,
		true,
		nil,
	)

	if err == nil {
		t.Fatal("expected error from tool panic")
	}
	if !strings.Contains(err.Error(), "tool panicked") {
		t.Errorf("expected error to mention tool panicked, got: %v", err)
	}
	if !strings.Contains(output, "Tool error: tool panicked") {
		t.Errorf("expected output to contain panic description for LLM, got: %q", output)
	}
}

func TestGuardrails_ExecuteTool_TimeoutEnforced(t *testing.T) {
	// AC2: Tool timeout enforced
	slowTool := func(ctx context.Context, args map[string]any) (map[string]any, error) {
		select {
		case <-time.After(500 * time.Millisecond):
			return map[string]any{"status": "completed"}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	// Configure tight 50ms tool timeout
	output, err := ExecuteToolWithGuardrails(
		context.Background(),
		"slow_tool",
		slowTool,
		nil,
		50*time.Millisecond,
		true,
		nil,
	)

	if !errors.Is(err, ErrToolTimeout) {
		t.Fatalf("expected ErrToolTimeout, got: %v", err)
	}
	if !strings.Contains(output, "Tool error: execution timed out") {
		t.Errorf("expected timeout message for LLM, got: %q", output)
	}
}

func TestGuardrails_AC1_MaxIterationsEnforced(t *testing.T) {
	// AC1: Max iterations enforced
	infiniteToolResp := CompletionResponse{
		ToolCalls: []ToolCall{
			{Name: "echo", Args: map[string]any{"message": "repeat"}},
		},
	}

	mockLLM := NewMockLLMClient()
	mockLLM.SetFallback(infiniteToolResp)

	cfg := DefaultAgentConfig()
	cfg.MaxIterations = 3

	runner := NewAgentRunner(mockLLM, NewDefaultToolRegistry(), cfg, nil)
	_, err := runner.Run(context.Background(), "Execute forever", nil)

	if err == nil {
		t.Fatal("expected ErrMaxIterationsExceeded")
	}
	if !errors.Is(err, ErrMaxIterationsExceeded) {
		t.Fatalf("expected ErrMaxIterationsExceeded, got: %v", err)
	}
	if mockLLM.CallCount() != 3 {
		t.Errorf("expected exactly 3 calls before halting, got %d", mockLLM.CallCount())
	}
}

func TestGuardrails_TokenBudgetEnforced(t *testing.T) {
	// Guardrail: Max token budget configurable
	resp := CompletionResponse{
		Content: "Iterating...",
		ToolCalls: []ToolCall{
			{Name: "echo", Args: map[string]any{"message": "budget_check"}},
		},
		Usage: TokenUsage{
			PromptTokens:     30,
			CompletionTokens: 25,
			TotalTokens:      55, // Each iteration consumes 55 tokens
		},
	}

	mockLLM := NewMockLLMClient()
	mockLLM.SetFallback(resp)

	cfg := DefaultAgentConfig()
	cfg.MaxIterations = 10
	cfg.TokenBudget = 100 // Allows 1 iteration (55 tokens), 2nd iteration hits 110 > 100

	runner := NewAgentRunner(mockLLM, NewDefaultToolRegistry(), cfg, nil)
	res, err := runner.Run(context.Background(), "Run with small token budget", nil)

	if err == nil {
		t.Fatal("expected ErrTokenBudgetExceeded")
	}
	if !errors.Is(err, ErrTokenBudgetExceeded) {
		t.Fatalf("expected ErrTokenBudgetExceeded, got: %v", err)
	}
	if res["status"] != "budget_exceeded" {
		t.Errorf("expected status 'budget_exceeded', got %v", res["status"])
	}
	if res["total_tokens"].(int) <= 100 {
		t.Errorf("expected total_tokens > 100, got %v", res["total_tokens"])
	}
}

func TestGuardrails_AC2_ToolTimeoutAllowsLLMRecovery(t *testing.T) {
	// AC2: Tool timeout enforced & AC3: Tool errors handled gracefully
	// Turn 1: Model calls slow tool that times out
	resp1 := CompletionResponse{
		ToolCalls: []ToolCall{
			{Name: "sleep", Args: map[string]any{"duration_ms": 1000}},
		},
	}
	// Turn 2: Model sees the timeout error and provides fallback final answer
	resp2 := CompletionResponse{
		Content: "The operation timed out, but I am reporting the timeout safely.",
	}

	mockLLM := NewMockLLMClient(resp1, resp2)
	tools := NewDefaultToolRegistry()

	cfg := DefaultAgentConfig()
	cfg.ToolTimeout = 50 * time.Millisecond // 50ms timeout for tool

	runner := NewAgentRunner(mockLLM, tools, cfg, slog.Default())
	res, err := runner.Run(context.Background(), "Run tool with timeout", nil)

	if err != nil {
		t.Fatalf("expected runner to gracefully recover from tool timeout, got err: %v", err)
	}
	if res["status"] != "completed" {
		t.Errorf("expected completed status, got: %v", res["status"])
	}
	if res["content"] != "The operation timed out, but I am reporting the timeout safely." {
		t.Errorf("unexpected content: %v", res["content"])
	}

	// Verify the tool timeout was presented to the LLM in message history
	calls := mockLLM.Calls()
	if len(calls) != 2 {
		t.Fatalf("expected 2 calls, got %d", len(calls))
	}
	hasTimeoutMessage := false
	for _, m := range calls[1].Messages {
		if m.Role == RoleTool && strings.Contains(m.Content, "Tool error: execution timed out") {
			hasTimeoutMessage = true
			break
		}
	}
	if !hasTimeoutMessage {
		t.Errorf("expected second LLM call to contain tool timeout message in conversation history")
	}
}

func TestGuardrails_AC3_EmptyResponseHandlingAndRecovery(t *testing.T) {
	// AC3: Tool errors handled gracefully
	// Custom tool that returns empty
	tools := NewToolRegistry()
	tools.RegisterWithDef(
		ToolDef{Name: "empty_gen", Description: "Returns empty"},
		func(ctx context.Context, args map[string]any) (map[string]any, error) {
			return nil, nil
		},
	)

	// Turn 1: LLM calls empty_gen
	resp1 := CompletionResponse{
		ToolCalls: []ToolCall{
			{Name: "empty_gen", Args: map[string]any{}},
		},
	}
	// Turn 2: LLM sees rejection of empty tool response and explains
	resp2 := CompletionResponse{
		Content: "The tool returned an empty response, so I cannot provide data.",
	}

	mockLLM := NewMockLLMClient(resp1, resp2)
	cfg := DefaultAgentConfig()
	cfg.RejectEmptyToolResponse = true

	runner := NewAgentRunner(mockLLM, tools, cfg, nil)
	res, err := runner.Run(context.Background(), "Call empty generator", nil)

	if err != nil {
		t.Fatalf("expected graceful handling of empty tool response, got: %v", err)
	}
	if res["content"] != "The tool returned an empty response, so I cannot provide data." {
		t.Errorf("unexpected final content: %v", res["content"])
	}
}

func TestGuardrails_AC3_ToolPanicHandlingAndRecovery(t *testing.T) {
	// AC3: Tool errors handled gracefully (including panics)
	tools := NewToolRegistry()
	tools.RegisterWithDef(
		ToolDef{Name: "crash_tool", Description: "Crashes on execution"},
		func(ctx context.Context, args map[string]any) (map[string]any, error) {
			panic("unexpected internal crash")
		},
	)

	// Turn 1: LLM calls crashing tool
	resp1 := CompletionResponse{
		ToolCalls: []ToolCall{
			{Name: "crash_tool", Args: map[string]any{}},
		},
	}
	// Turn 2: LLM sees panic error and recovers
	resp2 := CompletionResponse{
		Content: "The tool crashed unexpectedly; falling back to alternative solution.",
	}

	mockLLM := NewMockLLMClient(resp1, resp2)
	cfg := DefaultAgentConfig()

	runner := NewAgentRunner(mockLLM, tools, cfg, nil)
	res, err := runner.Run(context.Background(), "Call crashing tool", nil)

	if err != nil {
		t.Fatalf("expected graceful handling of tool panic, got: %v", err)
	}
	if res["content"] != "The tool crashed unexpectedly; falling back to alternative solution." {
		t.Errorf("unexpected final content: %v", res["content"])
	}
}
