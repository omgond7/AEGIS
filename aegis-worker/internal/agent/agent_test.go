package agent

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAgentRunner_DirectFinalAnswer(t *testing.T) {
	mockLLM := NewMockLLMClient(CompletionResponse{
		Content: "The capital of France is Paris.",
	})

	tools := NewDefaultToolRegistry()
	cfg := DefaultAgentConfig()

	runner := NewAgentRunner(mockLLM, tools, cfg, nil)
	res, err := runner.Run(context.Background(), "What is the capital of France?", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if res["content"] != "The capital of France is Paris." {
		t.Errorf("unexpected content: %v", res["content"])
	}
	if res["iterations"] != 1 {
		t.Errorf("expected 1 iteration, got %v", res["iterations"])
	}
	if res["tool_calls_executed"] != 0 {
		t.Errorf("expected 0 tool calls executed, got %v", res["tool_calls_executed"])
	}
}

func TestAgentRunner_ExecutesToolCallAndReturnsFinalAnswer(t *testing.T) {
	// AC1: Agent executes tool calls and returns final answer
	// Turn 1: Model requests a tool call to calculate
	resp1 := CompletionResponse{
		Content: "I need to calculate 25 * 4.",
		ToolCalls: []ToolCall{
			{Name: "calculate", Args: map[string]any{"expression": "25 * 4"}},
		},
	}
	// Turn 2: Model uses the tool result to provide final answer
	resp2 := CompletionResponse{
		Content: "25 multiplied by 4 equals 100.",
	}

	mockLLM := NewMockLLMClient(resp1, resp2)
	tools := NewDefaultToolRegistry()
	cfg := DefaultAgentConfig()

	runner := NewAgentRunner(mockLLM, tools, cfg, nil)
	res, err := runner.Run(context.Background(), "What is 25 * 4?", nil)
	if err != nil {
		t.Fatalf("unexpected execution error: %v", err)
	}

	if res["content"] != "25 multiplied by 4 equals 100." {
		t.Errorf("unexpected final content: %v", res["content"])
	}
	if res["iterations"] != 2 {
		t.Errorf("expected 2 iterations, got %v", res["iterations"])
	}
	if res["tool_calls_executed"] != 1 {
		t.Errorf("expected 1 tool call executed, got %v", res["tool_calls_executed"])
	}

	// Verify conversation messages in last call
	calls := mockLLM.Calls()
	if len(calls) != 2 {
		t.Fatalf("expected 2 calls made to LLM, got %d", len(calls))
	}
	// Second call should have included tool result
	lastReq := calls[1]
	hasToolResult := false
	for _, msg := range lastReq.Messages {
		if msg.Role == RoleTool && msg.Content != "" {
			hasToolResult = true
			break
		}
	}
	if !hasToolResult {
		t.Errorf("expected second request to contain tool result in message history")
	}
}

func TestAgentRunner_MultiToolSequentialCalling(t *testing.T) {
	// Turn 1: Call echo
	resp1 := CompletionResponse{
		ToolCalls: []ToolCall{
			{Name: "echo", Args: map[string]any{"message": "AegisAgent"}},
		},
	}
	// Turn 2: Call calculate
	resp2 := CompletionResponse{
		ToolCalls: []ToolCall{
			{Name: "calculate", Args: map[string]any{"expression": "7 + 8"}},
		},
	}
	// Turn 3: Final answer
	resp3 := CompletionResponse{
		Content: "All tools executed successfully: AegisAgent and 15.",
	}

	mockLLM := NewMockLLMClient(resp1, resp2, resp3)
	tools := NewDefaultToolRegistry()

	res, err := RunPrompt(context.Background(), mockLLM, tools, "Run echo then calculate", 5)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if res["iterations"] != 3 {
		t.Errorf("expected 3 iterations, got %v", res["iterations"])
	}
	if res["tool_calls_executed"] != 2 {
		t.Errorf("expected 2 tool calls executed, got %v", res["tool_calls_executed"])
	}
}

func TestAgentRunner_IterationLimitEnforced(t *testing.T) {
	// AC2: Iteration limit enforced
	// Model endlessly requests tool calls
	infiniteToolResp := CompletionResponse{
		Content: "Calling echo again...",
		ToolCalls: []ToolCall{
			{Name: "echo", Args: map[string]any{"message": "loop"}},
		},
	}

	mockLLM := NewMockLLMClient()
	mockLLM.SetFallback(infiniteToolResp)

	tools := NewDefaultToolRegistry()
	cfg := DefaultAgentConfig()
	cfg.MaxIterations = 4

	runner := NewAgentRunner(mockLLM, tools, cfg, nil)
	_, err := runner.Run(context.Background(), "Start infinite loop", nil)

	if err == nil {
		t.Fatal("expected error when iteration limit is reached")
	}
	if !errors.Is(err, ErrMaxIterationsExceeded) {
		t.Errorf("expected ErrMaxIterationsExceeded, got: %v", err)
	}

	if mockLLM.CallCount() != 4 {
		t.Errorf("expected exactly 4 LLM calls before hitting limit, got %d", mockLLM.CallCount())
	}
}

func TestAgentRunner_ContextTimeoutStopsExecution(t *testing.T) {
	// AC3: Context timeout stops execution
	// Mock returns tool call to sleep
	sleepToolResp := CompletionResponse{
		ToolCalls: []ToolCall{
			{Name: "sleep", Args: map[string]any{"duration_ms": 2000}},
		},
	}

	mockLLM := NewMockLLMClient(sleepToolResp)
	tools := NewDefaultToolRegistry()

	// Short timeout that will fire while tool executes
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	runner := NewAgentRunner(mockLLM, tools, DefaultAgentConfig(), nil)
	_, err := runner.Run(ctx, "Sleep for 2 seconds", nil)

	if err == nil {
		t.Fatal("expected timeout error")
	}
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.DeadlineExceeded or Canceled, got: %v", err)
	}
}

func TestAgentRunner_RecoversFromToolError(t *testing.T) {
	// Turn 1: Model calls calculate with division by zero
	resp1 := CompletionResponse{
		ToolCalls: []ToolCall{
			{Name: "calculate", Args: map[string]any{"expression": "5 / 0"}},
		},
	}
	// Turn 2: Model sees the tool error message and answers gracefully
	resp2 := CompletionResponse{
		Content: "Calculation cannot be completed because division by zero is undefined.",
	}

	mockLLM := NewMockLLMClient(resp1, resp2)
	tools := NewDefaultToolRegistry()

	res, err := RunPrompt(context.Background(), mockLLM, tools, "Divide 5 by 0", 5)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if res["iterations"] != 2 {
		t.Errorf("expected 2 iterations, got %v", res["iterations"])
	}
	if res["tool_calls_executed"] != 1 {
		t.Errorf("expected 1 tool call executed, got %v", res["tool_calls_executed"])
	}
	if res["content"] != "Calculation cannot be completed because division by zero is undefined." {
		t.Errorf("unexpected content: %v", res["content"])
	}
}

func TestAgentRunner_ToolNotFoundHandling(t *testing.T) {
	// Turn 1: Model calls non-existent tool
	resp1 := CompletionResponse{
		ToolCalls: []ToolCall{
			{Name: "unknown_weather_tool", Args: map[string]any{"city": "Paris"}},
		},
	}
	// Turn 2: Model recognizes tool is missing and apologizes
	resp2 := CompletionResponse{
		Content: "I do not have access to a weather tool.",
	}

	mockLLM := NewMockLLMClient(resp1, resp2)
	tools := NewDefaultToolRegistry()

	res, err := RunPrompt(context.Background(), mockLLM, tools, "What is the weather?", 5)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if res["content"] != "I do not have access to a weather tool." {
		t.Errorf("unexpected content: %v", res["content"])
	}
}
