package executor

import (
	"context"
	"testing"

	"github.com/omgond7/AEGIS/aegis-worker/internal/agent"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

func TestAgentExecutor_Type(t *testing.T) {
	exec := NewAgentExecutor(nil, nil, nil)
	if exec.Type() != model.TaskTypeAgent {
		t.Errorf("expected TaskTypeAgent, got %s", exec.Type())
	}
}

func TestAgentExecutor_ExecuteWithMockClient(t *testing.T) {
	mockLLM := agent.NewMockLLMClient(
		agent.CompletionResponse{
			Content: "I will calculate 3 + 7",
			ToolCalls: []agent.ToolCall{
				{Name: "calculate", Args: map[string]any{"expression": "3 + 7"}},
			},
		},
		agent.CompletionResponse{
			Content: "Result is 10",
		},
	)

	exec := NewAgentExecutor(mockLLM, agent.NewDefaultToolRegistry(), nil)

	payload := map[string]any{
		"prompt": "Calculate 3 + 7",
	}

	res, err := exec.Execute(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected execution error: %v", err)
	}

	if res["content"] != "Result is 10" {
		t.Errorf("unexpected content: %v", res["content"])
	}
	if res["iterations"] != 2 {
		t.Errorf("expected 2 iterations, got %v", res["iterations"])
	}
}

func TestAgentExecutor_ExecuteWithPayloadMockResponses(t *testing.T) {
	// Tests payload-based mock configuration when client is nil
	exec := NewAgentExecutor(nil, nil, nil)

	payload := map[string]any{
		"prompt": "What is the answer?",
		"mock_responses": []any{
			map[string]any{
				"content": "The answer is 42",
			},
		},
	}

	res, err := exec.Execute(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if res["content"] != "The answer is 42" {
		t.Errorf("expected 'The answer is 42', got %v", res["content"])
	}
}

func TestAgentExecutor_ContextCancellation(t *testing.T) {
	exec := NewAgentExecutor(nil, nil, nil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // pre-canceled

	payload := map[string]any{
		"prompt": "Will cancel immediately",
	}

	_, err := exec.Execute(ctx, payload)
	if err == nil {
		t.Fatal("expected error on canceled context")
	}
}

func TestAgentExecutor_MissingPrompt(t *testing.T) {
	exec := NewAgentExecutor(nil, nil, nil)

	payload := map[string]any{}

	_, err := exec.Execute(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error on missing prompt")
	}
}

func TestRegistry_ContainsAgentExecutor(t *testing.T) {
	reg := NewRegistry()
	reg.Register(NewStandardExecutor())
	reg.Register(NewAgentExecutor(nil, nil, nil))

	agentExec, err := reg.Get(model.TaskTypeAgent)
	if err != nil {
		t.Fatalf("expected AgentExecutor in registry, got error: %v", err)
	}
	if agentExec.Type() != model.TaskTypeAgent {
		t.Errorf("expected type AGENT, got %s", agentExec.Type())
	}
}

func TestAgentExecutor_GuardrailPayload_MaxIterations(t *testing.T) {
	mockLLM := agent.NewMockLLMClient()
	mockLLM.SetFallback(agent.CompletionResponse{
		ToolCalls: []agent.ToolCall{
			{Name: "echo", Args: map[string]any{"message": "looping"}},
		},
	})

	exec := NewAgentExecutor(mockLLM, agent.NewDefaultToolRegistry(), nil)

	payload := map[string]any{
		"prompt":         "Run infinite loop",
		"max_iterations": 2,
	}

	_, err := exec.Execute(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error when max_iterations reached via payload")
	}
}

func TestAgentExecutor_GuardrailPayload_TokenBudget(t *testing.T) {
	mockLLM := agent.NewMockLLMClient()
	mockLLM.SetFallback(agent.CompletionResponse{
		ToolCalls: []agent.ToolCall{
			{Name: "echo", Args: map[string]any{"message": "budget"}},
		},
		Usage: agent.TokenUsage{
			TotalTokens: 50,
		},
	})

	exec := NewAgentExecutor(mockLLM, agent.NewDefaultToolRegistry(), nil)

	payload := map[string]any{
		"prompt":       "Run with small token budget",
		"token_budget": 80, // allows 1 iteration (50 tokens), 2nd hits 100 > 80
	}

	_, err := exec.Execute(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error when token budget reached via payload")
	}
}

func TestAgentExecutor_GuardrailPayload_ToolTimeout(t *testing.T) {
	resp1 := agent.CompletionResponse{
		ToolCalls: []agent.ToolCall{
			{Name: "sleep", Args: map[string]any{"duration_ms": 1000}},
		},
	}
	resp2 := agent.CompletionResponse{
		Content: "Sleep timed out safely.",
	}

	mockLLM := agent.NewMockLLMClient(resp1, resp2)
	exec := NewAgentExecutor(mockLLM, agent.NewDefaultToolRegistry(), nil)

	payload := map[string]any{
		"prompt":               "Sleep with quick timeout",
		"tool_timeout_seconds": 0.05,
	}

	res, err := exec.Execute(context.Background(), payload)
	if err != nil {
		t.Fatalf("expected successful recovery from tool timeout, got: %v", err)
	}
	if res["content"] != "Sleep timed out safely." {
		t.Errorf("unexpected content: %v", res["content"])
	}
}

