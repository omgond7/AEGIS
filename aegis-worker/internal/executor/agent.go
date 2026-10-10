package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/agent"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

// AgentExecutor implements TaskExecutor for AGENT tasks, coordinating tool execution with an LLM.
type AgentExecutor struct {
	client agent.LLMClient
	tools  *agent.ToolRegistry
	logger *slog.Logger
}

// NewAgentExecutor constructs an AgentExecutor instance.
func NewAgentExecutor(client agent.LLMClient, tools *agent.ToolRegistry, logger *slog.Logger) *AgentExecutor {
	if logger == nil {
		logger = slog.Default()
	}
	if tools == nil {
		tools = agent.NewDefaultToolRegistry()
	}
	return &AgentExecutor{
		client: client,
		tools:  tools,
		logger: logger,
	}
}

// Type declares that this executor handles AGENT tasks.
func (a *AgentExecutor) Type() model.TaskType {
	return model.TaskTypeAgent
}

// Tools returns the ToolRegistry utilized by this executor.
func (a *AgentExecutor) Tools() *agent.ToolRegistry {
	return a.tools
}

// SetClient updates the LLMClient for this executor.
func (a *AgentExecutor) SetClient(client agent.LLMClient) {
	a.client = client
}

// Execute performs the agent task execution loop.
func (a *AgentExecutor) Execute(ctx context.Context, payload map[string]any) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// 1. Resolve prompt from various possible payload fields
	prompt := extractPrompt(payload)

	// 2. Resolve LLM client (support payload-configured mock responses for isolated testing)
	client := a.client
	if mockResponses, ok := payload["mock_responses"].([]any); ok && len(mockResponses) > 0 {
		client = parseMockResponses(mockResponses)
	} else if mockResp, ok := payload["mock_response"].(string); ok && mockResp != "" {
		client = agent.NewMockLLMClient(agent.CompletionResponse{Content: mockResp})
	} else if client == nil {
		// Default fallback mock response
		client = agent.NewMockLLMClient(agent.CompletionResponse{
			Content: fmt.Sprintf("Agent executed task with prompt: %s", prompt),
		})
	}

	// 3. Configure agent runner with guardrails
	cfg := agent.DefaultAgentConfig()

	if maxIter, ok := payload["max_iterations"].(int); ok && maxIter > 0 {
		cfg.MaxIterations = maxIter
	} else if maxIterFloat, ok := payload["max_iterations"].(float64); ok && maxIterFloat > 0 {
		cfg.MaxIterations = int(maxIterFloat)
	}

	if maxTokens, ok := payload["max_tokens"].(int); ok && maxTokens > 0 {
		cfg.MaxTokens = maxTokens
	} else if maxTokensFloat, ok := payload["max_tokens"].(float64); ok && maxTokensFloat > 0 {
		cfg.MaxTokens = int(maxTokensFloat)
	}

	if tokenBudget, ok := payload["token_budget"].(int); ok && tokenBudget > 0 {
		cfg.TokenBudget = tokenBudget
	} else if tokenBudgetFloat, ok := payload["token_budget"].(float64); ok && tokenBudgetFloat > 0 {
		cfg.TokenBudget = int(tokenBudgetFloat)
	} else if maxTotalTokens, ok := payload["max_total_tokens"].(int); ok && maxTotalTokens > 0 {
		cfg.TokenBudget = maxTotalTokens
	} else if maxTotalTokensFloat, ok := payload["max_total_tokens"].(float64); ok && maxTotalTokensFloat > 0 {
		cfg.TokenBudget = int(maxTotalTokensFloat)
	}

	if toolTimeoutSec, ok := payload["tool_timeout_seconds"].(float64); ok && toolTimeoutSec > 0 {
		cfg.ToolTimeout = time.Duration(toolTimeoutSec * float64(time.Second))
	} else if toolTimeoutSecInt, ok := payload["tool_timeout_seconds"].(int); ok && toolTimeoutSecInt > 0 {
		cfg.ToolTimeout = time.Duration(toolTimeoutSecInt) * time.Second
	} else if toolTimeoutStr, ok := payload["tool_timeout"].(string); ok && toolTimeoutStr != "" {
		if d, err := time.ParseDuration(toolTimeoutStr); err == nil && d > 0 {
			cfg.ToolTimeout = d
		}
	}

	if sysPrompt, ok := payload["system_prompt"].(string); ok && sysPrompt != "" {
		cfg.SystemPrompt = sysPrompt
	}

	if rejectEmpty, ok := payload["reject_empty_tool_response"].(bool); ok {
		cfg.RejectEmptyToolResponse = rejectEmpty
	}

	runner := agent.NewAgentRunner(client, a.tools, cfg, a.logger)

	// 4. If prompt is empty, check for pre-defined messages array
	var initialMessages []agent.Message
	if prompt == "" {
		if rawMsgs, ok := payload["messages"].([]any); ok {
			initialMessages = parseMessages(rawMsgs)
		}
		if len(initialMessages) == 0 {
			return nil, errors.New("agent: missing prompt in task payload")
		}
	}

	// 5. Run agent loop
	return runner.Run(ctx, prompt, initialMessages)
}

func extractPrompt(payload map[string]any) string {
	if payload == nil {
		return ""
	}
	keys := []string{"prompt", "input", "query", "task", "instructions"}
	for _, k := range keys {
		if v, ok := payload[k].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

func parseMessages(raw []any) []agent.Message {
	msgs := make([]agent.Message, 0, len(raw))
	for _, item := range raw {
		if m, ok := item.(map[string]any); ok {
			role, _ := m["role"].(string)
			content, _ := m["content"].(string)
			if role != "" || content != "" {
				msgs = append(msgs, agent.Message{Role: role, Content: content})
			}
		}
	}
	return msgs
}

func parseMockResponses(raw []any) agent.LLMClient {
	responses := make([]agent.CompletionResponse, 0, len(raw))
	for _, item := range raw {
		bytes, err := json.Marshal(item)
		if err != nil {
			continue
		}
		var resp agent.CompletionResponse
		if err := json.Unmarshal(bytes, &resp); err == nil {
			responses = append(responses, resp)
		}
	}
	mock := agent.NewMockLLMClient(responses...)
	if len(responses) > 0 {
		mock.SetFallback(responses[len(responses)-1])
	}
	return mock
}
