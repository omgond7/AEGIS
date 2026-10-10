package agent

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// AgentConfig encapsulates execution parameters and safety guardrails for the agent loop.
type AgentConfig struct {
	MaxIterations           int           // Maximum iterations before terminating (default 10)
	MaxTokens               int           // Maximum tokens per LLM completion request (default 2048)
	TokenBudget             int           // Maximum cumulative tokens across entire run (0 = unlimited)
	SystemPrompt            string        // System prompt establishing persona and context
	ToolTimeout             time.Duration // Maximum execution time per tool call (default 30s)
	RejectEmptyToolResponse bool          // Reject empty/nil tool responses with error feedback (default true)
}

// DefaultAgentConfig provides sensible production defaults.
func DefaultAgentConfig() AgentConfig {
	return AgentConfig{
		MaxIterations:           10,
		MaxTokens:               2048,
		TokenBudget:             0,
		SystemPrompt:            "You are an AI agent capable of using tools to accomplish tasks.",
		ToolTimeout:             30 * time.Second,
		RejectEmptyToolResponse: true,
	}
}

// AgentRunner coordinates the execution loop between an LLMClient and a ToolRegistry.
type AgentRunner struct {
	client LLMClient
	tools  *ToolRegistry
	cfg    AgentConfig
	logger *slog.Logger
}

// NewAgentRunner constructs an AgentRunner instance.
func NewAgentRunner(client LLMClient, tools *ToolRegistry, cfg AgentConfig, logger *slog.Logger) *AgentRunner {
	if tools == nil {
		tools = NewDefaultToolRegistry()
	}
	if cfg.MaxIterations <= 0 {
		cfg.MaxIterations = 10
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = 2048
	}
	if cfg.ToolTimeout <= 0 {
		cfg.ToolTimeout = 30 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &AgentRunner{
		client: client,
		tools:  tools,
		cfg:    cfg,
		logger: logger,
	}
}

// Run executes the agent loop with the given prompt and optional initial conversation history.
func (r *AgentRunner) Run(ctx context.Context, prompt string, initialMessages []Message) (map[string]any, error) {
	if r.client == nil {
		return nil, ErrNilLLMClient
	}
	if prompt == "" && len(initialMessages) == 0 {
		return nil, ErrMissingPrompt
	}

	// Initialize message history
	var messages []Message
	if len(initialMessages) > 0 {
		messages = make([]Message, len(initialMessages))
		copy(messages, initialMessages)
	} else {
		if r.cfg.SystemPrompt != "" {
			messages = append(messages, Message{
				Role:    RoleSystem,
				Content: r.cfg.SystemPrompt,
			})
		}
		messages = append(messages, Message{
			Role:    RoleUser,
			Content: prompt,
		})
	}

	iterations := 0
	toolCallsExecuted := 0
	cumulativeTokens := 0

	for iterations < r.cfg.MaxIterations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		iterations++
		r.logger.Debug("agent loop iteration", "iteration", iterations, "messages", len(messages))

		req := CompletionRequest{
			Messages:  messages,
			Tools:     r.tools.ToolDefinitions(),
			MaxTokens: r.cfg.MaxTokens,
		}

		resp, err := r.client.Complete(ctx, req)
		if err != nil {
			return nil, fmt.Errorf("agent llm completion failed at iteration %d: %w", iterations, err)
		}

		// Track token consumption
		stepTokens := resp.Usage.TotalTokens
		if stepTokens <= 0 {
			stepTokens = EstimateTokens(req.Messages, resp)
		}
		cumulativeTokens += stepTokens

		// Guardrail: Cumulative token budget enforcement
		if r.cfg.TokenBudget > 0 && cumulativeTokens > r.cfg.TokenBudget {
			r.logger.Warn("token budget exceeded",
				"cumulative_tokens", cumulativeTokens,
				"budget", r.cfg.TokenBudget,
				"iteration", iterations,
			)
			return map[string]any{
				"content":             resp.Content,
				"response":            resp.Content,
				"iterations":          iterations,
				"tool_calls_executed": toolCallsExecuted,
				"total_tokens":        cumulativeTokens,
				"status":              "budget_exceeded",
				"messages":            messages,
			}, fmt.Errorf("%w: consumed %d tokens (budget: %d)", ErrTokenBudgetExceeded, cumulativeTokens, r.cfg.TokenBudget)
		}

		// Final answer: model did not request any tool calls
		if len(resp.ToolCalls) == 0 {
			messages = append(messages, Message{
				Role:    RoleAssistant,
				Content: resp.Content,
			})
			return map[string]any{
				"content":             resp.Content,
				"response":            resp.Content,
				"iterations":          iterations,
				"tool_calls_executed": toolCallsExecuted,
				"total_tokens":        cumulativeTokens,
				"status":              "completed",
				"messages":            messages,
			}, nil
		}

		// Record assistant's turn requesting tool calls
		messages = append(messages, Message{
			Role:    RoleAssistant,
			Content: resp.Content,
		})

		// Execute each requested tool call in order with guardrails
		for _, call := range resp.ToolCalls {
			if err := ctx.Err(); err != nil {
				return nil, err
			}

			tool, found := r.tools.Get(call.Name)
			var toolOutput string
			if !found {
				toolOutput = fmt.Sprintf("Error: tool %q not found", call.Name)
				r.logger.Warn("tool not found", "tool", call.Name)
			} else {
				out, _ := ExecuteToolWithGuardrails(
					ctx,
					call.Name,
					tool,
					call.Args,
					r.cfg.ToolTimeout,
					r.cfg.RejectEmptyToolResponse,
					r.logger,
				)
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				toolOutput = out
			}

			toolCallsExecuted++
			messages = append(messages, Message{
				Role:    RoleTool,
				Content: toolOutput,
			})
		}
	}

	return nil, fmt.Errorf("%w: reached %d iterations", ErrMaxIterationsExceeded, r.cfg.MaxIterations)
}

// RunPrompt is a convenience function that executes a single prompt to completion.
func RunPrompt(ctx context.Context, client LLMClient, tools *ToolRegistry, prompt string, maxIterations int) (map[string]any, error) {
	cfg := DefaultAgentConfig()
	if maxIterations > 0 {
		cfg.MaxIterations = maxIterations
	}
	runner := NewAgentRunner(client, tools, cfg, slog.Default())
	return runner.Run(ctx, prompt, nil)
}
