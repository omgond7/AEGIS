package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

var (
	// ErrMaxIterationsExceeded is returned when the agent reaches its maximum allowed execution turns.
	ErrMaxIterationsExceeded = errors.New("agent: maximum iterations limit exceeded")
	// ErrMissingPrompt is returned when no input prompt or conversation history is provided.
	ErrMissingPrompt = errors.New("agent: prompt or initial messages required")
	// ErrNilLLMClient is returned when an AgentRunner is invoked without a configured LLMClient.
	ErrNilLLMClient = errors.New("agent: LLM client is required")
)

// AgentConfig encapsulates execution parameters for the agent loop.
type AgentConfig struct {
	MaxIterations int
	MaxTokens     int
	SystemPrompt  string
	ToolTimeout   time.Duration
}

// DefaultAgentConfig provides sensible production defaults.
func DefaultAgentConfig() AgentConfig {
	return AgentConfig{
		MaxIterations: 10,
		MaxTokens:     2048,
		SystemPrompt:  "You are an AI agent capable of using tools to accomplish tasks.",
		ToolTimeout:   30 * time.Second,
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

		// Final answer: model did not request any tool calls
		if len(resp.ToolCalls) == 0 {
			messages = append(messages, Message{
				Role:    RoleAssistant,
				Content: resp.Content,
			})
			return map[string]any{
				"content":             resp.Content,
				"iterations":          iterations,
				"tool_calls_executed": toolCallsExecuted,
				"status":              "completed",
				"messages":            messages,
			}, nil
		}

		// Record assistant's turn requesting tool calls
		messages = append(messages, Message{
			Role:    RoleAssistant,
			Content: resp.Content,
		})

		// Execute each requested tool call in order
		for _, call := range resp.ToolCalls {
			if err := ctx.Err(); err != nil {
				return nil, err
			}

			toolFn, found := r.tools.Get(call.Name)
			var toolOutput string
			if !found {
				toolOutput = fmt.Sprintf("Error: tool %q not found", call.Name)
				r.logger.Warn("tool not found", "tool", call.Name)
			} else {
				toolCtx := ctx
				var cancel context.CancelFunc
				if r.cfg.ToolTimeout > 0 {
					toolCtx, cancel = context.WithTimeout(ctx, r.cfg.ToolTimeout)
				}

				res, toolErr := toolFn(toolCtx, call.Args)
				if cancel != nil {
					cancel()
				}

				if toolErr != nil {
					toolOutput = fmt.Sprintf("Tool error: %v", toolErr)
					r.logger.Warn("tool execution failed", "tool", call.Name, "error", toolErr)
				} else {
					bytes, marshalErr := json.Marshal(res)
					if marshalErr != nil {
						toolOutput = fmt.Sprintf("%v", res)
					} else {
						toolOutput = string(bytes)
					}
				}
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
