package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

var (
	// ErrMaxIterationsExceeded is returned when the agent reaches its maximum allowed execution turns.
	ErrMaxIterationsExceeded = errors.New("agent: maximum iterations limit exceeded")
	// ErrTokenBudgetExceeded is returned when the agent exceeds its configured cumulative token budget.
	ErrTokenBudgetExceeded = errors.New("agent: token budget exceeded")
	// ErrToolTimeout is returned when a tool call execution times out.
	ErrToolTimeout = errors.New("agent: tool execution timed out")
	// ErrEmptyToolResponse is returned or logged when a tool returns an empty or nil response.
	ErrEmptyToolResponse = errors.New("agent: tool returned empty response")
	// ErrEmptyLLMResponse is returned when the LLM returns an entirely empty response.
	ErrEmptyLLMResponse = errors.New("agent: LLM returned empty response")
	// ErrMissingPrompt is returned when no input prompt or conversation history is provided.
	ErrMissingPrompt = errors.New("agent: prompt or initial messages required")
	// ErrNilLLMClient is returned when an AgentRunner is invoked without a configured LLMClient.
	ErrNilLLMClient = errors.New("agent: LLM client is required")
)

// EstimateTokens calculates an approximate token count for messages and response.
// Uses a standard heuristic of ~4 characters per token + framing overhead per message turn.
func EstimateTokens(messages []Message, resp CompletionResponse) int {
	tokens := 0
	for _, m := range messages {
		t := (len(m.Content) + 3) / 4
		if t == 0 && len(m.Content) > 0 {
			t = 1
		}
		tokens += t + 4 // role framing overhead
	}
	tResp := (len(resp.Content) + 3) / 4
	if tResp == 0 && len(resp.Content) > 0 {
		tResp = 1
	}
	tokens += tResp

	for _, tc := range resp.ToolCalls {
		tokens += (len(tc.Name) + 3) / 4
		if b, err := json.Marshal(tc.Args); err == nil {
			tokens += (len(b) + 3) / 4
		}
	}
	if tokens <= 0 {
		tokens = 1
	}
	return tokens
}

// IsEmptyToolResult determines if a tool execution returned nil or whitespace-only content.
func IsEmptyToolResult(res any, output string) bool {
	if res == nil {
		return true
	}
	if s, ok := res.(string); ok && strings.TrimSpace(s) == "" {
		return true
	}
	trimmed := strings.TrimSpace(output)
	return trimmed == "" || trimmed == "null" || trimmed == `""`
}

// ExecuteToolWithGuardrails executes a tool function with per-call timeout, panic recovery,
// and response validation guardrails.
func ExecuteToolWithGuardrails(
	ctx context.Context,
	toolName string,
	toolFn ToolFunc,
	args map[string]any,
	timeout time.Duration,
	rejectEmpty bool,
	logger *slog.Logger,
) (string, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if strings.TrimSpace(toolName) == "" {
		logger.Warn("tool call with empty name rejected")
		return "Error: tool name cannot be empty", errors.New("empty tool name")
	}
	if toolFn == nil {
		logger.Warn("tool function is nil", "tool", toolName)
		return fmt.Sprintf("Error: tool %q has no implementation", toolName), errors.New("nil tool function")
	}
	if args == nil {
		args = make(map[string]any)
	}

	toolCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		toolCtx, cancel = context.WithTimeout(ctx, timeout)
	}
	if cancel != nil {
		defer cancel()
	}

	type toolResult struct {
		res      any
		err      error
		panicked any
	}

	resCh := make(chan toolResult, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				resCh <- toolResult{panicked: r}
			}
		}()
		r, execErr := toolFn(toolCtx, args)
		resCh <- toolResult{res: r, err: execErr}
	}()

	select {
	case <-toolCtx.Done():
		// Check if parent context timed out or was canceled
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		// Otherwise, tool-specific timeout fired
		logger.Warn("tool execution timed out", "tool", toolName, "timeout", timeout)
		return fmt.Sprintf("Tool error: execution timed out after %v", timeout), ErrToolTimeout

	case tr := <-resCh:
		if tr.panicked != nil {
			logger.Error("tool panicked during execution", "tool", toolName, "panic", tr.panicked)
			return fmt.Sprintf("Tool error: tool panicked: %v", tr.panicked), fmt.Errorf("tool panicked: %v", tr.panicked)
		}
		if tr.err != nil {
			logger.Warn("tool execution failed", "tool", toolName, "error", tr.err)
			return fmt.Sprintf("Tool error: %v", tr.err), tr.err
		}

		bytes, marshalErr := json.Marshal(tr.res)
		var strOutput string
		if marshalErr != nil {
			strOutput = fmt.Sprintf("%v", tr.res)
		} else {
			strOutput = string(bytes)
		}

		if rejectEmpty && IsEmptyToolResult(tr.res, strOutput) {
			logger.Warn("tool returned empty response", "tool", toolName)
			return "Error: tool returned empty response", ErrEmptyToolResponse
		}

		return strOutput, nil
	}
}
