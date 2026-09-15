package executor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

// StandardExecutor handles standard tasks by simulating work or returning specified test payloads.
type StandardExecutor struct{}

// NewStandardExecutor creates a new StandardExecutor instance.
func NewStandardExecutor() *StandardExecutor {
	return &StandardExecutor{}
}

// Type declares that this executor handles STANDARD tasks.
func (s *StandardExecutor) Type() model.TaskType {
	return model.TaskTypeStandard
}

// Execute performs the task logic:
// - If payload["sleep_ms"] is provided, pauses for that duration while respecting context cancellation.
// - If payload["fail"] is set (true or an error string), returns an error for failure testing.
// - If payload["result"] is provided, returns that result object.
// - Default: returns {"status": "completed", "executed_at": "<RFC3339 timestamp>"}.
func (s *StandardExecutor) Execute(ctx context.Context, payload map[string]any) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if payload != nil {
		// Handle sleep_ms simulation
		var sleepMs int64
		if ms, ok := payload["sleep_ms"].(float64); ok {
			sleepMs = int64(ms)
		} else if ms, ok := payload["sleep_ms"].(int); ok {
			sleepMs = int64(ms)
		} else if ms, ok := payload["sleep_ms"].(int64); ok {
			sleepMs = ms
		}

		if sleepMs > 0 {
			timer := time.NewTimer(time.Duration(sleepMs) * time.Millisecond)
			defer timer.Stop()

			select {
			case <-timer.C:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		// Handle simulated failure
		if failBool, ok := payload["fail"].(bool); ok && failBool {
			return nil, errors.New("task execution failed as requested by payload")
		} else if failStr, ok := payload["fail"].(string); ok && failStr != "" && failStr != "false" {
			return nil, fmt.Errorf("task execution failed: %s", failStr)
		}

		// Handle custom result
		if resMap, ok := payload["result"].(map[string]any); ok {
			return resMap, nil
		} else if resVal, ok := payload["result"]; ok && resVal != nil {
			return map[string]any{"result": resVal}, nil
		}
	}

	return map[string]any{
		"status":      "completed",
		"executed_at": time.Now().UTC().Format(time.RFC3339),
	}, nil
}
