package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

var (
	// ErrApprovalRejected indicates the approval task was explicitly rejected.
	ErrApprovalRejected = errors.New("approval task was rejected")
	// ErrApprovalCancelled indicates the approval task was cancelled while awaiting decision.
	ErrApprovalCancelled = errors.New("approval task was cancelled")
	// ErrMissingTaskID indicates that no task ID could be found in the task payload or context.
	ErrMissingTaskID = errors.New("approval: missing task_id in payload or context")
	// ErrNilClient indicates that ApprovalExecutor does not have a configured TaskStatusGetter client.
	ErrNilClient = errors.New("approval: client is required to poll task status")
)

type taskIDContextKeyType struct{}

var taskIDContextKey = taskIDContextKeyType{}

// ContextWithTaskID returns a new context containing the given task ID.
func ContextWithTaskID(ctx context.Context, taskID string) context.Context {
	return context.WithValue(ctx, taskIDContextKey, taskID)
}

// TaskIDFromContext retrieves the task ID from context if present.
func TaskIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(taskIDContextKey).(string); ok {
		return v
	}
	return ""
}

// TaskStatusGetter defines the interface for fetching task state from the AEGIS server.
type TaskStatusGetter interface {
	GetTask(ctx context.Context, taskID string) (*model.Task, error)
}

// ApprovalExecutor implements TaskExecutor for APPROVAL tasks, suspending execution
// and polling GET /api/v1/tasks/{id} until the task is human-approved (SUCCEEDED) or rejected (FAILED).
type ApprovalExecutor struct {
	client       TaskStatusGetter
	pollInterval time.Duration
	logger       *slog.Logger
}

// NewApprovalExecutor constructs an ApprovalExecutor instance.
// Default pollInterval is 5 seconds if not specified or <= 0.
func NewApprovalExecutor(client TaskStatusGetter, pollInterval time.Duration, logger *slog.Logger) *ApprovalExecutor {
	if pollInterval <= 0 {
		pollInterval = 5 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &ApprovalExecutor{
		client:       client,
		pollInterval: pollInterval,
		logger:       logger,
	}
}

// Type declares that this executor handles APPROVAL tasks.
func (a *ApprovalExecutor) Type() model.TaskType {
	return model.TaskTypeApproval
}

// SetClient updates the TaskStatusGetter client for this executor.
func (a *ApprovalExecutor) SetClient(client TaskStatusGetter) {
	a.client = client
}

// SetPollInterval updates the polling interval for status checks.
func (a *ApprovalExecutor) SetPollInterval(interval time.Duration) {
	if interval > 0 {
		a.pollInterval = interval
	}
}

// Execute suspends execution and periodically polls the server until the approval task is resolved.
func (a *ApprovalExecutor) Execute(ctx context.Context, payload map[string]any) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	taskID := extractTaskID(ctx, payload)
	if taskID == "" {
		return nil, ErrMissingTaskID
	}

	if a.client == nil {
		return nil, ErrNilClient
	}

	// Allow payload overrides for poll interval (e.g. for accelerated testing)
	pollInterval := a.pollInterval
	if piSec, ok := payload["poll_interval_seconds"].(float64); ok && piSec > 0 {
		pollInterval = time.Duration(piSec * float64(time.Second))
	} else if piMs, ok := payload["poll_interval_ms"].(float64); ok && piMs > 0 {
		pollInterval = time.Duration(piMs * float64(time.Millisecond))
	} else if piMsInt, ok := payload["poll_interval_ms"].(int); ok && piMsInt > 0 {
		pollInterval = time.Duration(piMsInt) * time.Millisecond
	}

	a.logger.Info("approval task execution started; awaiting human decision",
		"task_id", taskID,
		"poll_interval", pollInterval,
	)

	evaluateStatus := func(task *model.Task) (map[string]any, error, bool) {
		if task == nil {
			return nil, nil, false
		}

		switch task.Status {
		case model.TaskStatusSucceeded:
			a.logger.Info("approval task approved via API", "task_id", taskID)
			res := map[string]any{
				"status":   "APPROVED",
				"approved": true,
			}
			if task.Result != nil {
				for k, v := range task.Result {
					res[k] = v
				}
			}
			return res, nil, true

		case model.TaskStatusFailed:
			a.logger.Info("approval task rejected via API", "task_id", taskID)
			errMsg := task.ErrorMessage
			if errMsg == "" {
				errMsg = "task rejected via human approval API"
			}
			return nil, fmt.Errorf("%w: %s", ErrApprovalRejected, errMsg), true

		case model.TaskStatusCancelled:
			a.logger.Info("approval task cancelled", "task_id", taskID)
			return nil, ErrApprovalCancelled, true

		default:
			// Task remains active/pending approval (LEASED, RUNNING, QUEUED)
			a.logger.Debug("approval task still pending", "task_id", taskID, "status", task.Status)
			return nil, nil, false
		}
	}

	// 1. Initial status query
	task, err := a.client.GetTask(ctx, taskID)
	if err == nil {
		if res, evalErr, terminal := evaluateStatus(task); terminal {
			return res, evalErr
		}
	} else if errors.Is(err, context.Canceled) || ctx.Err() != nil {
		return nil, ctx.Err()
	} else {
		a.logger.Warn("initial status check failed, falling back to polling", "task_id", taskID, "error", err)
	}

	// 2. Periodic polling loop
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			a.logger.Info("approval wait context done", "task_id", taskID, "error", ctx.Err())
			return nil, ctx.Err()

		case <-ticker.C:
			polledTask, pollErr := a.client.GetTask(ctx, taskID)
			if pollErr != nil {
				if errors.Is(pollErr, context.Canceled) || ctx.Err() != nil {
					return nil, ctx.Err()
				}
				a.logger.Warn("failed to poll approval task status, retrying next tick",
					"task_id", taskID,
					"error", pollErr,
				)
				continue
			}

			if res, evalErr, terminal := evaluateStatus(polledTask); terminal {
				return res, evalErr
			}
		}
	}
}

func extractTaskID(ctx context.Context, payload map[string]any) string {
	if payload != nil {
		keys := []string{"task_id", "id", "taskId"}
		for _, k := range keys {
			if v, ok := payload[k].(string); ok && v != "" {
				return v
			}
		}
	}
	return TaskIDFromContext(ctx)
}
