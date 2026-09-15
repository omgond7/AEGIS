package executor

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

// ErrExecutorNotFound is returned when no executor is registered for a requested task type.
var ErrExecutorNotFound = errors.New("executor not found")

// TaskExecutor defines the contract for task execution handlers.
type TaskExecutor interface {
	Execute(ctx context.Context, payload map[string]any) (map[string]any, error)
	Type() model.TaskType
}

// Registry maintains a thread-safe mapping from TaskType to its corresponding TaskExecutor.
type Registry struct {
	mu        sync.RWMutex
	executors map[model.TaskType]TaskExecutor
}

// NewRegistry constructs an empty Registry instance.
func NewRegistry() *Registry {
	return &Registry{
		executors: make(map[model.TaskType]TaskExecutor),
	}
}

// Register adds or replaces an executor for its declared TaskType in a thread-safe manner.
func (r *Registry) Register(e TaskExecutor) {
	if e == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.executors[e.Type()] = e
}

// Get retrieves the executor registered for the given TaskType.
// Returns ErrExecutorNotFound if no handler is registered.
func (r *Registry) Get(t model.TaskType) (TaskExecutor, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	exec, exists := r.executors[t]
	if !exists {
		return nil, fmt.Errorf("%w: for task type %s", ErrExecutorNotFound, t)
	}
	return exec, nil
}

// RegisteredTypes returns a slice of all currently registered task types.
func (r *Registry) RegisteredTypes() []model.TaskType {
	r.mu.RLock()
	defer r.mu.RUnlock()

	types := make([]model.TaskType, 0, len(r.executors))
	for t := range r.executors {
		types = append(types, t)
	}
	return types
}
