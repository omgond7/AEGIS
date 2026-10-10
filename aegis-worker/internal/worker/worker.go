package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
	"github.com/omgond7/AEGIS/aegis-worker/internal/config"
	"github.com/omgond7/AEGIS/aegis-worker/internal/executor"
	"github.com/omgond7/AEGIS/aegis-worker/internal/heartbeat"
	"github.com/omgond7/AEGIS/aegis-worker/internal/model"
)

// Worker represents the AEGIS background execution worker process.
type Worker struct {
	cfg       *config.Config
	client    *client.ServerClient
	heartbeat *heartbeat.Manager
	registry  *executor.Registry
	logger    *slog.Logger
	semaphore chan struct{}

	// Lifecycle contexts & cancellation functions
	ctx         context.Context
	cancel      context.CancelFunc
	tasksCtx    context.Context
	tasksCancel context.CancelFunc
	pollCtx     context.Context
	pollCancel  context.CancelFunc
	loopsCancel context.CancelFunc

	// Synchronization
	taskWg      sync.WaitGroup // tracks in-progress task execution goroutines
	loopsWg     sync.WaitGroup // tracks worker background loops (heartbeat, poll)
	activeTasks atomic.Int32

	mu             sync.Mutex
	started        bool
	isShuttingDown bool
	shutdownOnce   sync.Once
	shutdownErr    error
}

// NewWorker initializes a new Worker instance with the given configuration.
func NewWorker(cfg *config.Config, logger *slog.Logger) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	c := client.NewServerClient(cfg.ServerURL, logger)
	hb := heartbeat.NewManager(c, cfg.HeartbeatInterval, logger)

	reg := executor.NewRegistry()
	reg.Register(executor.NewStandardExecutor())
	reg.Register(executor.NewAgentExecutor(nil, nil, logger))
	reg.Register(executor.NewApprovalExecutor(c, 5*time.Second, logger))

	return &Worker{
		cfg:       cfg,
		client:    c,
		heartbeat: hb,
		registry:  reg,
		logger:    logger,
		semaphore: make(chan struct{}, cfg.MaxConcurrency),
	}
}

// Registry returns the worker's executor registry.
func (w *Worker) Registry() *executor.Registry {
	return w.registry
}

// ID returns the registered worker ID assigned by the server.
func (w *Worker) ID() string {
	if w.client == nil {
		return ""
	}
	return w.client.WorkerID()
}

// Client returns the underlying ServerClient.
func (w *Worker) Client() *client.ServerClient {
	return w.client
}

// Start registers the worker with the central server and initiates background processing.
func (w *Worker) Start(ctx context.Context) error {
	w.mu.Lock()
	if w.started {
		w.mu.Unlock()
		return errors.New("worker already started")
	}
	w.started = true
	w.mu.Unlock()

	var registered bool
	for i := 0; i < 5; i++ {
		w.logger.Info("registering worker with server", "attempt", i+1)
		_, err := w.client.Register(ctx, w.cfg.WorkerName, w.cfg.TaskTypeList(), w.cfg.MaxConcurrency)
		if err == nil {
			registered = true
			break
		}
		w.logger.Warn("failed to register", "error", err)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
			// retry backoff
		}
	}

	if !registered {
		return errors.New("failed to register worker after maximum attempts")
	}
	w.logger.Info("worker registered successfully")

	// Set up internal contexts:
	// 1. Root worker context
	workerCtx, workerCancel := context.WithCancel(context.Background())
	w.ctx = workerCtx
	w.cancel = workerCancel

	// 2. Tasks context - survives parent ctx cancel so in-flight tasks can drain
	tasksCtx, tasksCancel := context.WithCancel(workerCtx)
	w.tasksCtx = tasksCtx
	w.tasksCancel = tasksCancel

	// 3. Poll context - cancelled when parent ctx is done or StopPolling() is called
	pollCtx, pollCancel := context.WithCancel(ctx)
	w.pollCtx = pollCtx
	w.pollCancel = pollCancel

	// 4. Loops context - for worker heartbeat loop
	loopsCtx, loopsCancel := context.WithCancel(workerCtx)
	w.loopsCancel = loopsCancel

	// Watch for parent ctx cancellation (e.g. SIGTERM signal received)
	go func() {
		<-ctx.Done()
		w.StopPolling()
	}()

	w.loopsWg.Add(2)
	go w.heartbeatLoop(loopsCtx)
	go w.pollLoop(pollCtx)

	return nil
}

// StopPolling stops the worker from claiming any new tasks from the queue.
func (w *Worker) StopPolling() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.isShuttingDown = true
	if w.pollCancel != nil {
		w.pollCancel()
	}
}

// ActiveTasksCount returns the number of tasks currently being executed.
func (w *Worker) ActiveTasksCount() int32 {
	return w.activeTasks.Load()
}

// IsShuttingDown returns true if the worker is currently shutting down.
func (w *Worker) IsShuttingDown() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.isShuttingDown
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	defer w.loopsWg.Done()
	ticker := time.NewTicker(w.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Bound each heartbeat request so a stalled network connection does not freeze the loop
			timeout := w.cfg.HeartbeatInterval
			if timeout > 10*time.Second {
				timeout = 10 * time.Second
			}
			if timeout < 2*time.Second {
				timeout = 2 * time.Second
			}
			reqCtx, reqCancel := context.WithTimeout(ctx, timeout)
			err := w.client.HeartbeatWorker(reqCtx)
			reqCancel()

			if err != nil {
				if errors.Is(err, context.Canceled) || ctx.Err() != nil {
					return
				}
				w.logger.Error("worker heartbeat failed", "error", err, "worker_id", w.client.WorkerID())
			} else {
				w.logger.Debug("worker heartbeat successful", "worker_id", w.client.WorkerID())
			}
		}
	}
}

func (w *Worker) pollLoop(ctx context.Context) {
	defer w.loopsWg.Done()

	backoff := w.cfg.PollInterval

	for {
		select {
		case <-ctx.Done():
			w.logger.Debug("poll loop exiting due to context cancellation")
			return
		default:
		}

		// Wait for an available slot in the semaphore
		select {
		case w.semaphore <- struct{}{}:
			// slot acquired
		case <-ctx.Done():
			return
		}

		// Attempt to claim a task
		task, err := w.client.ClaimTask(ctx, w.cfg.TaskTypeList())
		if err != nil {
			<-w.semaphore // release slot
			if errors.Is(err, client.ErrNoTask) {
				w.logger.Debug("no task available, sleeping", "backoff", backoff)
				backoff *= 2
				if backoff > 10*time.Second {
					backoff = 10 * time.Second
				}
			} else if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return
			} else {
				w.logger.Error("failed to claim task", "error", err)
			}

			// Sleep before polling again
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
			continue
		}

		// Reset backoff on successful claim
		backoff = w.cfg.PollInterval
		w.logger.Info("claimed task", "task_id", task.ID, "type", task.Type)

		// Check if worker began shutting down while claim was in flight
		w.mu.Lock()
		shuttingDown := w.isShuttingDown
		w.mu.Unlock()
		if shuttingDown {
			<-w.semaphore
			w.logger.Warn("claimed task during shutdown, skipping execution", "task_id", task.ID)
			return
		}

		// Track active task execution with taskWg
		w.taskWg.Add(1)
		w.activeTasks.Add(1)
		go func(t *model.Task) {
			defer w.taskWg.Done()
			defer w.activeTasks.Add(-1)
			defer func() { <-w.semaphore }()

			w.processTask(w.tasksCtx, t)
		}(task)
	}
}

// processTask handles the complete lifecycle of executing a claimed task:
// claim → start → heartbeat → execute → complete/fail
func (w *Worker) processTask(ctx context.Context, task *model.Task) {
	// Step 1: Start heartbeat goroutine for this task lease
	cancelHB, leaseLost := w.heartbeat.Start(ctx, task.ID, task.LeaseID)
	defer cancelHB()

	// Step 2: Establish task execution deadline
	timeout := time.Duration(task.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		if task.Type == model.TaskTypeApproval {
			timeout = 3600 * time.Second // 1 hour heartbeat/execution window for approval tasks
		} else {
			timeout = 5 * time.Minute
		}
	}
	taskCtx, taskCancel := context.WithTimeout(ctx, timeout)
	defer taskCancel()
	taskCtx = executor.ContextWithTaskID(taskCtx, task.ID)

	// Step 3: Watch for lease loss to abort task execution immediately
	go func() {
		select {
		case <-leaseLost:
			w.logger.Warn("task lease lost, cancelling execution context", "task_id", task.ID, "lease_id", task.LeaseID)
			taskCancel()
		case <-taskCtx.Done():
		}
	}()

	// Step 4: Notify server that execution has started
	if err := w.client.StartTask(ctx, task.ID, task.LeaseID); err != nil {
		if errors.Is(err, client.ErrLeaseExpired) {
			w.logger.Warn("lease expired before task could start; dropping task gracefully", "task_id", task.ID, "lease_id", task.LeaseID)
			return
		}
		w.logger.Error("failed to start task on server", "task_id", task.ID, "error", err)
		return
	}
	w.logger.Info("started task execution", "task_id", task.ID, "type", task.Type)

	// Step 5: Lookup executor for task type
	exec, err := w.registry.Get(task.Type)
	if err != nil {
		w.logger.Error("no executor registered for task type", "task_id", task.ID, "type", task.Type, "error", err)
		if failErr := w.client.FailTask(ctx, task.ID, task.LeaseID, err.Error()); failErr != nil {
			w.logger.Error("failed to mark task as failed on server", "task_id", task.ID, "error", failErr)
		}
		return
	}

	// Step 6: Execute task logic
	payload := task.Payload
	if payload == nil {
		payload = make(map[string]any)
	}
	if _, ok := payload["task_id"]; !ok {
		cp := make(map[string]any, len(payload)+1)
		for k, v := range payload {
			cp[k] = v
		}
		cp["task_id"] = task.ID
		payload = cp
	}

	result, err := exec.Execute(taskCtx, payload)
	if err != nil {
		// If execution was aborted because the lease was lost, drop the task gracefully without calling FailTask
		select {
		case <-leaseLost:
			w.logger.Warn("task execution aborted due to lease loss; dropping task gracefully",
				"task_id", task.ID,
				"lease_id", task.LeaseID,
			)
			return
		default:
		}

		w.logger.Warn("task execution failed", "task_id", task.ID, "error", err)
		if task.Type == model.TaskTypeApproval {
			w.logger.Info("approval task finalized with rejection", "task_id", task.ID)
			return
		}
		if failErr := w.client.FailTask(ctx, task.ID, task.LeaseID, err.Error()); failErr != nil {
			w.logger.Error("failed to mark task as failed on server", "task_id", task.ID, "error", failErr)
		}
		return
	}

	// Check if lease was lost before dispatching completion
	select {
	case <-leaseLost:
		w.logger.Warn("task lease lost before completing; dropping task gracefully",
			"task_id", task.ID,
			"lease_id", task.LeaseID,
		)
		return
	default:
	}

	w.logger.Info("task execution completed successfully", "task_id", task.ID)
	if task.Type == model.TaskTypeApproval {
		w.logger.Info("approval task finalized with approval", "task_id", task.ID)
		return
	}
	if compErr := w.client.CompleteTask(ctx, task.ID, task.LeaseID, result); compErr != nil {
		w.logger.Error("failed to mark task as completed on server", "task_id", task.ID, "error", compErr)
	}

}
