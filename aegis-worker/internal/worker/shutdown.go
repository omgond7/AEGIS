package worker

import (
	"context"
	"errors"
	"time"
)

// ErrShutdownTimeout is returned when the graceful shutdown deadline is exceeded.
var ErrShutdownTimeout = errors.New("shutdown timeout exceeded: active tasks abandoned to server recovery")

// Shutdown coordinates the graceful shutdown of the worker:
// 1. Stops the poll loop to prevent claiming any new tasks.
// 2. Waits for all in-progress task executions (tracked via sync.WaitGroup) to drain within the context timeout.
// 3. If timeout expires, logs a warning and aborts remaining tasks (server lease monitor will reclaim them).
// 4. Stops worker background loops (such as worker heartbeats).
// 5. Deregisters the worker from the server.
func (w *Worker) Shutdown(ctx context.Context) error {
	w.shutdownOnce.Do(func() {
		w.shutdownErr = w.doShutdown(ctx)
	})
	return w.shutdownErr
}

func (w *Worker) doShutdown(ctx context.Context) error {
	w.logger.Info("initiating graceful worker shutdown...")

	// Step 1: Stop poll loop immediately so no new tasks are claimed
	w.StopPolling()

	// Step 2: Wait for in-progress tasks to drain with timeout
	drainCh := make(chan struct{})
	go func() {
		w.taskWg.Wait()
		close(drainCh)
	}()

	var timedOut bool
	var returnErr error

	select {
	case <-drainCh:
		w.logger.Info("all active tasks drained successfully")
	case <-ctx.Done():
		timedOut = true
		w.logger.Warn("shutdown timeout exceeded; active tasks abandoned to server recovery",
			"remaining_tasks", w.ActiveTasksCount(),
			"error", ctx.Err(),
		)
		// Cancel active tasks context to unblock hanging tasks
		if w.tasksCancel != nil {
			w.tasksCancel()
		}
		returnErr = ErrShutdownTimeout
	}

	// Step 3: Stop worker background loops
	if w.loopsCancel != nil {
		w.loopsCancel()
	}

	// Wait briefly for background loops to exit cleanly
	loopsDone := make(chan struct{})
	go func() {
		w.loopsWg.Wait()
		close(loopsDone)
	}()
	select {
	case <-loopsDone:
	case <-time.After(1 * time.Second):
	}

	// Step 4: Deregister worker from server
	// Use an independent context timeout so deregistration is attempted even if the caller's context expired
	if w.client != nil {
		deregCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		w.logger.Info("deregistering worker from server...")
		if err := w.client.Deregister(deregCtx); err != nil {
			w.logger.Error("failed to deregister worker during shutdown", "error", err)
			if returnErr == nil {
				returnErr = err
			}
		} else {
			w.logger.Info("worker deregistered successfully")
		}
	}

	// Final worker-level cancellation cleanup
	if w.cancel != nil {
		w.cancel()
	}

	if !timedOut {
		w.logger.Info("worker shutdown complete")
	}

	return returnErr
}
