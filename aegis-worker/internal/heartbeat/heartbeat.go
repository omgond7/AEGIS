package heartbeat

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
)

// DefaultHeartbeatInterval is used when a non-positive interval is provided.
const DefaultHeartbeatInterval = 10 * time.Second

// Manager periodically sends task heartbeat requests to the AEGIS server to maintain
// active leases for tasks currently being executed by the worker.
type Manager struct {
	client   *client.ServerClient
	interval time.Duration
	logger   *slog.Logger
}

// NewManager initializes a new heartbeat Manager.
// If interval <= 0, DefaultHeartbeatInterval is used.
// If logger is nil, slog.Default() is used.
func NewManager(client *client.ServerClient, interval time.Duration, logger *slog.Logger) *Manager {
	if interval <= 0 {
		interval = DefaultHeartbeatInterval
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Manager{
		client:   client,
		interval: interval,
		logger:   logger,
	}
}

// Interval returns the configured heartbeat interval.
func (m *Manager) Interval() time.Duration {
	return m.interval
}

// Start begins a background heartbeat loop for a specific task lease.
// It returns an idempotent cancel function to stop the heartbeat loop (e.g., when the task completes),
// and a receive-only channel leaseLost that is closed if the lease is lost (HTTP 409/404 or server cancellation).
func (m *Manager) Start(ctx context.Context, taskID, leaseID string) (cancel func(), leaseLost <-chan struct{}) {
	lostChan := make(chan struct{})
	var closeOnce sync.Once
	signalLost := func() {
		closeOnce.Do(func() {
			close(lostChan)
		})
	}

	if ctx == nil {
		ctx = context.Background()
	}

	if m.logger == nil {
		m.logger = slog.Default()
	}

	// Guard against nil client or invalid task / lease identifiers
	if m.client == nil {
		m.logger.Error("cannot start heartbeat: server client is nil", "task_id", taskID, "lease_id", leaseID)
		signalLost()
		return func() {}, lostChan
	}
	if taskID == "" || leaseID == "" {
		m.logger.Error("cannot start heartbeat: taskID and leaseID must not be empty", "task_id", taskID, "lease_id", leaseID)
		signalLost()
		return func() {}, lostChan
	}

	if ctx.Err() != nil {
		return func() {}, lostChan
	}

	heartbeatCtx, heartbeatCancel := context.WithCancel(ctx)
	var cancelOnce sync.Once
	safeCancel := func() {
		cancelOnce.Do(func() {
			heartbeatCancel()
		})
	}

	go func() {
		ticker := time.NewTicker(m.interval)
		defer ticker.Stop()

		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				// Bound each individual heartbeat request timeout to avoid blocking ticks indefinitely
				reqTimeout := m.interval
				if reqTimeout > 10*time.Second {
					reqTimeout = 10 * time.Second
				}
				if reqTimeout < 2*time.Second {
					reqTimeout = 2 * time.Second
				}

				reqCtx, reqCancel := context.WithTimeout(heartbeatCtx, reqTimeout)
				resp, err := m.client.HeartbeatTask(reqCtx, taskID, leaseID)
				reqCancel()

				if err != nil {
					// Check if context was canceled during the call (normal task shutdown/completion)
					if errors.Is(err, context.Canceled) || heartbeatCtx.Err() != nil {
						return
					}

					// Lease expired (409) or task not found (404): lease is irrevocably lost
					if errors.Is(err, client.ErrLeaseExpired) || errors.Is(err, client.ErrNotFound) {
						m.logger.Warn("lease expired or revoked during heartbeat",
							"task_id", taskID,
							"lease_id", leaseID,
							"error", err,
						)
						signalLost()
						safeCancel()
						return
					}

					// Network error or other transient issue: log warning and continue next tick
					m.logger.Warn("failed to send task heartbeat",
						"task_id", taskID,
						"lease_id", leaseID,
						"error", err,
					)
					continue
				}

				if resp != nil && resp.Cancelled {
					m.logger.Warn("task cancelled by server during heartbeat",
						"task_id", taskID,
						"lease_id", leaseID,
					)
					signalLost()
					safeCancel()
					return
				}

				m.logger.Debug("task heartbeat successful",
					"task_id", taskID,
					"lease_id", leaseID,
				)
			}
		}
	}()

	return safeCancel, lostChan
}
