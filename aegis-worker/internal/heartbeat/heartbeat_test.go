package heartbeat

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
)

func setupTestClient(t *testing.T, handler http.HandlerFunc) (*client.ServerClient, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	c := client.NewServerClient(server.URL, logger)
	return c, server
}

func TestNewManager_Defaults(t *testing.T) {
	m := NewManager(nil, 0, nil)
	if m.Interval() != DefaultHeartbeatInterval {
		t.Fatalf("expected default interval %v, got %v", DefaultHeartbeatInterval, m.Interval())
	}
	if m.logger == nil {
		t.Fatal("expected non-nil default logger")
	}

	mNeg := NewManager(nil, -5*time.Second, nil)
	if mNeg.Interval() != DefaultHeartbeatInterval {
		t.Fatalf("expected default interval for negative value %v, got %v", DefaultHeartbeatInterval, mNeg.Interval())
	}
}

func TestHeartbeatManager_Success(t *testing.T) {
	var callCount int32
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&callCount, 1)
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(client.HeartbeatResponse{Cancelled: false})
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	m := NewManager(c, 40*time.Millisecond, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	hbCancel, leaseLost := m.Start(ctx, "task-123", "lease-123")

	// Wait for multiple ticks
	time.Sleep(150 * time.Millisecond)

	// Cancel the heartbeat
	hbCancel()

	// Wait a bit to ensure it actually stopped
	time.Sleep(80 * time.Millisecond)
	countAfterStop := atomic.LoadInt32(&callCount)

	select {
	case <-leaseLost:
		t.Fatal("expected leaseLost to not be closed on normal cancel")
	default:
	}

	if countAfterStop < 2 {
		t.Fatalf("expected at least 2 heartbeats, got %d", countAfterStop)
	}

	// Wait another interval to ensure no more heartbeats were sent
	time.Sleep(80 * time.Millisecond)
	if finalCount := atomic.LoadInt32(&callCount); finalCount != countAfterStop {
		t.Fatalf("goroutine continued sending heartbeats after cancel: was %d, now %d", countAfterStop, finalCount)
	}
}

func TestHeartbeatManager_LeaseExpired_409(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict) // 409 ErrLeaseExpired
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	m := NewManager(c, 30*time.Millisecond, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, leaseLost := m.Start(ctx, "task-123", "lease-123")

	select {
	case <-leaseLost:
		// success: 409 properly detected and leaseLost closed
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for leaseLost channel to close on 409")
	}
}

func TestHeartbeatManager_TaskNotFound_404(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound) // 404 ErrNotFound
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	m := NewManager(c, 30*time.Millisecond, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, leaseLost := m.Start(ctx, "task-123", "lease-123")

	select {
	case <-leaseLost:
		// success: 404 properly detected and leaseLost closed
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for leaseLost channel to close on 404")
	}
}

func TestHeartbeatManager_TaskCancelled(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(client.HeartbeatResponse{Cancelled: true})
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	m := NewManager(c, 30*time.Millisecond, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, leaseLost := m.Start(ctx, "task-123", "lease-123")

	select {
	case <-leaseLost:
		// success
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for leaseLost channel to close on server cancel")
	}
}

func TestHeartbeatManager_TransientErrorRecovery(t *testing.T) {
	var callCount int32
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&callCount, 1)
		if count <= 2 {
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte("temporary database error"))
			return
		}
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(client.HeartbeatResponse{Cancelled: false})
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	m := NewManager(c, 30*time.Millisecond, logger)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	hbCancel, leaseLost := m.Start(ctx, "task-123", "lease-123")
	defer hbCancel()

	// Wait for at least 3 calls
	for i := 0; i < 20; i++ {
		if atomic.LoadInt32(&callCount) >= 3 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	if count := atomic.LoadInt32(&callCount); count < 3 {
		t.Fatalf("expected at least 3 calls despite transient errors, got %d", count)
	}

	// Verify leaseLost channel was NOT closed by transient 500 errors
	select {
	case <-leaseLost:
		t.Fatal("leaseLost should NOT be closed on transient server errors")
	default:
	}
}

func TestHeartbeatManager_ContextCanceled(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(client.HeartbeatResponse{Cancelled: false})
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	m := NewManager(c, 30*time.Millisecond, logger)

	ctx, cancel := context.WithCancel(context.Background())

	_, leaseLost := m.Start(ctx, "task-123", "lease-123")

	// Cancel parent context
	cancel()

	time.Sleep(50 * time.Millisecond)

	select {
	case <-leaseLost:
		t.Fatal("leaseLost should not be closed when parent context is canceled")
	default:
	}
}

func TestHeartbeatManager_IdempotentCancel(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(client.HeartbeatResponse{Cancelled: false})
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	m := NewManager(c, 30*time.Millisecond, logger)

	hbCancel, _ := m.Start(context.Background(), "task-123", "lease-123")

	// Call cancel multiple times in succession to verify no panic
	hbCancel()
	hbCancel()
	hbCancel()
}

func TestHeartbeatManager_InvalidParams(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	m := NewManager(nil, 30*time.Millisecond, logger)

	// Test nil client
	cancel1, lost1 := m.Start(context.Background(), "t1", "l1")
	cancel1()
	select {
	case <-lost1:
	default:
		t.Fatal("expected lost channel to be closed immediately on nil client")
	}

	// Test empty taskID or leaseID
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {})
	defer server.Close()

	mValidClient := NewManager(c, 30*time.Millisecond, logger)
	cancel2, lost2 := mValidClient.Start(context.Background(), "", "lease-123")
	cancel2()
	select {
	case <-lost2:
	default:
		t.Fatal("expected lost channel to be closed immediately on empty taskID")
	}

	cancel3, lost3 := mValidClient.Start(context.Background(), "task-123", "")
	cancel3()
	select {
	case <-lost3:
	default:
		t.Fatal("expected lost channel to be closed immediately on empty leaseID")
	}
}

func TestHeartbeatManager_PreCancelledContext(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	m := NewManager(c, 30*time.Millisecond, logger)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // pre-cancel

	hbCancel, _ := m.Start(ctx, "task-123", "lease-123")
	hbCancel()
}

func TestHeartbeatManager_NoGoroutineLeak(t *testing.T) {
	c, server := setupTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(client.HeartbeatResponse{Cancelled: false})
	})
	defer server.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	m := NewManager(c, 20*time.Millisecond, logger)

	initialGoroutines := runtime.NumGoroutine()

	// Start and cancel 10 heartbeat managers
	for i := 0; i < 10; i++ {
		hbCancel, _ := m.Start(context.Background(), "task-123", "lease-123")
		time.Sleep(30 * time.Millisecond)
		hbCancel()
	}

	// Allow goroutines to exit
	time.Sleep(100 * time.Millisecond)

	finalGoroutines := runtime.NumGoroutine()
	// Goroutine count should not have grown by 10
	if finalGoroutines-initialGoroutines > 3 {
		t.Fatalf("potential goroutine leak: initial=%d, final=%d", initialGoroutines, finalGoroutines)
	}
}
