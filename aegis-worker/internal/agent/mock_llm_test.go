package agent

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestMockLLMClient_ReturnsConfiguredResponsesInOrder(t *testing.T) {
	resp1 := CompletionResponse{Content: "Hello, world!"}
	resp2 := CompletionResponse{
		Content: "I will use a tool",
		ToolCalls: []ToolCall{
			{Name: "calculate", Args: map[string]any{"expression": "2 + 2"}},
		},
	}
	resp3 := CompletionResponse{Content: "The answer is 4."}

	mock := NewMockLLMClient(resp1, resp2, resp3)

	ctx := context.Background()

	// Call 1
	r1, err := mock.Complete(ctx, CompletionRequest{
		Messages: []Message{{Role: RoleUser, Content: "Hi"}},
	})
	if err != nil {
		t.Fatalf("unexpected error on call 1: %v", err)
	}
	if r1.Content != resp1.Content {
		t.Errorf("expected %q, got %q", resp1.Content, r1.Content)
	}

	// Call 2
	r2, err := mock.Complete(ctx, CompletionRequest{
		Messages: []Message{
			{Role: RoleUser, Content: "Hi"},
			{Role: RoleAssistant, Content: r1.Content},
			{Role: RoleUser, Content: "Calculate 2 + 2"},
		},
	})
	if err != nil {
		t.Fatalf("unexpected error on call 2: %v", err)
	}
	if r2.Content != resp2.Content {
		t.Errorf("expected %q, got %q", resp2.Content, r2.Content)
	}
	if len(r2.ToolCalls) != 1 || r2.ToolCalls[0].Name != "calculate" {
		t.Errorf("expected tool call to calculate, got: %+v", r2.ToolCalls)
	}

	// Call 3
	r3, err := mock.Complete(ctx, CompletionRequest{
		Messages: []Message{
			{Role: RoleTool, Content: "4"},
		},
	})
	if err != nil {
		t.Fatalf("unexpected error on call 3: %v", err)
	}
	if r3.Content != resp3.Content {
		t.Errorf("expected %q, got %q", resp3.Content, r3.Content)
	}

	// Call 4: exhausted
	_, err = mock.Complete(ctx, CompletionRequest{})
	if !errors.Is(err, ErrNoMoreResponses) {
		t.Errorf("expected ErrNoMoreResponses, got: %v", err)
	}

	// Verify call tracking
	if mock.CallCount() != 4 {
		t.Errorf("expected 4 calls recorded, got %d", mock.CallCount())
	}
	if mock.LastCall() == nil {
		t.Fatal("expected LastCall to return a non-nil request")
	}
}

func TestMockLLMClient_QueueResponseAndErrors(t *testing.T) {
	mock := NewMockLLMClient()
	customErr := errors.New("simulated network failure")

	mock.QueueResponse(CompletionResponse{Content: "Initial step"})
	mock.QueueError(customErr)
	mock.QueueResponse(CompletionResponse{Content: "Recovered step"})

	ctx := context.Background()

	// 1. First response succeeds
	r1, err := mock.Complete(ctx, CompletionRequest{})
	if err != nil || r1.Content != "Initial step" {
		t.Fatalf("expected initial step, got resp: %+v, err: %v", r1, err)
	}

	// 2. Second response returns queued error
	_, err = mock.Complete(ctx, CompletionRequest{})
	if !errors.Is(err, customErr) {
		t.Fatalf("expected custom error, got: %v", err)
	}

	// 3. Third response succeeds after error
	r3, err := mock.Complete(ctx, CompletionRequest{})
	if err != nil || r3.Content != "Recovered step" {
		t.Fatalf("expected recovered step, got resp: %+v, err: %v", r3, err)
	}
}

func TestMockLLMClient_FallbackResponse(t *testing.T) {
	mock := NewMockLLMClient(CompletionResponse{Content: "First"})
	mock.SetFallback(CompletionResponse{Content: "Default Fallback"})

	ctx := context.Background()

	r1, _ := mock.Complete(ctx, CompletionRequest{})
	if r1.Content != "First" {
		t.Errorf("expected First, got %s", r1.Content)
	}

	// Subsequent calls return fallback
	for i := 0; i < 3; i++ {
		r, err := mock.Complete(ctx, CompletionRequest{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if r.Content != "Default Fallback" {
			t.Errorf("expected Default Fallback, got %s", r.Content)
		}
	}
}

func TestMockLLMClient_ContextCancellation(t *testing.T) {
	mock := NewMockLLMClient(CompletionResponse{Content: "Should not be returned"})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel before call

	_, err := mock.Complete(ctx, CompletionRequest{})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}

	// Make sure canceled calls don't consume the queued response
	r, err := mock.Complete(context.Background(), CompletionRequest{})
	if err != nil || r.Content != "Should not be returned" {
		t.Errorf("expected response after valid context, got: %v, err: %v", r, err)
	}
}

func TestMockLLMClient_Reset(t *testing.T) {
	mock := NewMockLLMClient(
		CompletionResponse{Content: "One"},
		CompletionResponse{Content: "Two"},
	)

	ctx := context.Background()
	_, _ = mock.Complete(ctx, CompletionRequest{})
	_, _ = mock.Complete(ctx, CompletionRequest{})

	if mock.CallCount() != 2 {
		t.Fatalf("expected 2 calls, got %d", mock.CallCount())
	}

	// Reset should replay responses from the beginning and clear recorded calls
	mock.Reset()

	if mock.CallCount() != 0 {
		t.Errorf("expected 0 calls after reset, got %d", mock.CallCount())
	}

	r1, err := mock.Complete(ctx, CompletionRequest{})
	if err != nil || r1.Content != "One" {
		t.Errorf("expected One after reset, got: %+v, err: %v", r1, err)
	}
}

func TestMockLLMClient_ConcurrentAccess(t *testing.T) {
	mock := NewMockLLMClient()
	mock.SetFallback(CompletionResponse{Content: "concurrent"})

	var wg sync.WaitGroup
	ctx := context.Background()
	goroutines := 20
	iterations := 50

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				_, _ = mock.Complete(ctx, CompletionRequest{
					Messages: []Message{{Role: RoleUser, Content: "ping"}},
				})
			}
		}()
	}

	wg.Wait()

	expectedCalls := goroutines * iterations
	if mock.CallCount() != expectedCalls {
		t.Errorf("expected %d calls, got %d", expectedCalls, mock.CallCount())
	}
	if len(mock.Calls()) != expectedCalls {
		t.Errorf("expected %d calls in slice, got %d", expectedCalls, len(mock.Calls()))
	}
}
