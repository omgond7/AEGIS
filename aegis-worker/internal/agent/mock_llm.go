package agent

import (
	"context"
	"errors"
	"sync"
)

var (
	// ErrNoMoreResponses is returned when Complete is invoked after all configured responses have been consumed.
	ErrNoMoreResponses = errors.New("mock llm: no more responses configured")
)

// MockResponse represents a pre-configured response or error to be returned by MockLLMClient.
type MockResponse struct {
	Response CompletionResponse
	Err      error
}

// MockLLMClient implements LLMClient for testing, returning configured responses in sequence.
type MockLLMClient struct {
	mu           sync.Mutex
	responses    []MockResponse
	currentIndex int
	calls        []CompletionRequest
	fallbackResp *CompletionResponse
}

// NewMockLLMClient creates a new MockLLMClient initialized with sequential completion responses.
func NewMockLLMClient(responses ...CompletionResponse) *MockLLMClient {
	mockResponses := make([]MockResponse, len(responses))
	for i, r := range responses {
		mockResponses[i] = MockResponse{Response: r}
	}
	return &MockLLMClient{
		responses: mockResponses,
		calls:     make([]CompletionRequest, 0),
	}
}

// QueueResponse appends a successful completion response to the return queue.
func (m *MockLLMClient) QueueResponse(resp CompletionResponse) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.responses = append(m.responses, MockResponse{Response: resp})
}

// QueueError appends an error to the return queue.
func (m *MockLLMClient) QueueError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.responses = append(m.responses, MockResponse{Err: err})
}

// SetFallback sets a fallback response returned when all queued responses are exhausted.
func (m *MockLLMClient) SetFallback(resp CompletionResponse) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fallbackResp = &resp
}

// Complete returns the next configured response or error in sequence and records the request.
func (m *MockLLMClient) Complete(ctx context.Context, req CompletionRequest) (CompletionResponse, error) {
	if err := ctx.Err(); err != nil {
		return CompletionResponse{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.calls = append(m.calls, req)

	if m.currentIndex < len(m.responses) {
		item := m.responses[m.currentIndex]
		m.currentIndex++
		return item.Response, item.Err
	}

	if m.fallbackResp != nil {
		return *m.fallbackResp, nil
	}

	return CompletionResponse{}, ErrNoMoreResponses
}

// Calls returns a copy of all completion requests received so far.
func (m *MockLLMClient) Calls() []CompletionRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]CompletionRequest, len(m.calls))
	copy(result, m.calls)
	return result
}

// CallCount returns the total number of Complete invocations received.
func (m *MockLLMClient) CallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.calls)
}

// LastCall returns the most recent CompletionRequest, or nil if no calls were made.
func (m *MockLLMClient) LastCall() *CompletionRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.calls) == 0 {
		return nil
	}
	req := m.calls[len(m.calls)-1]
	return &req
}

// Reset clears recorded calls and resets the response index.
func (m *MockLLMClient) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.currentIndex = 0
	m.calls = make([]CompletionRequest, 0)
}
