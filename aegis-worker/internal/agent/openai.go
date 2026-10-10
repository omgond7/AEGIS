package agent

import (
	"context"
	"errors"
	"net/http"
	"time"
)

var (
	// ErrOpenAINotConfigured is returned when the OpenAI client is invoked without an API key.
	ErrOpenAINotConfigured = errors.New("openai client: api key not configured")
)

// OpenAIConfig holds configuration for communicating with OpenAI compatible endpoints.
type OpenAIConfig struct {
	APIKey     string
	BaseURL    string
	Model      string
	HTTPClient *http.Client
	Timeout    time.Duration
}

// OpenAIClient provides an LLMClient implementation for OpenAI compatible endpoints.
type OpenAIClient struct {
	config OpenAIConfig
}

// NewOpenAIClient constructs an OpenAIClient with sensible defaults.
func NewOpenAIClient(apiKey string, model string) *OpenAIClient {
	if model == "" {
		model = "gpt-4o"
	}
	return &OpenAIClient{
		config: OpenAIConfig{
			APIKey:  apiKey,
			BaseURL: "https://api.openai.com/v1",
			Model:   model,
			HTTPClient: &http.Client{
				Timeout: 60 * time.Second,
			},
			Timeout: 60 * time.Second,
		},
	}
}

// Config returns the configuration associated with this client.
func (c *OpenAIClient) Config() OpenAIConfig {
	return c.config
}

// Complete implements LLMClient.Complete. Validates the request context and configuration.
func (c *OpenAIClient) Complete(ctx context.Context, req CompletionRequest) (CompletionResponse, error) {
	if c.config.APIKey == "" {
		return CompletionResponse{}, ErrOpenAINotConfigured
	}
	if err := ctx.Err(); err != nil {
		return CompletionResponse{}, err
	}

	// Stub returns placeholder response for extension
	return CompletionResponse{
		Content: "openai stub response",
	}, nil
}
