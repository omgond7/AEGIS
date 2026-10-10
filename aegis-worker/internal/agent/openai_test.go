package agent

import (
	"context"
	"errors"
	"testing"
)

func TestOpenAIClient_ConstructorAndDefaults(t *testing.T) {
	clientDefault := NewOpenAIClient("sk-test", "")
	if clientDefault.Config().Model != "gpt-4o" {
		t.Errorf("expected default model gpt-4o, got %s", clientDefault.Config().Model)
	}
	if clientDefault.Config().BaseURL != "https://api.openai.com/v1" {
		t.Errorf("expected default base URL, got %s", clientDefault.Config().BaseURL)
	}

	clientCustom := NewOpenAIClient("sk-test-custom", "gpt-3.5-turbo")
	if clientCustom.Config().Model != "gpt-3.5-turbo" {
		t.Errorf("expected custom model gpt-3.5-turbo, got %s", clientCustom.Config().Model)
	}
}

func TestOpenAIClient_MissingAPIKeyReturnsError(t *testing.T) {
	client := NewOpenAIClient("", "gpt-4o")
	_, err := client.Complete(context.Background(), CompletionRequest{
		Messages: []Message{{Role: RoleUser, Content: "Hello"}},
	})
	if !errors.Is(err, ErrOpenAINotConfigured) {
		t.Fatalf("expected ErrOpenAINotConfigured, got %v", err)
	}
}

func TestOpenAIClient_ContextCancellation(t *testing.T) {
	client := NewOpenAIClient("sk-valid-key", "gpt-4o")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := client.Complete(ctx, CompletionRequest{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestOpenAIClient_CompleteStub(t *testing.T) {
	client := NewOpenAIClient("sk-valid-key", "gpt-4o")
	resp, err := client.Complete(context.Background(), CompletionRequest{
		Messages: []Message{{Role: RoleUser, Content: "Hello"}},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Content == "" {
		t.Error("expected non-empty stub response content")
	}
}
