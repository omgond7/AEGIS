package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func clearEnv(t *testing.T) {
	t.Helper()
	vars := []string{
		"AEGIS_SERVER_URL",
		"AEGIS_WORKER_NAME",
		"AEGIS_WORKER_MAX_CONCURRENCY",
		"AEGIS_WORKER_POLL_INTERVAL",
		"AEGIS_WORKER_HEARTBEAT_INTERVAL",
		"AEGIS_WORKER_TASK_TYPES",
		"AEGIS_WORKER_SHUTDOWN_TIMEOUT",
		"AEGIS_LLM_PROVIDER",
		"AEGIS_LLM_API_KEY",
		"AEGIS_LLM_MODEL",
		"AEGIS_LOG_LEVEL",
	}
	for _, v := range vars {
		if err := os.Unsetenv(v); err != nil {
			t.Fatalf("failed to unset env %s: %v", v, err)
		}
	}
}

func TestLoad_Defaults(t *testing.T) {
	clearEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if cfg.ServerURL != "http://localhost:8080" {
		t.Errorf("expected default ServerURL 'http://localhost:8080', got '%s'", cfg.ServerURL)
	}
	if cfg.WorkerName != "worker" {
		t.Errorf("expected default WorkerName 'worker', got '%s'", cfg.WorkerName)
	}
	if cfg.MaxConcurrency != 5 {
		t.Errorf("expected default MaxConcurrency 5, got %d", cfg.MaxConcurrency)
	}
	if cfg.PollInterval != 1*time.Second {
		t.Errorf("expected default PollInterval 1s, got %v", cfg.PollInterval)
	}
	if cfg.HeartbeatInterval != 10*time.Second {
		t.Errorf("expected default HeartbeatInterval 10s, got %v", cfg.HeartbeatInterval)
	}
	if cfg.TaskTypes != "STANDARD,AGENT,APPROVAL" {
		t.Errorf("expected default TaskTypes 'STANDARD,AGENT,APPROVAL', got '%s'", cfg.TaskTypes)
	}
	if cfg.ShutdownTimeout != 30*time.Second {
		t.Errorf("expected default ShutdownTimeout 30s, got %v", cfg.ShutdownTimeout)
	}
	if cfg.LLMProvider != "mock" {
		t.Errorf("expected default LLMProvider 'mock', got '%s'", cfg.LLMProvider)
	}
	if cfg.LLMApiKey != "" {
		t.Errorf("expected default LLMApiKey to be empty, got '%s'", cfg.LLMApiKey)
	}
	if cfg.LLMModel != "gpt-4" {
		t.Errorf("expected default LLMModel 'gpt-4', got '%s'", cfg.LLMModel)
	}
	if cfg.LogLevel != "info" {
		t.Errorf("expected default LogLevel 'info', got '%s'", cfg.LogLevel)
	}
}

func TestLoad_CustomEnv(t *testing.T) {
	clearEnv(t)

	t.Setenv("AEGIS_SERVER_URL", "http://aegis.prod.internal:8080")
	t.Setenv("AEGIS_WORKER_NAME", "worker-node-42")
	t.Setenv("AEGIS_WORKER_MAX_CONCURRENCY", "16")
	t.Setenv("AEGIS_WORKER_POLL_INTERVAL", "500ms")
	t.Setenv("AEGIS_WORKER_HEARTBEAT_INTERVAL", "5s")
	t.Setenv("AEGIS_WORKER_TASK_TYPES", "AGENT,SPECIALIZED")
	t.Setenv("AEGIS_WORKER_SHUTDOWN_TIMEOUT", "15s")
	t.Setenv("AEGIS_LLM_PROVIDER", "openai")
	t.Setenv("AEGIS_LLM_API_KEY", "sk-secret-test-key-12345")
	t.Setenv("AEGIS_LLM_MODEL", "gpt-4o")
	t.Setenv("AEGIS_LOG_LEVEL", "debug")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected no error loading custom env, got: %v", err)
	}

	if cfg.ServerURL != "http://aegis.prod.internal:8080" {
		t.Errorf("unexpected ServerURL: %s", cfg.ServerURL)
	}
	if cfg.WorkerName != "worker-node-42" {
		t.Errorf("unexpected WorkerName: %s", cfg.WorkerName)
	}
	if cfg.MaxConcurrency != 16 {
		t.Errorf("unexpected MaxConcurrency: %d", cfg.MaxConcurrency)
	}
	if cfg.PollInterval != 500*time.Millisecond {
		t.Errorf("unexpected PollInterval: %v", cfg.PollInterval)
	}
	if cfg.HeartbeatInterval != 5*time.Second {
		t.Errorf("unexpected HeartbeatInterval: %v", cfg.HeartbeatInterval)
	}
	if cfg.TaskTypes != "AGENT,SPECIALIZED" {
		t.Errorf("unexpected TaskTypes: %s", cfg.TaskTypes)
	}
	if cfg.ShutdownTimeout != 15*time.Second {
		t.Errorf("unexpected ShutdownTimeout: %v", cfg.ShutdownTimeout)
	}
	if cfg.LLMProvider != "openai" {
		t.Errorf("unexpected LLMProvider: %s", cfg.LLMProvider)
	}
	if cfg.LLMApiKey != "sk-secret-test-key-12345" {
		t.Errorf("unexpected LLMApiKey: %s", cfg.LLMApiKey)
	}
	if cfg.LLMModel != "gpt-4o" {
		t.Errorf("unexpected LLMModel: %s", cfg.LLMModel)
	}
	if cfg.LogLevel != "debug" {
		t.Errorf("unexpected LogLevel: %s", cfg.LogLevel)
	}
}

func TestLoad_InvalidDuration(t *testing.T) {
	clearEnv(t)
	t.Setenv("AEGIS_WORKER_POLL_INTERVAL", "invalid-duration-value")

	_, err := Load()
	if err == nil {
		t.Fatal("expected error parsing invalid duration, got nil")
	}
}

func TestConfig_Validation(t *testing.T) {
	tests := []struct {
		name      string
		modify    func(c *Config)
		expectErr bool
	}{
		{
			name: "Valid defaults",
			modify: func(c *Config) {},
			expectErr: false,
		},
		{
			name: "Empty ServerURL",
			modify: func(c *Config) { c.ServerURL = "   " },
			expectErr: true,
		},
		{
			name: "Empty WorkerName",
			modify: func(c *Config) { c.WorkerName = "" },
			expectErr: true,
		},
		{
			name: "Zero MaxConcurrency",
			modify: func(c *Config) { c.MaxConcurrency = 0 },
			expectErr: true,
		},
		{
			name: "Negative MaxConcurrency",
			modify: func(c *Config) { c.MaxConcurrency = -2 },
			expectErr: true,
		},
		{
			name: "Zero PollInterval",
			modify: func(c *Config) { c.PollInterval = 0 },
			expectErr: true,
		},
		{
			name: "Negative HeartbeatInterval",
			modify: func(c *Config) { c.HeartbeatInterval = -5 * time.Second },
			expectErr: true,
		},
		{
			name: "Zero ShutdownTimeout",
			modify: func(c *Config) { c.ShutdownTimeout = 0 },
			expectErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &Config{
				ServerURL:         "http://localhost:8080",
				WorkerName:        "worker-test",
				MaxConcurrency:    5,
				PollInterval:      1 * time.Second,
				HeartbeatInterval: 10 * time.Second,
				ShutdownTimeout:   30 * time.Second,
			}
			tt.modify(cfg)
			err := cfg.Validate()
			if tt.expectErr && err == nil {
				t.Errorf("expected validation error but got nil")
			}
			if !tt.expectErr && err != nil {
				t.Errorf("expected no validation error, got: %v", err)
			}
		})
	}
}

func TestConfig_TaskTypeList(t *testing.T) {
	cfg := &Config{
		TaskTypes: " STANDARD , AGENT, APPROVAL ",
	}
	types := cfg.TaskTypeList()
	if len(types) != 3 {
		t.Fatalf("expected 3 task types, got %d", len(types))
	}
	expected := []string{"STANDARD", "AGENT", "APPROVAL"}
	for i, v := range expected {
		if types[i] != v {
			t.Errorf("expected type %s at index %d, got %s", v, i, types[i])
		}
	}

	emptyCfg := &Config{TaskTypes: "  "}
	if len(emptyCfg.TaskTypeList()) != 0 {
		t.Errorf("expected empty slice for blank TaskTypes, got %v", emptyCfg.TaskTypeList())
	}
}

func TestConfig_String_Redaction(t *testing.T) {
	secretKey := "super-secret-sensitive-api-token"
	cfg := &Config{
		ServerURL:         "http://localhost:8080",
		WorkerName:        "worker-1",
		MaxConcurrency:    5,
		PollInterval:      1 * time.Second,
		HeartbeatInterval: 10 * time.Second,
		ShutdownTimeout:   30 * time.Second,
		LLMApiKey:         secretKey,
	}

	str := cfg.String()
	if strings.Contains(str, secretKey) {
		t.Fatalf("CRITICAL SECURITY VIOLATION: sensitive LLMApiKey was exposed in String() output: %s", str)
	}
	if !strings.Contains(str, "[REDACTED]") {
		t.Errorf("expected LLMApiKey to be replaced with '[REDACTED]', got: %s", str)
	}

	// When LLMApiKey is empty
	cfgEmpty := &Config{
		ServerURL:  "http://localhost:8080",
		WorkerName: "worker-1",
	}
	strEmpty := cfgEmpty.String()
	if strings.Contains(strEmpty, "[REDACTED]") {
		t.Errorf("did not expect [REDACTED] when LLMApiKey is empty, got: %s", strEmpty)
	}
}
