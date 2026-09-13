package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/kelseyhightower/envconfig"
)

// Config holds the configuration parameters for the AEGIS Go worker process.
// Values are loaded from environment variables following 12-factor application principles.
type Config struct {
	ServerURL         string        `envconfig:"AEGIS_SERVER_URL" default:"http://localhost:8080"`
	WorkerName        string        `envconfig:"AEGIS_WORKER_NAME" default:"worker"`
	MaxConcurrency    int           `envconfig:"AEGIS_WORKER_MAX_CONCURRENCY" default:"5"`
	PollInterval      time.Duration `envconfig:"AEGIS_WORKER_POLL_INTERVAL" default:"1s"`
	HeartbeatInterval time.Duration `envconfig:"AEGIS_WORKER_HEARTBEAT_INTERVAL" default:"10s"`
	TaskTypes         string        `envconfig:"AEGIS_WORKER_TASK_TYPES" default:"STANDARD,AGENT,APPROVAL"`
	ShutdownTimeout   time.Duration `envconfig:"AEGIS_WORKER_SHUTDOWN_TIMEOUT" default:"30s"`
	LLMProvider       string        `envconfig:"AEGIS_LLM_PROVIDER" default:"mock"`
	LLMApiKey         string        `envconfig:"AEGIS_LLM_API_KEY" default:""`
	LLMModel          string        `envconfig:"AEGIS_LLM_MODEL" default:"gpt-4"`
	LogLevel          string        `envconfig:"AEGIS_LOG_LEVEL" default:"info"`
}

// Load populates a new Config instance from environment variables with sensible defaults.
func Load() (*Config, error) {
	var cfg Config
	if err := envconfig.Process("", &cfg); err != nil {
		return nil, fmt.Errorf("loading config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validating config: %w", err)
	}

	return &cfg, nil
}

// Validate ensures all configuration parameters conform to operational bounds.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.ServerURL) == "" {
		return fmt.Errorf("server URL must not be empty")
	}
	if strings.TrimSpace(c.WorkerName) == "" {
		return fmt.Errorf("worker name must not be empty")
	}
	if c.MaxConcurrency <= 0 {
		return fmt.Errorf("max concurrency must be greater than zero, got %d", c.MaxConcurrency)
	}
	if c.PollInterval <= 0 {
		return fmt.Errorf("poll interval must be greater than zero, got %v", c.PollInterval)
	}
	if c.HeartbeatInterval <= 0 {
		return fmt.Errorf("heartbeat interval must be greater than zero, got %v", c.HeartbeatInterval)
	}
	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("shutdown timeout must be greater than zero, got %v", c.ShutdownTimeout)
	}
	return nil
}

// TaskTypeList returns the configured task types as a trimmed slice of strings.
func (c *Config) TaskTypeList() []string {
	if strings.TrimSpace(c.TaskTypes) == "" {
		return nil
	}
	parts := strings.Split(c.TaskTypes, ",")
	res := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			res = append(res, trimmed)
		}
	}
	return res
}

// String implements fmt.Stringer to ensure sensitive fields like LLMApiKey are never logged.
func (c *Config) String() string {
	maskedKey := ""
	if c.LLMApiKey != "" {
		maskedKey = "[REDACTED]"
	}

	return fmt.Sprintf("Config{ServerURL: %s, WorkerName: %s, MaxConcurrency: %d, "+
		"PollInterval: %v, HeartbeatInterval: %v, TaskTypes: %s, ShutdownTimeout: %v, "+
		"LLMProvider: %s, LLMApiKey: %s, LLMModel: %s, LogLevel: %s}",
		c.ServerURL, c.WorkerName, c.MaxConcurrency,
		c.PollInterval, c.HeartbeatInterval, c.TaskTypes, c.ShutdownTimeout,
		c.LLMProvider, maskedKey, c.LLMModel, c.LogLevel)
}
