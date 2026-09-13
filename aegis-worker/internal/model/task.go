package model

import "time"

type Task struct {
    ID                      string         `json:"id"`
    WorkflowID              string         `json:"workflow_id"`
    Name                    string         `json:"name"`
    Type                    TaskType       `json:"type"`
    Status                  TaskStatus     `json:"status"`
    Priority                int            `json:"priority"`
    Payload                 map[string]any `json:"payload,omitempty"`
    Result                  map[string]any `json:"result,omitempty"`
    MaxRetries              int            `json:"max_retries"`
    RetryCount              int            `json:"retry_count"`
    TimeoutSeconds          int            `json:"timeout_seconds"`
    HeartbeatTimeoutSeconds int            `json:"heartbeat_timeout_seconds"`
    WorkerID                string         `json:"worker_id,omitempty"`
    LeaseID                 string         `json:"lease_id,omitempty"`
    LeaseExpiresAt          *time.Time     `json:"lease_expires_at,omitempty"`
    LeaseVersion            int            `json:"lease_version"`
    RateLimitKey            string         `json:"rate_limit_key,omitempty"`
    IdempotencyKey          string         `json:"idempotency_key,omitempty"`
    CreatedAt               time.Time      `json:"created_at"`
    UpdatedAt               time.Time      `json:"updated_at"`
    QueuedAt                *time.Time     `json:"queued_at,omitempty"`
    StartedAt               *time.Time     `json:"started_at,omitempty"`
    CompletedAt             *time.Time     `json:"completed_at,omitempty"`
    ErrorMessage            string         `json:"error_message,omitempty"`
}
