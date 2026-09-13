package model

import (
    "encoding/json"
    "testing"
    "time"
)

func TestTaskStatus_IsTerminal(t *testing.T) {
    terminalStatuses := []TaskStatus{
        TaskStatusSucceeded,
        TaskStatusFailed,
        TaskStatusTimedOut,
        TaskStatusDeadLettered,
        TaskStatusCancelled,
    }

    for _, status := range terminalStatuses {
        if !status.IsTerminal() {
            t.Errorf("expected status %s to be terminal", status)
        }
    }

    nonTerminalStatuses := []TaskStatus{
        TaskStatusPending,
        TaskStatusQueued,
        TaskStatusLeased,
        TaskStatusRunning,
    }

    for _, status := range nonTerminalStatuses {
        if status.IsTerminal() {
            t.Errorf("expected status %s to NOT be terminal", status)
        }
    }
}

func TestTaskStatus_IsActive(t *testing.T) {
    activeStatuses := []TaskStatus{
        TaskStatusLeased,
        TaskStatusRunning,
    }

    for _, status := range activeStatuses {
        if !status.IsActive() {
            t.Errorf("expected status %s to be active", status)
        }
    }

    nonActiveStatuses := []TaskStatus{
        TaskStatusPending,
        TaskStatusQueued,
        TaskStatusSucceeded,
        TaskStatusFailed,
        TaskStatusTimedOut,
        TaskStatusDeadLettered,
        TaskStatusCancelled,
    }

    for _, status := range nonActiveStatuses {
        if status.IsActive() {
            t.Errorf("expected status %s to NOT be active", status)
        }
    }
}

func TestTask_JSONUnmarshal(t *testing.T) {
    rawJSON := `{
        "id": "e3052601-5231-4824-a713-2d645167b2d5",
        "workflow_id": "b3052601-5231-4824-a713-2d645167b2d4",
        "name": "fetch-data",
        "type": "STANDARD",
        "status": "RUNNING",
        "priority": 5,
        "max_retries": 3,
        "retry_count": 0,
        "timeout_seconds": 60,
        "heartbeat_timeout_seconds": 15,
        "lease_version": 1,
        "rate_limit_key": "api-key",
        "created_at": "2026-09-13T10:00:00Z",
        "updated_at": "2026-09-13T10:00:00Z",
        "payload": {
            "query": "select 1"
        }
    }`

    var task Task
    if err := json.Unmarshal([]byte(rawJSON), &task); err != nil {
        t.Fatalf("failed to unmarshal JSON: %v", err)
    }

    if task.ID != "e3052601-5231-4824-a713-2d645167b2d5" {
        t.Errorf("unexpected ID: %s", task.ID)
    }
    if task.Type != TaskTypeStandard {
        t.Errorf("unexpected Type: %s", task.Type)
    }
    if task.Status != TaskStatusRunning {
        t.Errorf("unexpected Status: %s", task.Status)
    }
    if !task.Status.IsActive() {
        t.Errorf("expected task status to be active")
    }
    if task.Status.IsTerminal() {
        t.Errorf("expected task status to NOT be terminal")
    }
    if task.Payload["query"] != "select 1" {
        t.Errorf("unexpected payload: %v", task.Payload)
    }
    expectedTime, _ := time.Parse(time.RFC3339, "2026-09-13T10:00:00Z")
    if !task.CreatedAt.Equal(expectedTime) {
        t.Errorf("unexpected created_at: %v", task.CreatedAt)
    }
}
