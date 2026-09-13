package model

import "time"

type Worker struct {
    ID              string    `json:"id"`
    Name            string    `json:"name"`
    Status          string    `json:"status"`
    Capabilities    []string  `json:"capabilities,omitempty"`
    MaxConcurrency  int       `json:"max_concurrency"`
    CurrentTasks    int       `json:"current_tasks"`
    RegisteredAt    time.Time `json:"registered_at"`
    LastHeartbeatAt time.Time `json:"last_heartbeat_at"`
}
