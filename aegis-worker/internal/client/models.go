package client

type RegisterWorkerRequest struct {
	Name           string   `json:"name"`
	Capabilities   []string `json:"capabilities,omitempty"`
	MaxConcurrency int      `json:"max_concurrency"`
}

type ClaimTaskRequest struct {
	WorkerID  string   `json:"worker_id"`
	TaskTypes []string `json:"task_types,omitempty"`
}

type HeartbeatTaskRequest struct {
	LeaseID string `json:"lease_id"`
}

type HeartbeatResponse struct {
	Cancelled bool `json:"cancelled"`
}

type CompleteTaskRequest struct {
	LeaseID string         `json:"lease_id"`
	Result  map[string]any `json:"result,omitempty"`
}

type StartTaskRequest struct {
	LeaseID string `json:"lease_id"`
}

type FailTaskRequest struct {
	LeaseID      string `json:"lease_id"`
	ErrorMessage string `json:"error_message"`
}

type CreateTaskRequest struct {
	Name               string         `json:"name"`
	Type               string         `json:"type,omitempty"`
	Priority           int            `json:"priority,omitempty"`
	Payload            map[string]any `json:"payload,omitempty"`
	DependsOn          []string       `json:"depends_on,omitempty"`
	MaxRetries         *int           `json:"max_retries,omitempty"`
	RateLimitKey       string         `json:"rate_limit_key,omitempty"`
	RateLimitPerSecond *int           `json:"rate_limit_per_second,omitempty"`
}

type DeadLetterResponse struct {
	ID              string         `json:"id"`
	TaskID          string         `json:"task_id"`
	WorkflowID      string         `json:"workflow_id"`
	TaskName        string         `json:"task_name"`
	Reason          string         `json:"reason"`
	LastError       string         `json:"last_error,omitempty"`
	TotalAttempts   int            `json:"total_attempts"`
	OriginalPayload map[string]any `json:"original_payload,omitempty"`
	DeadLetteredAt  string         `json:"dead_lettered_at,omitempty"`
}

type CreateWorkflowRequest struct {
	Name     string              `json:"name"`
	Priority int                 `json:"priority,omitempty"`
	Metadata map[string]any      `json:"metadata,omitempty"`
	Tasks    []CreateTaskRequest `json:"tasks"`
}

type WorkflowResponse struct {
	ID          string         `json:"id"`
	Name        string         `json:"name"`
	Status      string         `json:"status"`
	TotalTasks  int            `json:"total_tasks"`
	Metadata    map[string]any `json:"metadata,omitempty"`
	CreatedAt   string         `json:"created_at"`
	UpdatedAt   string         `json:"updated_at"`
	StartedAt   *string        `json:"started_at,omitempty"`
	CompletedAt *string        `json:"completed_at,omitempty"`
}

type WorkflowTaskResponse struct {
	ID           string         `json:"id"`
	WorkflowID   string         `json:"workflow_id"`
	Name         string         `json:"name"`
	Type         string         `json:"type"`
	Status       string         `json:"status"`
	Priority     int            `json:"priority"`
	Payload      map[string]any `json:"payload,omitempty"`
	Result       map[string]any `json:"result,omitempty"`
	ErrorMessage string         `json:"error_message,omitempty"`
	DependsOn    []string       `json:"depends_on,omitempty"`
	RetryCount   int            `json:"retry_count"`
	MaxRetries   int            `json:"max_retries"`
	CreatedAt    string         `json:"created_at"`
	UpdatedAt    string         `json:"updated_at"`
	StartedAt    *string        `json:"started_at,omitempty"`
	CompletedAt  *string        `json:"completed_at,omitempty"`
}

type WorkflowDetailResponse struct {
	Workflow         WorkflowResponse       `json:"workflow"`
	Tasks            []WorkflowTaskResponse `json:"tasks"`
	TaskStatusCounts map[string]int         `json:"task_status_counts"`
}

type TaskAttemptResponse struct {
	ID            string         `json:"id"`
	TaskID        string         `json:"task_id"`
	WorkerID      string         `json:"worker_id"`
	AttemptNumber int            `json:"attempt_number"`
	Status        string         `json:"status"`
	StartedAt     string         `json:"started_at"`
	CompletedAt   *string        `json:"completed_at,omitempty"`
	Result        map[string]any `json:"result,omitempty"`
	ErrorMessage  string         `json:"error_message,omitempty"`
}
