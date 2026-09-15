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
