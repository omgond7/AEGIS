package client

type RegisterWorkerRequest struct {
	Name           string   `json:"name"`
	Capabilities   []string `json:"capabilities"`
	MaxConcurrency int      `json:"maxConcurrency"`
}

type ClaimTaskRequest struct {
	WorkerID  string   `json:"workerId"`
	TaskTypes []string `json:"taskTypes,omitempty"`
}

type HeartbeatTaskRequest struct {
	LeaseID string `json:"leaseId"`
}

type HeartbeatResponse struct {
	Cancelled bool `json:"cancelled"`
}

type CompleteTaskRequest struct {
	LeaseID string         `json:"leaseId"`
	Result  map[string]any `json:"result,omitempty"`
}

type StartTaskRequest struct {
	LeaseID string `json:"leaseId"`
}

type FailTaskRequest struct {
	LeaseID      string `json:"leaseId"`
	ErrorMessage string `json:"errorMessage"`
}
