package model

type TaskStatus string

const (
    TaskStatusPending      TaskStatus = "PENDING"
    TaskStatusQueued       TaskStatus = "QUEUED"
    TaskStatusLeased       TaskStatus = "LEASED"
    TaskStatusRunning      TaskStatus = "RUNNING"
    TaskStatusSucceeded    TaskStatus = "SUCCEEDED"
    TaskStatusFailed       TaskStatus = "FAILED"
    TaskStatusTimedOut     TaskStatus = "TIMED_OUT"
    TaskStatusDeadLettered TaskStatus = "DEAD_LETTERED"
    TaskStatusCancelled    TaskStatus = "CANCELLED"
)

func (s TaskStatus) IsTerminal() bool {
    return s == TaskStatusSucceeded || s == TaskStatusFailed ||
        s == TaskStatusTimedOut || s == TaskStatusDeadLettered ||
        s == TaskStatusCancelled
}

func (s TaskStatus) IsActive() bool {
    return s == TaskStatusLeased || s == TaskStatusRunning
}

type TaskType string

const (
    TaskTypeStandard TaskType = "STANDARD"
    TaskTypeAgent    TaskType = "AGENT"
    TaskTypeApproval TaskType = "APPROVAL"
)

type WorkerStatus string

const (
    WorkerStatusActive   WorkerStatus = "ACTIVE"
    WorkerStatusDraining WorkerStatus = "DRAINING"
    WorkerStatusOffline  WorkerStatus = "OFFLINE"
)
