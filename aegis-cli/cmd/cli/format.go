package main

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"
)

// WorkflowResponse mirrors com.aegis.dto.response.WorkflowResponse
type WorkflowResponse struct {
	ID          string         `json:"id"`
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Status      string         `json:"status"`
	Priority    int            `json:"priority"`
	Metadata    map[string]any `json:"metadata,omitempty"`
	CreatedAt   *time.Time     `json:"created_at,omitempty"`
	UpdatedAt   *time.Time     `json:"updated_at,omitempty"`
	StartedAt   *time.Time     `json:"started_at,omitempty"`
	CompletedAt *time.Time     `json:"completed_at,omitempty"`
	TotalTasks  int            `json:"total_tasks"`
}

// TaskResponse mirrors com.aegis.dto.response.TaskResponse
type TaskResponse struct {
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
	CreatedAt    *time.Time     `json:"created_at,omitempty"`
	UpdatedAt    *time.Time     `json:"updated_at,omitempty"`
	StartedAt    *time.Time     `json:"started_at,omitempty"`
	CompletedAt  *time.Time     `json:"completed_at,omitempty"`
}

// WorkflowDetailResponse mirrors com.aegis.dto.response.WorkflowDetailResponse
type WorkflowDetailResponse struct {
	Workflow         WorkflowResponse `json:"workflow"`
	Tasks            []TaskResponse   `json:"tasks"`
	TaskStatusCounts map[string]int   `json:"task_status_counts,omitempty"`
}

// WorkerResponse mirrors com.aegis.dto.response.WorkerResponse
type WorkerResponse struct {
	ID              string     `json:"id"`
	Name            string     `json:"name"`
	Status          string     `json:"status"`
	Capabilities    []string   `json:"capabilities"`
	MaxConcurrency  int        `json:"max_concurrency"`
	CurrentTasks    int        `json:"current_tasks"`
	RegisteredAt    *time.Time `json:"registered_at,omitempty"`
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at,omitempty"`
}

// DeadLetterResponse mirrors com.aegis.dto.response.DeadLetterResponse
type DeadLetterResponse struct {
	ID              string         `json:"id"`
	TaskID          string         `json:"task_id"`
	WorkflowID      string         `json:"workflow_id"`
	TaskName        string         `json:"task_name"`
	Reason          string         `json:"reason"`
	LastError       string         `json:"last_error,omitempty"`
	TotalAttempts   int            `json:"total_attempts"`
	OriginalPayload map[string]any `json:"original_payload,omitempty"`
	DeadLetteredAt  *time.Time     `json:"dead_lettered_at,omitempty"`
}

func formatTime(t *time.Time) string {
	if t == nil || t.IsZero() {
		return "-"
	}
	return t.Format(time.RFC3339)
}

func printJSON(out io.Writer, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, string(data))
	return err
}

func PrintWorkflowList(out io.Writer, format string, workflows []WorkflowResponse) error {
	if format == "json" {
		return printJSON(out, workflows)
	}

	if len(workflows) == 0 {
		fmt.Fprintln(out, "No workflows found.")
		return nil
	}

	w := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "WORKFLOW ID\tNAME\tSTATUS\tPRIORITY\tTASKS\tCREATED")
	for _, wf := range workflows {
		fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%d\t%s\n",
			wf.ID, wf.Name, wf.Status, wf.Priority, wf.TotalTasks, formatTime(wf.CreatedAt))
	}
	return w.Flush()
}

func PrintWorkflowDetail(out io.Writer, format string, detail *WorkflowDetailResponse) error {
	if format == "json" {
		return printJSON(out, detail)
	}

	wf := detail.Workflow
	fmt.Fprintf(out, "Workflow ID:   %s\n", wf.ID)
	fmt.Fprintf(out, "Name:          %s\n", wf.Name)
	if wf.Description != "" {
		fmt.Fprintf(out, "Description:   %s\n", wf.Description)
	}
	fmt.Fprintf(out, "Status:        %s\n", wf.Status)
	fmt.Fprintf(out, "Priority:      %d\n", wf.Priority)
	fmt.Fprintf(out, "Total Tasks:   %d\n", wf.TotalTasks)
	fmt.Fprintf(out, "Created At:    %s\n", formatTime(wf.CreatedAt))
	if wf.StartedAt != nil {
		fmt.Fprintf(out, "Started At:    %s\n", formatTime(wf.StartedAt))
	}
	if wf.CompletedAt != nil {
		fmt.Fprintf(out, "Completed At:  %s\n", formatTime(wf.CompletedAt))
	}

	if len(detail.TaskStatusCounts) > 0 {
		counts := make([]string, 0, len(detail.TaskStatusCounts))
		for status, count := range detail.TaskStatusCounts {
			counts = append(counts, fmt.Sprintf("%s: %d", status, count))
		}
		fmt.Fprintf(out, "Status Counts: %s\n", strings.Join(counts, ", "))
	}

	if len(detail.Tasks) > 0 {
		fmt.Fprintln(out, "\nTasks:")
		return PrintTaskList(out, "table", detail.Tasks)
	}
	return nil
}

func PrintSingleWorkflow(out io.Writer, format string, wf *WorkflowResponse) error {
	if format == "json" {
		return printJSON(out, wf)
	}

	fmt.Fprintf(out, "Workflow ID:   %s\n", wf.ID)
	fmt.Fprintf(out, "Name:          %s\n", wf.Name)
	fmt.Fprintf(out, "Status:        %s\n", wf.Status)
	fmt.Fprintf(out, "Priority:      %d\n", wf.Priority)
	fmt.Fprintf(out, "Total Tasks:   %d\n", wf.TotalTasks)
	fmt.Fprintf(out, "Created At:    %s\n", formatTime(wf.CreatedAt))
	return nil
}

func PrintTaskList(out io.Writer, format string, tasks []TaskResponse) error {
	if format == "json" {
		return printJSON(out, tasks)
	}

	if len(tasks) == 0 {
		fmt.Fprintln(out, "No tasks found.")
		return nil
	}

	w := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "TASK ID\tNAME\tTYPE\tSTATUS\tRETRIES\tDEPENDS ON")
	for _, t := range tasks {
		deps := "-"
		if len(t.DependsOn) > 0 {
			deps = strings.Join(t.DependsOn, ",")
		}
		retries := fmt.Sprintf("%d/%d", t.RetryCount, t.MaxRetries)
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n",
			t.ID, t.Name, t.Type, t.Status, retries, deps)
	}
	return w.Flush()
}

func PrintWorkerList(out io.Writer, format string, workers []WorkerResponse) error {
	if format == "json" {
		return printJSON(out, workers)
	}

	if len(workers) == 0 {
		fmt.Fprintln(out, "No workers found.")
		return nil
	}

	w := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "WORKER ID\tNAME\tSTATUS\tLOAD\tCAPABILITIES\tLAST HEARTBEAT")
	for _, wrk := range workers {
		caps := "-"
		if len(wrk.Capabilities) > 0 {
			caps = strings.Join(wrk.Capabilities, ",")
		}
		load := fmt.Sprintf("%d/%d", wrk.CurrentTasks, wrk.MaxConcurrency)
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n",
			wrk.ID, wrk.Name, wrk.Status, load, caps, formatTime(wrk.LastHeartbeatAt))
	}
	return w.Flush()
}

func PrintDLQList(out io.Writer, format string, dlqs []DeadLetterResponse) error {
	if format == "json" {
		return printJSON(out, dlqs)
	}

	if len(dlqs) == 0 {
		fmt.Fprintln(out, "No dead-lettered tasks found.")
		return nil
	}

	w := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "DLQ ID\tTASK ID\tWORKFLOW ID\tTASK NAME\tATTEMPTS\tREASON\tDEAD LETTERED")
	for _, dlq := range dlqs {
		reason := dlq.Reason
		if len(reason) > 30 {
			reason = reason[:27] + "..."
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%s\t%s\n",
			dlq.ID, dlq.TaskID, dlq.WorkflowID, dlq.TaskName, dlq.TotalAttempts, reason, formatTime(dlq.DeadLetteredAt))
	}
	return w.Flush()
}
