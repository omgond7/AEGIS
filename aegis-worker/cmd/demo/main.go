package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
	"github.com/omgond7/AEGIS/aegis-worker/internal/workflow"
)

func main() {
	serverURL := flag.String("server", "http://localhost:8080", "AEGIS server URL")
	workflowName := flag.String("name", "agent-demo-financial-q4", "Name for demo workflow")
	autoApprove := flag.Bool("auto-approve", true, "Automatically submit human approval via API when task 3 is ready")
	pollInterval := flag.Duration("poll", 1*time.Second, "Interval for polling workflow state")
	timeout := flag.Duration("timeout", 60*time.Second, "Max duration to wait for workflow completion")
	flag.Parse()

	if envURL := os.Getenv("AEGIS_SERVER_URL"); envURL != "" && *serverURL == "http://localhost:8080" {
		*serverURL = envURL
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	fmt.Println("==================================================================")
	fmt.Println("             AEGIS AGENT DEMO WORKFLOW RUNNER                     ")
	fmt.Println("==================================================================")
	fmt.Printf("Server URL:      %s\n", *serverURL)
	fmt.Printf("Workflow Name:   %s\n", *workflowName)
	fmt.Printf("Auto Approve:    %v\n", *autoApprove)
	fmt.Println("------------------------------------------------------------------")

	c := client.NewServerClient(*serverURL, logger)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	// 1. Submit the 4-task demo workflow definition
	req := workflow.NewAgentDemoWorkflowRequest(*workflowName)
	fmt.Printf("[1/4] Submitting Agent Demo Workflow (%d tasks)...\n", len(req.Tasks))
	for i, t := range req.Tasks {
		fmt.Printf("      - Task %d: %-16s [Type: %-8s] (Depends on: %v)\n", i+1, t.Name, t.Type, t.DependsOn)
	}

	detail, err := c.CreateWorkflow(ctx, req)
	if err != nil {
		fmt.Printf("Error creating workflow: %v\n", err)
		os.Exit(1)
	}

	wfID := detail.Workflow.ID
	fmt.Printf("Workflow created successfully! Workflow ID: %s\n\n", wfID)

	// 2. Start the workflow to queue root task
	fmt.Println("[2/4] Starting workflow execution...")
	if err := c.StartWorkflow(ctx, wfID); err != nil {
		fmt.Printf("Error starting workflow: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("Workflow started! Monitoring task execution progress...")

	// 3. Monitor progression and handle human approval gate
	var approvedTask bool
	startTime := time.Now()
	ticker := time.NewTicker(*pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			fmt.Printf("Timeout or context cancelled waiting for workflow: %v\n", ctx.Err())
			os.Exit(1)

		case <-ticker.C:
			current, err := c.GetWorkflow(ctx, wfID)
			if err != nil {
				fmt.Printf("Warning: failed to query workflow status: %v\n", err)
				continue
			}

			fmt.Printf("\r[%02.0fs] Workflow Status: %-10s | Tasks: ",
				time.Since(startTime).Seconds(), current.Workflow.Status)
			for _, t := range current.Tasks {
				fmt.Printf("%s:%s ", t.Name, t.Status)
			}
			fmt.Println()

			// Check if Task 2 (analyze-data) has completed and display visible agent results
			for _, t := range current.Tasks {
				if t.Name == workflow.TaskAnalyzeData && t.Status == "SUCCEEDED" {
					if content, err := workflow.ExtractAgentAnalysisResult(t.Result); err == nil {
						fmt.Printf("\n>>> [AGENT OUTPUT] Task '%s' completed with analysis:\n%s\n\n", t.Name, content)
					}
				}
			}

			// Check if Task 3 (human-approval) is active and requires approval
			for _, t := range current.Tasks {
				if t.Name == workflow.TaskHumanApproval && (t.Status == "RUNNING" || t.Status == "LEASED" || t.Status == "QUEUED") && !approvedTask {
					if *autoApprove {
						fmt.Printf("\n[3/4] Human-in-the-Loop Gate Reached! Approving task '%s' (ID: %s)...\n", t.Name, t.ID)
						_, err := c.ApproveTask(ctx, t.ID)
						if err != nil {
							fmt.Printf("Warning: error submitting approval: %v\n", err)
						} else {
							fmt.Println("Human approval submitted successfully via API (POST /api/v1/tasks/{id}/approve)!")
							approvedTask = true
						}
					}
				}
			}

			// If workflow reached terminal state
			if current.Workflow.Status == "COMPLETED" {
				fmt.Println("\n==================================================================")
				fmt.Println("             DEMO WORKFLOW COMPLETED SUCCESSFULLY                 ")
				fmt.Println("==================================================================")
				fmt.Printf("Duration: %v\n", time.Since(startTime).Round(time.Millisecond))
				for _, t := range current.Tasks {
					fmt.Printf("- %-16s [%-8s] Status: %-10s\n", t.Name, t.Type, t.Status)
				}
				fmt.Println("==================================================================")
				return
			} else if current.Workflow.Status == "FAILED" || current.Workflow.Status == "CANCELLED" {
				fmt.Printf("\nWorkflow ended in terminal state: %s\n", current.Workflow.Status)
				os.Exit(1)
			}
		}
	}
}
