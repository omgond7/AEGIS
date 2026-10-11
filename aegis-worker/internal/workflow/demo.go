package workflow

import (
	"fmt"

	"github.com/omgond7/AEGIS/aegis-worker/internal/client"
)

// Task names in the Agent Demo Workflow
const (
	TaskExtractData   = "extract-data"
	TaskAnalyzeData   = "analyze-data"
	TaskHumanApproval = "human-approval"
	TaskPublishReport = "publish-results"
)

// NewAgentDemoWorkflowRequest builds the canonical 4-task Agent Demo Workflow definition:
//
//	Task 1: extract-data (STANDARD)
//	   │
//	   ▼
//	Task 2: analyze-data (AGENT: multi-tool analysis with calculate and echo)
//	   │
//	   ▼
//	Task 3: human-approval (APPROVAL: suspends while awaiting human approval via API)
//	   │
//	   ▼
//	Task 4: publish-results (STANDARD: publishes verified report)
func NewAgentDemoWorkflowRequest(name string) client.CreateWorkflowRequest {
	if name == "" {
		name = "agent-demo-workflow"
	}

	return client.CreateWorkflowRequest{
		Name:     name,
		Priority: 10,
		Metadata: map[string]any{
			"type":        "agent-demo",
			"description": "End-to-end demo workflow with extraction, AI agent analysis, human approval, and publishing",
		},
		Tasks: []client.CreateTaskRequest{
			// Task 1: Standard task (extract data)
			{
				Name: TaskExtractData,
				Type: "STANDARD",
				Payload: map[string]any{
					"action":  "extract_sales_data",
					"quarter": "Q4-2026",
					"regions": []any{"North", "South", "West"},
					"records": []any{150.0, 320.0, 480.0},
					"count":   3,
				},
			},

			// Task 2: Agent task (analyze data using LLM with tool calls)
			{
				Name:      TaskAnalyzeData,
				Type:      "AGENT",
				DependsOn: []string{TaskExtractData},
				Payload: map[string]any{
					"prompt": "Analyze the extracted sales dataset [150, 320, 480]. Calculate total sales using calculate tool, echo the audit record, and provide final recommendation.",
					"system_prompt": "You are a financial analyst AI agent. Use tools to verify arithmetic and produce executive summaries.",
					"max_iterations": 10,
					"mock_responses": []any{
						// Turn 1: Model calls calculate tool
						map[string]any{
							"content": "Step 1: Calculating sum of sales records: 150 + 320 + 480",
							"tool_calls": []any{
								map[string]any{
									"name": "calculate",
									"args": map[string]any{
										"expression": "150 + 320 + 480",
									},
								},
							},
						},
						// Turn 2: Model calls echo tool
						map[string]any{
							"content": "Step 2: Recording audit verification log for total 950",
							"tool_calls": []any{
								map[string]any{
									"name": "echo",
									"args": map[string]any{
										"message": "AUDIT: Verified Q4 Total Sales = $950,000 across 3 regions",
									},
								},
							},
						},
						// Turn 3: Model returns final synthesized answer
						map[string]any{
							"content": "Analysis Complete: Total sales is 950 across North, South, and West regions. Revenue target reached (+18.7%). Recommended for executive release.",
						},
					},
				},
			},

			// Task 3: Approval task (human reviews analysis)
			{
				Name:      TaskHumanApproval,
				Type:      "APPROVAL",
				DependsOn: []string{TaskAnalyzeData},
				Payload: map[string]any{
					"description":      "Executive review and authorization of Q4 financial analysis before external publication",
					"poll_interval_ms": 20,
				},
			},

			// Task 4: Standard task (publish results)
			{
				Name:      TaskPublishReport,
				Type:      "STANDARD",
				DependsOn: []string{TaskHumanApproval},
				Payload: map[string]any{
					"action":      "publish_sales_report",
					"target":      "executive_portal",
					"status":      "PUBLISHED",
					"visibility":  "INTERNAL_AUDIT",
					"released_by": "human_approved_pipeline",
				},
			},
		},
	}
}

// ExtractAgentAnalysisResult inspects the output from the analyze-data task.
func ExtractAgentAnalysisResult(res map[string]any) (string, error) {
	if res == nil {
		return "", fmt.Errorf("result is nil")
	}
	if content, ok := res["content"].(string); ok && content != "" {
		return content, nil
	}
	if resp, ok := res["response"].(string); ok && resp != "" {
		return resp, nil
	}
	return "", fmt.Errorf("no content or response field found in agent task result: %v", res)
}
