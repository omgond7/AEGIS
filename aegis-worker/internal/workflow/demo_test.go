package workflow

import (
	"testing"
)

func TestNewAgentDemoWorkflowRequest(t *testing.T) {
	req := NewAgentDemoWorkflowRequest("q4-financial-demo")

	if req.Name != "q4-financial-demo" {
		t.Errorf("expected workflow name 'q4-financial-demo', got %q", req.Name)
	}

	if len(req.Tasks) != 4 {
		t.Fatalf("expected 4 tasks in demo workflow, got %d", len(req.Tasks))
	}

	// Task 1: extract-data (STANDARD)
	t1 := req.Tasks[0]
	if t1.Name != TaskExtractData || t1.Type != "STANDARD" {
		t.Errorf("task 1 expected (%s, STANDARD), got (%s, %s)", TaskExtractData, t1.Name, t1.Type)
	}
	if len(t1.DependsOn) != 0 {
		t.Errorf("task 1 expected 0 dependencies, got: %v", t1.DependsOn)
	}

	// Task 2: analyze-data (AGENT)
	t2 := req.Tasks[1]
	if t2.Name != TaskAnalyzeData || t2.Type != "AGENT" {
		t.Errorf("task 2 expected (%s, AGENT), got (%s, %s)", TaskAnalyzeData, t2.Name, t2.Type)
	}
	if len(t2.DependsOn) != 1 || t2.DependsOn[0] != TaskExtractData {
		t.Errorf("task 2 expected dependency on %s, got: %v", TaskExtractData, t2.DependsOn)
	}
	if t2.Payload["mock_responses"] == nil {
		t.Errorf("task 2 expected mock_responses payload for tool calls")
	}

	// Task 3: human-approval (APPROVAL)
	t3 := req.Tasks[2]
	if t3.Name != TaskHumanApproval || t3.Type != "APPROVAL" {
		t.Errorf("task 3 expected (%s, APPROVAL), got (%s, %s)", TaskHumanApproval, t3.Name, t3.Type)
	}
	if len(t3.DependsOn) != 1 || t3.DependsOn[0] != TaskAnalyzeData {
		t.Errorf("task 3 expected dependency on %s, got: %v", TaskAnalyzeData, t3.DependsOn)
	}

	// Task 4: publish-results (STANDARD)
	t4 := req.Tasks[3]
	if t4.Name != TaskPublishReport || t4.Type != "STANDARD" {
		t.Errorf("task 4 expected (%s, STANDARD), got (%s, %s)", TaskPublishReport, t4.Name, t4.Type)
	}
	if len(t4.DependsOn) != 1 || t4.DependsOn[0] != TaskHumanApproval {
		t.Errorf("task 4 expected dependency on %s, got: %v", TaskHumanApproval, t4.DependsOn)
	}
}

func TestExtractAgentAnalysisResult(t *testing.T) {
	res := map[string]any{
		"content": "Analysis Complete: Total sales is 950.",
	}
	content, err := ExtractAgentAnalysisResult(res)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if content != "Analysis Complete: Total sales is 950." {
		t.Errorf("unexpected content: %s", content)
	}

	// Missing content
	_, err = ExtractAgentAnalysisResult(map[string]any{"other": 123})
	if err == nil {
		t.Error("expected error on missing content")
	}
}
