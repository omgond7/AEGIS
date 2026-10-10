package agent

import (
	"context"
	"testing"
	"time"
)

func TestToolRegistry_RegisterAndGet(t *testing.T) {
	reg := NewToolRegistry()

	customFn := func(ctx context.Context, args map[string]any) (map[string]any, error) {
		return map[string]any{"custom": "ok"}, nil
	}

	reg.Register("custom_tool", customFn)

	fn, ok := reg.Get("custom_tool")
	if !ok || fn == nil {
		t.Fatal("expected custom_tool to be registered")
	}

	res, err := fn(context.Background(), nil)
	if err != nil || res["custom"] != "ok" {
		t.Fatalf("unexpected execution result: %v, err: %v", res, err)
	}

	// Non-existent tool
	_, ok = reg.Get("non_existent")
	if ok {
		t.Fatal("expected non_existent tool to return false")
	}
}

func TestToolRegistry_Definitions(t *testing.T) {
	reg := NewDefaultToolRegistry()
	defs := reg.ToolDefinitions()

	if len(defs) < 3 {
		t.Fatalf("expected at least 3 default tools, got %d", len(defs))
	}

	names := make([]string, len(defs))
	for i, d := range defs {
		names[i] = d.Name
	}

	// Check sorted order
	if names[0] != "calculate" || names[1] != "echo" || names[2] != "sleep" {
		t.Errorf("expected sorted definitions [calculate, echo, sleep], got %v", names)
	}
}

func TestEchoTool(t *testing.T) {
	ctx := context.Background()

	// 1. With message
	res, err := EchoTool(ctx, map[string]any{"message": "hello world"})
	if err != nil || res["output"] != "hello world" {
		t.Errorf("unexpected echo with message: %v, err: %v", res, err)
	}

	// 2. With text
	res, err = EchoTool(ctx, map[string]any{"text": "from text"})
	if err != nil || res["output"] != "from text" {
		t.Errorf("unexpected echo with text: %v, err: %v", res, err)
	}

	// 3. With input
	res, err = EchoTool(ctx, map[string]any{"input": "from input"})
	if err != nil || res["output"] != "from input" {
		t.Errorf("unexpected echo with input: %v, err: %v", res, err)
	}
}

func TestCalculateTool_Expression(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		expr     string
		expected float64
	}{
		{"2 + 2", 4},
		{"10 - 3", 7},
		{"4 * 5", 20},
		{"100 / 4", 25},
		{"14 % 3", 2},
		{"42", 42},
	}

	for _, tc := range cases {
		res, err := CalculateTool(ctx, map[string]any{"expression": tc.expr})
		if err != nil {
			t.Fatalf("calculation failed for %q: %v", tc.expr, err)
		}
		if res["result"] != tc.expected {
			t.Errorf("for %q expected %v, got %v", tc.expr, tc.expected, res["result"])
		}
	}
}

func TestCalculateTool_Operands(t *testing.T) {
	ctx := context.Background()

	res, err := CalculateTool(ctx, map[string]any{
		"a":  15,
		"b":  5,
		"op": "multiply",
	})
	if err != nil || res["result"] != float64(75) {
		t.Errorf("expected 75, got %v, err: %v", res, err)
	}
}

func TestCalculateTool_DivisionByZero(t *testing.T) {
	ctx := context.Background()

	_, err := CalculateTool(ctx, map[string]any{"expression": "10 / 0"})
	if err == nil {
		t.Fatal("expected error for division by zero")
	}

	_, err = CalculateTool(ctx, map[string]any{"a": 10, "b": 0, "op": "/"})
	if err == nil {
		t.Fatal("expected error for division by zero")
	}
}

func TestSleepTool_ExecutionAndCancellation(t *testing.T) {
	// 1. Success execution
	start := time.Now()
	res, err := SleepTool(context.Background(), map[string]any{"duration_ms": 10})
	if err != nil {
		t.Fatalf("unexpected sleep error: %v", err)
	}
	if time.Since(start) < 9*time.Millisecond {
		t.Errorf("slept less than requested")
	}
	if res["status"] != "done" {
		t.Errorf("unexpected status: %v", res)
	}

	// 2. Cancellation
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // pre-cancel
	_, err = SleepTool(ctx, map[string]any{"duration_ms": 1000})
	if err == nil {
		t.Fatal("expected error on canceled context")
	}
}
