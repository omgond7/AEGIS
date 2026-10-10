package agent

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ToolFunc defines the function signature for tools invoked by the agent.
type ToolFunc func(ctx context.Context, args map[string]any) (map[string]any, error)

// ToolRegistry maintains a thread-safe mapping of tool implementations and their schemas.
type ToolRegistry struct {
	mu          sync.RWMutex
	tools       map[string]ToolFunc
	definitions map[string]ToolDef
}

// NewToolRegistry constructs an empty ToolRegistry.
func NewToolRegistry() *ToolRegistry {
	return &ToolRegistry{
		tools:       make(map[string]ToolFunc),
		definitions: make(map[string]ToolDef),
	}
}

// NewDefaultToolRegistry constructs a ToolRegistry pre-populated with built-in tools (echo, calculate, sleep).
func NewDefaultToolRegistry() *ToolRegistry {
	r := NewToolRegistry()
	r.RegisterWithDef(ToolDef{
		Name:        "echo",
		Description: "Returns the provided input message unchanged",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"message": map[string]any{"type": "string", "description": "Message to echo"},
			},
			"required": []string{"message"},
		},
	}, EchoTool)

	r.RegisterWithDef(ToolDef{
		Name:        "calculate",
		Description: "Evaluates mathematical expressions or arithmetic operations",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"expression": map[string]any{"type": "string", "description": "Arithmetic expression (e.g., '2 + 2', '10 * 5')"},
				"a":          map[string]any{"type": "number", "description": "First operand"},
				"b":          map[string]any{"type": "number", "description": "Second operand"},
				"op":         map[string]any{"type": "string", "description": "Operation (+, -, *, /, add, subtract, multiply, divide)"},
			},
		},
	}, CalculateTool)

	r.RegisterWithDef(ToolDef{
		Name:        "sleep",
		Description: "Pauses execution for a specified duration in milliseconds or seconds",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"duration_ms": map[string]any{"type": "integer", "description": "Duration in milliseconds"},
				"seconds":     map[string]any{"type": "number", "description": "Duration in seconds"},
			},
		},
	}, SleepTool)

	return r
}

// Register registers a tool function with a default definition.
func (r *ToolRegistry) Register(name string, fn ToolFunc) {
	r.RegisterWithDef(ToolDef{
		Name:        name,
		Description: fmt.Sprintf("Tool %s", name),
		Parameters: map[string]any{
			"type": "object",
		},
	}, fn)
}

// RegisterWithDef registers a tool function along with its explicit ToolDef schema.
func (r *ToolRegistry) RegisterWithDef(def ToolDef, fn ToolFunc) {
	if def.Name == "" || fn == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tools[def.Name] = fn
	r.definitions[def.Name] = def
}

// Get retrieves the tool function registered under the given name.
func (r *ToolRegistry) Get(name string) (ToolFunc, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	fn, ok := r.tools[name]
	return fn, ok
}

// ToolDefinitions returns a slice of all registered tool definitions, sorted by name for determinism.
func (r *ToolRegistry) ToolDefinitions() []ToolDef {
	r.mu.RLock()
	defer r.mu.RUnlock()

	defs := make([]ToolDef, 0, len(r.definitions))
	for _, def := range r.definitions {
		defs = append(defs, def)
	}

	sort.Slice(defs, func(i, j int) bool {
		return defs[i].Name < defs[j].Name
	})

	return defs
}

// --- Built-in Tool Implementations ---

// EchoTool returns the input provided in args.
func EchoTool(ctx context.Context, args map[string]any) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if args == nil {
		return map[string]any{"output": ""}, nil
	}
	if msg, ok := args["message"]; ok {
		return map[string]any{"output": msg}, nil
	}
	if text, ok := args["text"]; ok {
		return map[string]any{"output": text}, nil
	}
	if input, ok := args["input"]; ok {
		return map[string]any{"output": input}, nil
	}
	return map[string]any{"output": args}, nil
}

// CalculateTool evaluates arithmetic operations from "expression" or ("a", "b", "op").
func CalculateTool(ctx context.Context, args map[string]any) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if args == nil {
		return nil, errors.New("calculate: missing arguments")
	}

	// 1. Check if expression string is provided
	if expr, ok := args["expression"].(string); ok && strings.TrimSpace(expr) != "" {
		res, err := evalSimpleExpression(expr)
		if err != nil {
			return nil, err
		}
		return map[string]any{"result": res}, nil
	}

	// 2. Check if a, b, and op are provided
	var a, b float64
	var okA, okB bool
	a, okA = toFloat64(args["a"])
	if !okA {
		a, okA = toFloat64(args["x"])
	}
	b, okB = toFloat64(args["b"])
	if !okB {
		b, okB = toFloat64(args["y"])
	}

	opStr, _ := args["op"].(string)
	if opStr == "" {
		opStr, _ = args["operation"].(string)
	}

	if okA && okB && opStr != "" {
		res, err := applyOp(a, b, opStr)
		if err != nil {
			return nil, err
		}
		return map[string]any{"result": res}, nil
	}

	return nil, errors.New("calculate: requires either 'expression' or ('a', 'b', 'op') arguments")
}

// SleepTool pauses execution for a specified duration in milliseconds or seconds.
func SleepTool(ctx context.Context, args map[string]any) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var durationMs int64
	if args != nil {
		if ms, ok := toInt64(args["duration_ms"]); ok {
			durationMs = ms
		} else if ms, ok := toInt64(args["ms"]); ok {
			durationMs = ms
		} else if sec, ok := toFloat64(args["seconds"]); ok {
			durationMs = int64(sec * 1000)
		} else if sec, ok := toFloat64(args["duration_seconds"]); ok {
			durationMs = int64(sec * 1000)
		}
	}

	if durationMs < 0 {
		durationMs = 0
	}

	timer := time.NewTimer(time.Duration(durationMs) * time.Millisecond)
	defer timer.Stop()

	select {
	case <-timer.C:
		return map[string]any{
			"status":      "done",
			"duration_ms": durationMs,
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// --- Helper Functions for Expression Evaluation ---

func toFloat64(val any) (float64, bool) {
	if val == nil {
		return 0, false
	}
	switch v := val.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	case int32:
		return float64(v), true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func toInt64(val any) (int64, bool) {
	if val == nil {
		return 0, false
	}
	switch v := val.(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case float64:
		return int64(v), true
	case string:
		i, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		return i, err == nil
	default:
		return 0, false
	}
}

func applyOp(a, b float64, op string) (float64, error) {
	cleanOp := strings.ToLower(strings.TrimSpace(op))
	switch cleanOp {
	case "+", "add", "plus":
		return a + b, nil
	case "-", "sub", "subtract", "minus":
		return a - b, nil
	case "*", "x", "mul", "multiply", "times":
		return a * b, nil
	case "/", "div", "divide":
		if b == 0 {
			return 0, errors.New("calculate: division by zero")
		}
		return a / b, nil
	case "%", "mod", "modulo":
		if b == 0 {
			return 0, errors.New("calculate: modulo by zero")
		}
		return float64(int64(a) % int64(b)), nil
	default:
		return 0, fmt.Errorf("calculate: unsupported operation %q", op)
	}
}

func evalSimpleExpression(expr string) (float64, error) {
	cleaned := strings.TrimSpace(expr)

	// Look for operators: +, -, *, /, %
	operators := []string{"+", "-", "*", "/", "%"}
	for _, op := range operators {
		idx := strings.Index(cleaned, op)
		if idx > 0 { // operator not at beginning
			leftStr := strings.TrimSpace(cleaned[:idx])
			rightStr := strings.TrimSpace(cleaned[idx+1:])

			left, err1 := strconv.ParseFloat(leftStr, 64)
			right, err2 := strconv.ParseFloat(rightStr, 64)
			if err1 == nil && err2 == nil {
				return applyOp(left, right, op)
			}
		}
	}

	// Single number
	val, err := strconv.ParseFloat(cleaned, 64)
	if err == nil {
		return val, nil
	}

	return 0, fmt.Errorf("calculate: invalid expression %q", expr)
}
