package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	defaultServerURL = "http://localhost:8080"
	defaultFormat    = "table"
)

func getServerURL() string {
	if val := os.Getenv("AEGIS_SERVER_URL"); val != "" {
		return val
	}
	return defaultServerURL
}

func printUsage(out io.Writer) {
	fmt.Fprintln(out, `AEGIS Workflow Orchestrator CLI

Usage:
  aegis-cli [global flags] <command> <subcommand> [flags] [arguments]

Commands:
  workflow create -f <file.json>    Create a new workflow from a JSON file
  workflow list                     List workflows
  workflow get <workflow-id>        Get detailed information about a workflow
  workflow start <workflow-id>      Start execution of a workflow
  workflow cancel <workflow-id>     Cancel a running workflow
  task list <workflow-id>           List tasks belonging to a workflow
  worker list                       List registered workers
  dlq list                          List dead-lettered tasks

Global Flags:
  --server <url>     AEGIS server URL (default: http://localhost:8080 or $AEGIS_SERVER_URL)
  --format <format>  Output format: table or json (default: table)
  -h, --help         Show this help message`)
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	serverURL := getServerURL()
	format := defaultFormat

	// Extract global flags from anywhere in arguments or parse positional
	cleanArgs := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--server" || arg == "-server" {
			if i+1 < len(args) {
				serverURL = args[i+1]
				i++
				continue
			}
		} else if strings.HasPrefix(arg, "--server=") || strings.HasPrefix(arg, "-server=") {
			parts := strings.SplitN(arg, "=", 2)
			serverURL = parts[1]
			continue
		} else if arg == "--format" || arg == "-format" || arg == "-o" {
			if i+1 < len(args) {
				format = args[i+1]
				i++
				continue
			}
		} else if strings.HasPrefix(arg, "--format=") || strings.HasPrefix(arg, "-format=") {
			parts := strings.SplitN(arg, "=", 2)
			format = parts[1]
			continue
		} else if arg == "--help" || arg == "-h" || arg == "help" {
			printUsage(stdout)
			return nil
		} else {
			cleanArgs = append(cleanArgs, arg)
		}
	}

	if len(cleanArgs) == 0 {
		printUsage(stdout)
		return nil
	}

	client := NewHTTPClient(serverURL)
	ctx := context.Background()

	rootCmd := cleanArgs[0]
	subArgs := cleanArgs[1:]

	switch rootCmd {
	case "workflow":
		return handleWorkflowCommand(ctx, client, format, subArgs, stdout)
	case "task":
		return handleTaskCommand(ctx, client, format, subArgs, stdout)
	case "worker":
		return handleWorkerCommand(ctx, client, format, subArgs, stdout)
	case "dlq":
		return handleDLQCommand(ctx, client, format, subArgs, stdout)
	default:
		return fmt.Errorf("unknown command '%s'. Run 'aegis-cli --help' for usage", rootCmd)
	}
}

func handleWorkflowCommand(ctx context.Context, client *HTTPClient, format string, args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("missing workflow subcommand (create, list, get, start, cancel)")
	}

	subCmd := args[0]
	rest := args[1:]

	switch subCmd {
	case "create":
		fs := flag.NewFlagSet("workflow create", flag.ContinueOnError)
		var filePath string
		fs.StringVar(&filePath, "f", "", "Path to workflow JSON file")
		fs.StringVar(&filePath, "file", "", "Path to workflow JSON file")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if filePath == "" {
			return fmt.Errorf("workflow JSON file must be specified with -f or --file")
		}

		var data []byte
		var err error
		if filePath == "-" {
			data, err = io.ReadAll(os.Stdin)
		} else {
			data, err = os.ReadFile(filePath)
		}
		if err != nil {
			return fmt.Errorf("failed to read workflow file: %w", err)
		}

		var payload map[string]any
		if err := json.Unmarshal(data, &payload); err != nil {
			return fmt.Errorf("invalid workflow JSON: %w", err)
		}

		detail, err := client.CreateWorkflow(ctx, payload)
		if err != nil {
			return err
		}

		if format == "json" {
			return PrintWorkflowDetail(out, format, detail)
		}
		fmt.Fprintf(out, "Workflow created successfully: %s (%s)\n\n", detail.Workflow.Name, detail.Workflow.ID)
		return PrintWorkflowDetail(out, format, detail)

	case "list":
		fs := flag.NewFlagSet("workflow list", flag.ContinueOnError)
		var status string
		var limit, offset int
		fs.StringVar(&status, "status", "", "Filter by workflow status")
		fs.IntVar(&limit, "limit", 20, "Number of workflows to return")
		fs.IntVar(&offset, "offset", 0, "Offset for pagination")
		if err := fs.Parse(rest); err != nil {
			return err
		}

		workflows, err := client.ListWorkflows(ctx, status, limit, offset)
		if err != nil {
			return err
		}
		return PrintWorkflowList(out, format, workflows)

	case "get":
		if len(rest) == 0 {
			return fmt.Errorf("workflow ID is required: aegis-cli workflow get <id>")
		}
		id := rest[0]
		detail, err := client.GetWorkflow(ctx, id)
		if err != nil {
			return err
		}
		return PrintWorkflowDetail(out, format, detail)

	case "start":
		if len(rest) == 0 {
			return fmt.Errorf("workflow ID is required: aegis-cli workflow start <id>")
		}
		id := rest[0]
		wf, err := client.StartWorkflow(ctx, id)
		if err != nil {
			return err
		}
		if format == "json" {
			return PrintSingleWorkflow(out, format, wf)
		}
		fmt.Fprintf(out, "Workflow started: %s (%s) [status: %s]\n", wf.Name, wf.ID, wf.Status)
		return nil

	case "cancel":
		if len(rest) == 0 {
			return fmt.Errorf("workflow ID is required: aegis-cli workflow cancel <id>")
		}
		id := rest[0]
		wf, err := client.CancelWorkflow(ctx, id)
		if err != nil {
			return err
		}
		if format == "json" {
			return PrintSingleWorkflow(out, format, wf)
		}
		fmt.Fprintf(out, "Workflow cancelled: %s (%s) [status: %s]\n", wf.Name, wf.ID, wf.Status)
		return nil

	default:
		return fmt.Errorf("unknown workflow subcommand '%s'", subCmd)
	}
}

func handleTaskCommand(ctx context.Context, client *HTTPClient, format string, args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("missing task subcommand (list)")
	}

	subCmd := args[0]
	rest := args[1:]

	switch subCmd {
	case "list":
		if len(rest) == 0 {
			return fmt.Errorf("workflow ID is required: aegis-cli task list <workflow-id>")
		}
		workflowID := rest[0]
		detail, err := client.GetWorkflow(ctx, workflowID)
		if err != nil {
			return err
		}
		return PrintTaskList(out, format, detail.Tasks)

	default:
		return fmt.Errorf("unknown task subcommand '%s'", subCmd)
	}
}

func handleWorkerCommand(ctx context.Context, client *HTTPClient, format string, args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("missing worker subcommand (list)")
	}

	subCmd := args[0]
	rest := args[1:]

	switch subCmd {
	case "list":
		fs := flag.NewFlagSet("worker list", flag.ContinueOnError)
		var status string
		fs.StringVar(&status, "status", "", "Filter by worker status (ACTIVE, DEAD, etc.)")
		if err := fs.Parse(rest); err != nil {
			return err
		}

		workers, err := client.ListWorkers(ctx, status)
		if err != nil {
			return err
		}
		return PrintWorkerList(out, format, workers)

	default:
		return fmt.Errorf("unknown worker subcommand '%s'", subCmd)
	}
}

func handleDLQCommand(ctx context.Context, client *HTTPClient, format string, args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("missing dlq subcommand (list)")
	}

	subCmd := args[0]
	rest := args[1:]

	switch subCmd {
	case "list":
		fs := flag.NewFlagSet("dlq list", flag.ContinueOnError)
		var workflowID string
		var limit, offset int
		fs.StringVar(&workflowID, "workflow-id", "", "Filter by workflow ID")
		fs.IntVar(&limit, "limit", 20, "Number of dead-lettered tasks to return")
		fs.IntVar(&offset, "offset", 0, "Offset for pagination")
		if err := fs.Parse(rest); err != nil {
			return err
		}

		dlqs, err := client.ListDLQ(ctx, workflowID, limit, offset)
		if err != nil {
			return err
		}
		return PrintDLQList(out, format, dlqs)

	default:
		return fmt.Errorf("unknown dlq subcommand '%s'", subCmd)
	}
}
