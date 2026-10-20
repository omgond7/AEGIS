#!/usr/bin/env bash
# ==============================================================================
# AEGIS Test Suite for CLI Client (TASK-072 Verification)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CLI_BIN="${PROJECT_ROOT}/bin/aegis-cli"

echo "=== Running AEGIS CLI Client Verification Tests ==="

# Step 1: Ensure CLI binary is built
echo "[Step 1] Building aegis-cli binary..."
make -C "${PROJECT_ROOT}" build-cli
if [[ ! -x "${CLI_BIN}" ]]; then
  echo "Error: ${CLI_BIN} was not built or is not executable" >&2
  exit 1
fi

# Step 2: Test Go unit test suite
echo "[Step 2] Running Go unit tests in aegis-cli..."
(cd "${PROJECT_ROOT}/aegis-cli" && go test -v -count=1 ./...)

# Step 3: Test Help and CLI metadata
echo "[Step 3] Testing CLI --help output..."
help_out=$("${CLI_BIN}" --help)
echo "$help_out" | grep -q "AEGIS Workflow Orchestrator CLI"
echo "$help_out" | grep -q "workflow create"
echo "$help_out" | grep -q "workflow list"
echo "$help_out" | grep -q "task list"
echo "$help_out" | grep -q "worker list"
echo "$help_out" | grep -q "dlq list"

# Step 4: Launch Mock AEGIS HTTP Server for CLI integration tests
echo "[Step 4] Starting Mock AEGIS Server on ephemeral port..."
PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("", 0)); print(s.getsockname()[1]); s.close()')
MOCK_SERVER_PID=""

cleanup() {
  if [[ -n "${MOCK_SERVER_PID}" ]]; then
    kill "${MOCK_SERVER_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

python3 - <<EOF >/dev/null 2>&1 &
import http.server
import json
import re

PORT = ${PORT}

sample_wf = {
    "id": "11111111-1111-1111-1111-111111111111",
    "name": "ETL-Pipeline",
    "description": "Diamond DAG",
    "status": "RUNNING",
    "priority": 5,
    "total_tasks": 2,
    "created_at": "2026-10-11T10:00:00Z"
}

sample_tasks = [
    {
        "id": "22222222-2222-2222-2222-222222222222",
        "workflow_id": "11111111-1111-1111-1111-111111111111",
        "name": "extract-data",
        "type": "HTTP",
        "status": "COMPLETED",
        "priority": 5,
        "retry_count": 0,
        "max_retries": 3,
        "depends_on": []
    },
    {
        "id": "33333333-3333-3333-3333-333333333333",
        "workflow_id": "11111111-1111-1111-1111-111111111111",
        "name": "load-data",
        "type": "SHELL",
        "status": "RUNNING",
        "priority": 5,
        "retry_count": 1,
        "max_retries": 3,
        "depends_on": ["extract-data"]
    }
]

sample_workers = [
    {
        "id": "worker-1",
        "name": "worker-agent-alpha",
        "status": "ACTIVE",
        "capabilities": ["HTTP", "SHELL"],
        "max_concurrency": 10,
        "current_tasks": 2,
        "last_heartbeat_at": "2026-10-11T10:05:00Z"
    }
]

sample_dlq = [
    {
        "id": "dlq-entry-1",
        "task_id": "task-failed-99",
        "workflow_id": "11111111-1111-1111-1111-111111111111",
        "task_name": "corrupted-task",
        "reason": "MaxRetriesExceeded",
        "total_attempts": 4,
        "dead_lettered_at": "2026-10-11T10:02:00Z"
    }
]

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        
        path = self.path.split("?")[0]
        if path == "/api/v1/workflows":
            self.wfile.write(json.dumps([sample_wf]).encode("utf-8"))
        elif path.startswith("/api/v1/workflows/"):
            wf_detail = {
                "workflow": sample_wf,
                "tasks": sample_tasks,
                "task_status_counts": {"COMPLETED": 1, "RUNNING": 1}
            }
            self.wfile.write(json.dumps(wf_detail).encode("utf-8"))
        elif path == "/api/v1/workers":
            self.wfile.write(json.dumps(sample_workers).encode("utf-8"))
        elif path in ("/api/v1/dlq", "/api/v1/dead-letter"):
            self.wfile.write(json.dumps(sample_dlq).encode("utf-8"))
        else:
            self.wfile.write(b"[]")

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length) if length > 0 else b""
        
        self.send_response(200 if not self.path.endswith("/workflows") else 201)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        
        if self.path == "/api/v1/workflows":
            req_data = json.loads(body.decode("utf-8")) if body else {}
            created = dict(sample_wf)
            created["name"] = req_data.get("name", sample_wf["name"])
            resp = {
                "workflow": created,
                "tasks": sample_tasks,
                "task_status_counts": {"PENDING": 2}
            }
            self.wfile.write(json.dumps(resp).encode("utf-8"))
        elif "/start" in self.path:
            res = dict(sample_wf)
            res["status"] = "RUNNING"
            self.wfile.write(json.dumps(res).encode("utf-8"))
        elif "/cancel" in self.path:
            res = dict(sample_wf)
            res["status"] = "CANCELLED"
            self.wfile.write(json.dumps(res).encode("utf-8"))
        else:
            self.wfile.write(b"{}")

    def log_message(self, format, *args):
        pass

server = http.server.HTTPServer(("127.0.0.1", PORT), Handler)
server.serve_forever()
EOF
MOCK_SERVER_PID=$!

sleep 0.5
SERVER_URL="http://127.0.0.1:${PORT}"
export AEGIS_SERVER_URL="${SERVER_URL}"

# Test 5: workflow create
echo "[Test 5] Testing 'aegis-cli workflow create -f ...'..."
TMP_WF=$(mktemp)
cat <<JSON > "${TMP_WF}"
{
  "name": "My-Test-DAG",
  "description": "CLI Creation Test",
  "priority": 5,
  "tasks": [
    {"name": "t1", "type": "HTTP"}
  ]
}
JSON
create_out=$("${CLI_BIN}" workflow create -f "${TMP_WF}")
rm -f "${TMP_WF}"
echo "$create_out" | grep -q "Workflow created successfully"
echo "$create_out" | grep -q "My-Test-DAG"

# Test 6: workflow list (table & json)
echo "[Test 6] Testing 'aegis-cli workflow list' (table & json)..."
wf_list_tbl=$("${CLI_BIN}" workflow list)
echo "$wf_list_tbl" | grep -q "WORKFLOW ID"
echo "$wf_list_tbl" | grep -q "ETL-Pipeline"

wf_list_json=$("${CLI_BIN}" --format json workflow list)
echo "$wf_list_json" | jq -e '.[0].name == "ETL-Pipeline"' >/dev/null

# Test 7: workflow get <id>
echo "[Test 7] Testing 'aegis-cli workflow get <id>'..."
wf_get=$("${CLI_BIN}" workflow get "11111111-1111-1111-1111-111111111111")
echo "$wf_get" | grep -q "Workflow ID:"
echo "$wf_get" | grep -q "extract-data"
echo "$wf_get" | grep -q "load-data"

# Test 8: workflow start <id>
echo "[Test 8] Testing 'aegis-cli workflow start <id>'..."
start_out=$("${CLI_BIN}" workflow start "11111111-1111-1111-1111-111111111111")
echo "$start_out" | grep -q "Workflow started:"
echo "$start_out" | grep -q "RUNNING"

# Test 9: workflow cancel <id>
echo "[Test 9] Testing 'aegis-cli workflow cancel <id>'..."
cancel_out=$("${CLI_BIN}" workflow cancel "11111111-1111-1111-1111-111111111111")
echo "$cancel_out" | grep -q "Workflow cancelled:"
echo "$cancel_out" | grep -q "CANCELLED"

# Test 10: task list <workflow-id>
echo "[Test 10] Testing 'aegis-cli task list <workflow-id>'..."
task_tbl=$("${CLI_BIN}" task list "11111111-1111-1111-1111-111111111111")
echo "$task_tbl" | grep -q "TASK ID"
echo "$task_tbl" | grep -q "extract-data"
echo "$task_tbl" | grep -q "load-data"

# Test 11: worker list
echo "[Test 11] Testing 'aegis-cli worker list'..."
worker_tbl=$("${CLI_BIN}" worker list)
echo "$worker_tbl" | grep -q "WORKER ID"
echo "$worker_tbl" | grep -q "worker-agent-alpha"
echo "$worker_tbl" | grep -q "2/10"

# Test 12: dlq list
echo "[Test 12] Testing 'aegis-cli dlq list'..."
dlq_tbl=$("${CLI_BIN}" dlq list)
echo "$dlq_tbl" | grep -q "DLQ ID"
echo "$dlq_tbl" | grep -q "corrupted-task"
echo "$dlq_tbl" | grep -q "MaxRetriesExceeded"

echo "=== All AEGIS CLI Client Verification Tests PASSED ==="
