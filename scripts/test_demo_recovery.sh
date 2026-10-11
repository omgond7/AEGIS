#!/usr/bin/env bash
# ==============================================================================
# AEGIS Test Suite for Worker Kill & Recovery Demo (TASK-068 Verification)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_SCRIPT="${SCRIPT_DIR}/demo_recovery.sh"

echo "=== Running Worker Kill & Recovery Demo Verification Tests ==="

# Test 1: Help option
echo "[Test 1] Testing help display..."
"${DEMO_SCRIPT}" --help >/dev/null

# Test 2: Dry-run execution
echo "[Test 2] Testing dry-run execution..."
"${DEMO_SCRIPT}" --dry-run >/dev/null

# Test 3: Simulation mode with JSON validation
echo "[Test 3] Testing simulation mode with SLA validation..."
json_out=$("${DEMO_SCRIPT}" --simulate --json)

echo "$json_out" | jq -e '.status == "COMPLETED"' >/dev/null
echo "$json_out" | jq -e '.sla_status == "PASSED"' >/dev/null
echo "$json_out" | jq -e '.tasks_total == 20' >/dev/null
echo "$json_out" | jq -e '.target_worker == "worker-1"' >/dev/null
echo "$json_out" | jq -e '.measured_reclaim_delay_sec <= .max_sla_delay_sec' >/dev/null

# Test 4: Custom task count and worker target
echo "[Test 4] Testing custom parameters (--worker worker-2 --tasks 10)..."
custom_json=$("${DEMO_SCRIPT}" --worker worker-2 --tasks 10 --simulate --json)
echo "$custom_json" | jq -e '.target_worker == "worker-2"' >/dev/null
echo "$custom_json" | jq -e '.tasks_total == 10' >/dev/null
echo "$custom_json" | jq -e '.status == "COMPLETED"' >/dev/null

echo "=== All Worker Kill & Recovery Demo Verification Tests PASSED ==="
