#!/usr/bin/env bash
# ==============================================================================
# AEGIS Test Suite for End-to-End System Tests (TASK-073 Verification)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SYSTEM_SCRIPT="${SCRIPT_DIR}/system_test.sh"

echo "=== Running End-to-End System Tests Verification ==="

# Test 1: Help option
echo "[Test 1] Testing help display..."
"${SYSTEM_SCRIPT}" --help >/dev/null

# Test 2: Dry-run execution
echo "[Test 2] Testing dry-run execution..."
"${SYSTEM_SCRIPT}" --dry-run >/dev/null

# Test 3: Individual scenario execution (Scenario 1: Lifecycle)
echo "[Test 3] Testing individual scenario 1 (Full Lifecycle)..."
"${SYSTEM_SCRIPT}" --scenario 1 >/dev/null

# Test 4: Individual scenario execution (Scenario 5: Diamond DAG)
echo "[Test 4] Testing individual scenario 5 (Diamond DAG Execution)..."
"${SYSTEM_SCRIPT}" --scenario 5 >/dev/null

# Test 5: Full suite execution with JSON output
echo "[Test 5] Testing JSON report output formatting..."
json_out=$("${SYSTEM_SCRIPT}" --json)
echo "$json_out" | jq -e '.status == "PASSED"' >/dev/null
echo "$json_out" | jq -e '.zero_data_loss == true' >/dev/null
echo "$json_out" | jq -e '.total_scenarios == 7' >/dev/null
echo "$json_out" | jq -e '.scenarios | length == 7' >/dev/null
echo "$json_out" | jq -e '.scenarios[0].id == "PROC-1"' >/dev/null
echo "$json_out" | jq -e '.scenarios[2].id == "PROC-3"' >/dev/null
echo "$json_out" | jq -e '.scenarios[4].id == "PROC-5"' >/dev/null
echo "$json_out" | jq -e '.scenarios[6].id == "PROC-7"' >/dev/null

echo "=== All End-to-End System Tests Verification PASSED ==="
