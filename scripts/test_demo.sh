#!/usr/bin/env bash
# ==============================================================================
# AEGIS Test Suite for Demo Workflows (TASK-070 Verification)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_SCRIPT="${SCRIPT_DIR}/demo.sh"

echo "=== Running Demo Workflows Verification Tests ==="

# Test 1: Help option
echo "[Test 1] Testing help display..."
"${DEMO_SCRIPT}" --help >/dev/null

# Test 2: Dry-run execution
echo "[Test 2] Testing dry-run execution..."
"${DEMO_SCRIPT}" --dry-run >/dev/null

# Test 3: Demo 1 ETL Pipeline
echo "[Test 3] Testing Demo 1 (ETL Diamond DAG)..."
d1_out=$("${DEMO_SCRIPT}" --simulate --demo 1 --json)
echo "$d1_out" | jq -e '.status == "COMPLETED"' >/dev/null
echo "$d1_out" | jq -e '.demos[0].dag_type == "DIAMOND"' >/dev/null
echo "$d1_out" | jq -e '.demos[0].total_tasks == 4' >/dev/null

# Test 4: Demo 2 Resilient Retries
echo "[Test 4] Testing Demo 2 (Resilient Retries)..."
d2_out=$("${DEMO_SCRIPT}" --simulate --demo 2 --json)
echo "$d2_out" | jq -e '.status == "COMPLETED"' >/dev/null
echo "$d2_out" | jq -e '.demos[0].retries_observed == 2' >/dev/null
echo "$d2_out" | jq -e '.demos[0].final_status == "COMPLETED"' >/dev/null

# Test 5: Demo 3 Priority Scheduling
echo "[Test 5] Testing Demo 3 (Priority Scheduling)..."
d3_out=$("${DEMO_SCRIPT}" --simulate --demo 3 --json)
echo "$d3_out" | jq -e '.status == "COMPLETED"' >/dev/null
echo "$d3_out" | jq -e '.demos[0].priority_ordering_enforced == true' >/dev/null

# Test 6: Demo 4 AI Agent Workflow
echo "[Test 6] Testing Demo 4 (AI Agent Workflow)..."
d4_out=$("${DEMO_SCRIPT}" --simulate --demo 4 --json)
echo "$d4_out" | jq -e '.status == "COMPLETED"' >/dev/null
echo "$d4_out" | jq -e '.demos[0].human_approval_granted == true' >/dev/null

# Test 7: Full suite execution with all 4 demos
echo "[Test 7] Testing full demo suite (--all --json)..."
all_out=$("${DEMO_SCRIPT}" --simulate --all --json)
echo "$all_out" | jq -e '.status == "COMPLETED"' >/dev/null
echo "$all_out" | jq -e '.total_demos_executed == 4' >/dev/null
echo "$all_out" | jq -e '.demos | length == 4' >/dev/null

echo "=== All Demo Workflows Verification Tests PASSED ==="
