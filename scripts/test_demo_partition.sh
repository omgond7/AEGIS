#!/usr/bin/env bash
# ==============================================================================
# AEGIS Test Suite for Network Partition Simulation Demo (TASK-069 Verification)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_SCRIPT="${SCRIPT_DIR}/demo_partition.sh"

echo "=== Running Network Partition Simulation Verification Tests ==="

# Test 1: Help option
echo "[Test 1] Testing help display..."
"${DEMO_SCRIPT}" --help >/dev/null

# Test 2: Dry-run execution
echo "[Test 2] Testing dry-run execution..."
"${DEMO_SCRIPT}" --dry-run >/dev/null

# Test 3: Simulation mode with JSON validation & stale rejection check
echo "[Test 3] Testing simulation mode with stale completion rejection validation..."
json_out=$("${DEMO_SCRIPT}" --simulate --json)

echo "$json_out" | jq -e '.scenario == "network_partition"' >/dev/null
echo "$json_out" | jq -e '.status == "COMPLETED"' >/dev/null
echo "$json_out" | jq -e '.stale_completion_http_status == 409' >/dev/null
echo "$json_out" | jq -e '.stale_rejection_code == "LEASE_EXPIRED"' >/dev/null
echo "$json_out" | jq -e '.stale_completion_rejected == true' >/dev/null
echo "$json_out" | jq -e '.recovery_succeeded == true' >/dev/null
echo "$json_out" | jq -e '.sla_passed == true' >/dev/null
echo "$json_out" | jq -e '.sla_status == "PASSED"' >/dev/null
echo "$json_out" | jq -e '.target_worker == "worker-1"' >/dev/null
echo "$json_out" | jq -e '.surviving_worker == "worker-2"' >/dev/null
echo "$json_out" | jq -e '.measured_reclaim_delay_sec <= .max_sla_delay_sec' >/dev/null

# Test 4: Custom parameters
echo "[Test 4] Testing custom parameters (--worker worker-3 --survivor worker-1 --tasks 8)..."
custom_json=$("${DEMO_SCRIPT}" --worker worker-3 --survivor worker-1 --tasks 8 --simulate --json)
echo "$custom_json" | jq -e '.target_worker == "worker-3"' >/dev/null
echo "$custom_json" | jq -e '.surviving_worker == "worker-1"' >/dev/null
echo "$custom_json" | jq -e '.stale_completion_rejected == true' >/dev/null
echo "$custom_json" | jq -e '.status == "COMPLETED"' >/dev/null

echo "=== All Network Partition Simulation Verification Tests PASSED ==="
