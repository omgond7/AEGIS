#!/usr/bin/env bash
# ==============================================================================
# AEGIS Test Suite for Chaos & Fault Injection Framework (TASK-067 Verification)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHAOS_SCRIPT="${SCRIPT_DIR}/chaos.sh"

echo "=== Running Chaos Framework Verification Tests ==="

# Test 1: Help flag
echo "[Test 1] Testing help display..."
"${CHAOS_SCRIPT}" --help >/dev/null

# Test 2: Dry run commands
echo "[Test 2] Testing dry-run execution for all subcommands..."
"${CHAOS_SCRIPT}" kill worker-1 --dry-run >/dev/null
"${CHAOS_SCRIPT}" start worker-1 --dry-run >/dev/null
"${CHAOS_SCRIPT}" restart worker-1 --dry-run >/dev/null
"${CHAOS_SCRIPT}" disconnect worker-1 --dry-run >/dev/null
"${CHAOS_SCRIPT}" connect worker-1 --dry-run >/dev/null

# Test 3: Test-kill in simulation mode
echo "[Test 3] Testing test-kill in simulation mode..."
res_kill=$("${CHAOS_SCRIPT}" test-kill worker-1 --simulate)
echo "$res_kill" | jq -e '.status == "COMPLETED"' >/dev/null
echo "$res_kill" | jq -e '.reclaim_time >= 0' >/dev/null
echo "$res_kill" | jq -e '.complete_time >= 0' >/dev/null

# Test 4: Test-partition in simulation mode
echo "[Test 4] Testing test-partition in simulation mode..."
res_part=$("${CHAOS_SCRIPT}" test-partition worker-1 --duration 2 --simulate)
echo "$res_part" | jq -e '.status == "COMPLETED"' >/dev/null
echo "$res_part" | jq -e '.reclaim_time >= 0' >/dev/null
echo "$res_part" | jq -e '.complete_time >= 0' >/dev/null

# Test 5: Full suite JSON output verification
echo "[Test 5] Testing suite JSON output formatting..."
json_out=$("${CHAOS_SCRIPT}" suite --simulate --json)
echo "$json_out" | jq -e '.suite_duration_sec > 0' >/dev/null
echo "$json_out" | jq -e '.scenarios | length == 2' >/dev/null
echo "$json_out" | jq -e '.scenarios[0].name == "worker_kill"' >/dev/null
echo "$json_out" | jq -e '.scenarios[1].name == "network_partition"' >/dev/null

echo "=== All Chaos Framework Verification Tests PASSED ==="
