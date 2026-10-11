#!/usr/bin/env bash
# ==============================================================================
# AEGIS Test Suite for Performance Benchmark Suite (TASK-071 Verification)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCHMARK_SCRIPT="${SCRIPT_DIR}/benchmark.sh"

echo "=== Running Performance Benchmark Suite Verification Tests ==="

# Test 1: Help option
echo "[Test 1] Testing help display..."
"${BENCHMARK_SCRIPT}" --help >/dev/null

# Test 2: Dry-run execution
echo "[Test 2] Testing dry-run execution..."
"${BENCHMARK_SCRIPT}" --dry-run >/dev/null

# Test 3: Simulation mode with JSON validation
echo "[Test 3] Testing simulation mode with full benchmark JSON validation..."
json_out=$("${BENCHMARK_SCRIPT}" --simulate --json)

echo "$json_out" | jq -e '.suite == "aegis_performance_benchmarks"' >/dev/null
echo "$json_out" | jq -e '.status == "COMPLETED"' >/dev/null
echo "$json_out" | jq -e '.throughput.workflows == 100' >/dev/null
echo "$json_out" | jq -e '.throughput.tasks == 500' >/dev/null
echo "$json_out" | jq -e '.throughput.tasks_per_sec > 0' >/dev/null
echo "$json_out" | jq -e '.claim_latency.p50_ms > 0' >/dev/null
echo "$json_out" | jq -e '.claim_latency.p95_ms >= .claim_latency.p50_ms' >/dev/null
echo "$json_out" | jq -e '.claim_latency.p99_ms >= .claim_latency.p95_ms' >/dev/null
echo "$json_out" | jq -e '.recovery_time.sla_passed == true' >/dev/null
echo "$json_out" | jq -e '.recovery_time.total_recovery_sec <= .recovery_time.max_sla_sec' >/dev/null

# Test 4: Custom parameters
echo "[Test 4] Testing custom parameters (--workflows 20 --tasks 4)..."
custom_out=$("${BENCHMARK_SCRIPT}" --workflows 20 --tasks 4 --simulate --json)
echo "$custom_out" | jq -e '.throughput.workflows == 20' >/dev/null
echo "$custom_out" | jq -e '.throughput.tasks == 80' >/dev/null
echo "$custom_out" | jq -e '.status == "COMPLETED"' >/dev/null

# Test 5: Go Benchmark micro-tests
echo "[Test 5] Testing Go micro-benchmarks in aegis-worker..."
cd "${SCRIPT_DIR}/../aegis-worker"
go test -bench=. -run=^$ ./test/benchmark >/dev/null

echo "=== All Performance Benchmark Suite Verification Tests PASSED ==="
