#!/bin/bash
# AEGIS — Zombie Worker Fencing Proof
#
# Reproduces the split-brain scenario against a live cluster using raw HTTP only:
#   1. worker-A claims a task (lease L1) and starts it
#   2. worker-A goes silent (no heartbeats) -> MonitorEngine reclaims the lease
#   3. worker-B claims the same task (lease L2, higher lease_version)
#   4. worker-A wakes up and tries to complete with stale L1 -> HTTP 409 LEASE_EXPIRED
#   5. worker-B completes with L2 -> HTTP 200, workflow COMPLETED
#
# The fleet workers are paused for the duration so the two simulated workers
# own the task deterministically; they are restarted on exit.
#
# Usage: make demo-fencing   (requires a running, idle cluster: make run)

set -euo pipefail

API="${AEGIS_SERVER_URL:-http://localhost:8080}/api/v1"
FLEET="worker-1 worker-2 worker-3"

j() { python3 -c "import json,sys;d=json.load(sys.stdin);print(d$1)"; }
post() { curl -sf -X POST "$API$1" -H 'Content-Type: application/json' -d "$2"; }

docker compose stop $FLEET >/dev/null 2>&1 || true
trap 'docker compose start '"$FLEET"' >/dev/null 2>&1 || true' EXIT

A=$(post /workers/register '{"name":"worker-A","capabilities":["STANDARD"],"max_concurrency":1}' | j "['id']")
B=$(post /workers/register '{"name":"worker-B","capabilities":["STANDARD"],"max_concurrency":1}' | j "['id']")
WF=$(post /workflows '{"name":"fencing-proof","priority":100,"tasks":[{"name":"charge-card","type":"STANDARD","priority":100,"heartbeat_timeout_seconds":5,"max_retries":3}]}' | j "['workflow']['id']")
post "/workflows/$WF/start" '{}' >/dev/null
sleep 1

C1=$(post /tasks/claim "{\"worker_id\":\"$A\",\"task_types\":[\"STANDARD\"]}")
T=$(echo "$C1" | j "['id']"); L1=$(echo "$C1" | j "['lease_id']"); V1=$(echo "$C1" | j "['lease_version']")
if [ "$(echo "$C1" | j "['workflow_id']")" != "$WF" ]; then
  echo "Claimed a task from another workflow — run this on an idle cluster." >&2; exit 1
fi
post "/tasks/$T/start" "{\"lease_id\":\"$L1\"}" >/dev/null
echo "\$ worker-A  POST /tasks/claim            -> lease ${L1:0:8}…  lease_version=$V1"
echo "\$ worker-A  POST /tasks/{id}/start       -> RUNNING"
echo "  ⚡ worker-A partitioned: heartbeats stop (heartbeat_timeout=5s)"

STATUS=""
for i in $(seq 1 40); do
  STATUS=$(curl -s "$API/tasks/$T" | j "['status']")
  [ "$STATUS" = QUEUED ] && break
  sleep 1
done
echo "  ⟳ MonitorEngine reclaimed expired lease after ${i}s -> status=$STATUS"

C2=$(post /tasks/claim "{\"worker_id\":\"$B\",\"task_types\":[\"STANDARD\"]}")
L2=$(echo "$C2" | j "['lease_id']"); V2=$(echo "$C2" | j "['lease_version']")
post "/tasks/$T/start" "{\"lease_id\":\"$L2\"}" >/dev/null
echo "\$ worker-B  POST /tasks/claim            -> lease ${L2:0:8}…  lease_version=$V2"

R=$(curl -s -w '\n%{http_code}' -X POST "$API/tasks/$T/complete" -H 'Content-Type: application/json' \
  -d "{\"lease_id\":\"$L1\",\"result\":{\"charged\":true,\"by\":\"zombie\"}}")
echo "\$ worker-A  POST /tasks/{id}/complete  (stale lease ${L1:0:8}…)"
echo "  ✗ HTTP $(echo "$R" | tail -1)  $(echo "$R" | head -1)"

R2=$(curl -s -w '\n%{http_code}' -X POST "$API/tasks/$T/complete" -H 'Content-Type: application/json' \
  -d "{\"lease_id\":\"$L2\",\"result\":{\"charged\":true,\"by\":\"worker-B\"}}")
echo "\$ worker-B  POST /tasks/{id}/complete  (live lease ${L2:0:8}…)"
echo "  ✓ HTTP $(echo "$R2" | tail -1)  status=$(echo "$R2" | head -1 | j "['status']")"

WS=""
for i in $(seq 1 20); do
  WS=$(curl -s "$API/workflows/$WF" | j "['workflow']['status']")
  [ "$WS" = COMPLETED ] && break
  sleep 1
done
echo "  workflow fencing-proof -> $WS  (exactly one completion accepted)"

[ "$(echo "$R" | tail -1)" = 409 ] && [ "$(echo "$R2" | tail -1)" = 200 ] && [ "$WS" = COMPLETED ]
