# AEGIS REST API

Base URL: `http://localhost:8080/api/v1` · Content type: `application/json` · Field naming: **`snake_case`** (requests and responses).

Every response carries an `X-Request-ID` header, which is also attached to that request's server log lines. Request bodies over **1 MB** are rejected with `413`.

## Error envelope

All errors share one shape. These are real responses:

```json
// 400: cycle detected by DagValidator
{"code":"VALIDATION_ERROR","message":"Workflow contains circular dependencies",
 "details":["Circular dependency detected: a -> b -> a"]}

// 400: bean validation
{"code":"VALIDATION_ERROR","message":"Request validation failed",
 "details":["name: must not be blank","priority: must be less than or equal to 100","tasks: must not be empty"]}

// 404
{"code":"NOT_FOUND","message":"Task not found: 00000000-0000-0000-0000-000000000000","details":null}

// 409: fenced write from a worker that lost its lease
{"code":"LEASE_EXPIRED","message":"Task lease has expired or invalid lease ID: d647d645-…","details":null}
```

| Status | `code` | When |
| :-: | :-- | :-- |
| 400 | `VALIDATION_ERROR` | invalid body, invalid DAG |
| 404 | `NOT_FOUND` | unknown workflow / task / worker / DLQ entry / endpoint |
| 409 | `LEASE_EXPIRED` | stale or unknown `lease_id` on a worker write |
| 409 | `INVALID_STATE_TRANSITION` | transition not allowed by the state machine |
| 409 | `TASK_ALREADY_TERMINAL` etc. | domain conflicts (e.g. approving a finished task) |
| 413 | `PAYLOAD_TOO_LARGE` | body > 1 MB |

---

## Workflows

### `POST /workflows`: create

```json
{
  "name": "nightly-etl",              // required, ≤ 255
  "description": "optional",
  "priority": 50,                     // 0–100, higher runs first
  "metadata": {"team": "data"},
  "tasks": [
    {
      "name": "extract",              // required, unique within the workflow
      "type": "STANDARD",             // STANDARD | AGENT | APPROVAL
      "payload": {"sleep_ms": 400},
      "depends_on": [],               // names of tasks in this workflow
      "priority": 50,                 // 0–100 (defaults to workflow priority)
      "max_retries": 3,               // 0–100
      "timeout_seconds": 300,         // 1–86400
      "heartbeat_timeout_seconds": 30,// 5–3600 (lease length)
      "idempotency_key": "etl-2026-10-20",
      "rate_limit_key": "billing-api",
      "rate_limit_per_second": 10
    }
  ]
}
```

Returns `201` with `{workflow, tasks, task_status_counts}`. Tasks start as `PENDING` and the workflow as `CREATED`.

### `GET /workflows?status=RUNNING&limit=20&offset=0`: list
### `GET /workflows/{id}`: detail with tasks and status counts
### `POST /workflows/{id}/start`: enqueue root tasks, workflow → `RUNNING`
### `POST /workflows/{id}/cancel`: cancel the workflow and all non-terminal tasks

---

## Task protocol (used by workers)

| Method | Path | Body | Notes |
| :-- | :-- | :-- | :-- |
| `POST` | `/tasks/claim` | `{"worker_id", "task_types": ["STANDARD"]}` | Returns the task with `lease_id`, `lease_version`, `payload`, `timeout_seconds`; `204 No Content` when nothing is claimable |
| `POST` | `/tasks/{id}/start` | `{"lease_id"}` | `LEASED` → `RUNNING`, opens a `task_attempts` row |
| `POST` | `/tasks/{id}/heartbeat` | `{"lease_id"}` | Extends `lease_expires_at`; `409` if the lease was lost |
| `POST` | `/tasks/{id}/complete` | `{"lease_id", "result": {…}}` | → `SUCCEEDED`; fenced |
| `POST` | `/tasks/{id}/fail` | `{"lease_id", "error_message"}` | → retry with backoff or `DEAD_LETTERED`; fenced |

### Human approval gates

| Method | Path | Effect |
| :-- | :-- | :-- |
| `POST` | `/tasks/{id}/approve` | Approval task succeeds; downstream tasks unlock |
| `POST` | `/tasks/{id}/reject` | Approval task fails |

### Task reads

| Method | Path | Returns |
| :-- | :-- | :-- |
| `GET` | `/tasks/{id}` | Task state |
| `GET` | `/tasks/{id}/attempts` | Every execution attempt (worker, times, status, error) |
| `GET` | `/tasks/queue/metrics` | Depth by priority and type, age of the oldest queued task |

---

## Workers

| Method | Path | Body / notes |
| :-- | :-- | :-- |
| `POST` | `/workers/register` | `{"name", "capabilities": ["STANDARD","AGENT"], "max_concurrency": 5}` → `{id, …}` |
| `POST` | `/workers/{id}/heartbeat` | Liveness; workers silent for 60 s are marked `OFFLINE` |
| `GET` | `/workers` · `/workers/{id}` | Registry with `current_tasks`, `max_concurrency`, `last_heartbeat_at` |
| `DELETE` | `/workers/{id}` | Deregister (graceful shutdown) |

---

## Dead Letter Queue

Also mounted at `/dead-letter`.

| Method | Path | Notes |
| :-- | :-- | :-- |
| `GET` | `/dlq?workflowId=&limit=&offset=` | List |
| `GET` | `/dlq/{id}` | One entry |
| `POST` | `/dlq/{id}/retry` | Re-queue with `retry_count = 0`; a `FAILED` parent workflow returns to `RUNNING` |

A real entry:

```json
{
  "id": "7fc00c9b-d695-4ece-b0e1-31795a66e800",
  "task_id": "d2257e39-9a49-447d-9894-95b805004d04",
  "workflow_id": "2390a6e1-11df-4960-be1e-456741d83922",
  "task_name": "human-approval",
  "reason": "timeout exhaustion: 4/4",
  "last_error": "Task execution timed out after 300 seconds",
  "total_attempts": 4,
  "original_payload": {"description": "Executive review & sign-off …"},
  "dead_lettered_at": "2026-10-20T12:47:04.813407Z"
}
```

---

## Idempotency

| Method | Path | Notes |
| :-- | :-- | :-- |
| `GET` | `/idempotency/{key}` | Cached result for a key (if not expired) |
| `PUT` | `/idempotency/{key}` | Store a result (default TTL 24 h) |

A task submitted with an `idempotency_key` that already has a stored result returns the cached result instead of executing again.

---

## Dashboard and operations

| Path | Returns |
| :-- | :-- |
| `GET /dashboard/stats` | Workflow / task counts by status, queue depth, active workers, DLQ total |
| `GET /dashboard/workers` · `/dashboard/queue` · `/dashboard/timeline` | Data for the UI panels |
| `GET /health` · `/health/ready` | Service liveness / readiness (Postgres + Redis) |
| `GET /actuator/health` | Spring health (used by Docker health checks) |
| `GET /actuator/prometheus` | Prometheus scrape endpoint (`aegis_*` metrics) |

```json
// GET /dashboard/stats (real response)
{"workflows":{"FAILED":9,"COMPLETED":497,"CREATED":2},"total_workflows":508,
 "tasks":{"DEAD_LETTERED":9,"PENDING":6,"SUCCEEDED":2208},"total_tasks":2223,
 "queue_depth":0,"active_workers":3,"total_workers":25,"dead_letter_total":9,
 "oldest_queued_age_seconds":0.0}
```
