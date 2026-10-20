# AEGIS Architecture

> This document explains *how* AEGIS works and *why* it is shaped this way. For the overview, see the [README](../README.md). For individual decisions and the alternatives considered, see the [ADRs](adr/).

<p align="center"><img src="assets/architecture.svg" alt="AEGIS architecture" width="100%"></p>

## Contents

1. [Design goals](#1-design-goals)
2. [Components](#2-components)
3. [The worker protocol](#3-the-worker-protocol)
4. [Scheduling and dispatch](#4-scheduling-and-dispatch)
5. [Ownership, leases and fencing](#5-ownership-leases-and-fencing)
6. [Failure handling](#6-failure-handling)
7. [Workflow state aggregation](#7-workflow-state-aggregation)
8. [Agent and approval tasks](#8-agent-and-approval-tasks)
9. [Data model](#9-data-model)
10. [Configuration reference](#10-configuration-reference)
11. [Correctness invariants](#11-correctness-invariants)

---

## 1. Design goals

| Goal | Consequence in the design |
| :-- | :-- |
| **No lost work** | All state lives in Postgres; a task is only "done" when its result is committed by the control plane |
| **No double commits** | Fencing tokens (`lease_id` + `lease_version`) on every worker write |
| **Survive crashes anywhere** | Recovery is periodic, idempotent and expressed as single SQL statements |
| **Few moving parts** | No message broker. The queue is a table and backoff is a timestamp |
| **Scale workers independently** | Stateless Go workers that talk only HTTP; add containers to add capacity |
| **Operable** | Prometheus metrics, JSON logs with request IDs, health probes, live dashboard |

## 2. Components

### Control plane (`aegis-server`, Java 21 / Spring Boot 3)

The only component that writes state. Tomcat request handling runs on **virtual threads** (`spring.threads.virtual.enabled=true`), so blocking JDBC calls are cheap and the code stays plain imperative Java ([ADR-0004](adr/0004-virtual-threads-over-reactive.md)).

| Package | Responsibility |
| :-- | :-- |
| `controller` | REST endpoints, request validation, error mapping (`GlobalExceptionHandler`) |
| `engine/DagValidator` | Kahn's algorithm: cycle, self-dependency, unknown-dependency and duplicate-name detection |
| `engine/SchedulerEngine` | Every 5 s: promotes `PENDING` tasks whose dependencies all `SUCCEEDED` |
| `engine/DependencyResolver` | Computes readiness from `task_dependencies` |
| `engine/StateMachine` | Guarded transition table; illegal transitions → `409` |
| `engine/WorkflowStateAggregator` | Derives workflow status from task statuses |
| `engine/MonitorEngine` | Every 10 s: lease reclamation, timeouts, retries / DLQ, stale-worker detection, idempotency TTL |
| `engine/RetryPolicy` | `min(base·2ⁿ, 300 s) + jitter` |
| `queue/SkipLockedTaskQueue` | Atomic claim via `FOR UPDATE SKIP LOCKED` |
| `ratelimit` | Redis Lua limiter with a fail-open no-op fallback |
| `service` | Transactional orchestration of the above |
| `repository` | Spring Data JDBC + hand-written `JdbcTemplate` SQL for hot paths |
| `metrics` | Micrometer counters, timers and gauges |
| `config` | `RequestIdFilter` (MDC), `RequestSizeLimitFilter` (1 MB → `413`), properties |

### Workers (`aegis-worker`, Go)

Stateless executors. Each worker:

1. **Registers** (`POST /workers/register`) with its capabilities and `max_concurrency`.
2. Runs a **poll loop** gated by a semaphore of size `max_concurrency`. When the queue is empty it backs off exponentially from `AEGIS_WORKER_POLL_INTERVAL` (1 s) up to 10 s, and resets on a successful claim.
3. For each claimed task, starts a **heartbeat goroutine** that renews the lease every `AEGIS_WORKER_HEARTBEAT_INTERVAL` (10 s). If the server answers `409`, the lease is lost and the task's `context` is cancelled immediately, so a zombie stops working instead of finishing.
4. Dispatches to an **executor** by task type: `STANDARD`, `AGENT` or `APPROVAL`.
5. Reports `complete` or `fail` with its `lease_id`.
6. On `SIGTERM`/`SIGINT`, stops polling, drains in-flight tasks (up to `AEGIS_WORKER_SHUTDOWN_TIMEOUT`, 30 s) and deregisters.

### PostgreSQL 16

The source of truth *and* the queue ([ADR-0001](adr/0001-postgres-skip-locked-queue.md)). The schema is managed by Flyway (`V1__init_schema.sql`).

### Redis 7

Optional. It holds per-key rate-limit counters only, and nothing in Redis is needed for correctness.

### Clients

The static dashboard (`/dashboard`, polling `/api/v1/dashboard/*` every 5 s), `aegis-cli`, and any HTTP client.

## 3. The worker protocol

All calls are JSON (`snake_case`). The `lease_id` returned by `claim` must accompany every subsequent write for that task.

```mermaid
sequenceDiagram
    participant W as Worker
    participant S as Control plane
    W->>S: POST /workers/register {name, capabilities, max_concurrency}
    S-->>W: {id}
    loop
        W->>S: POST /tasks/claim {worker_id, task_types}
        alt queue empty
            S-->>W: no task → back off (≤10 s)
        else claimed
            S-->>W: task {id, type, payload, lease_id, lease_version, timeout_seconds}
            W->>S: POST /tasks/{id}/start {lease_id}
            loop every 10 s
                W->>S: POST /tasks/{id}/heartbeat {lease_id}
                S-->>W: 200 (lease extended) | 409 LEASE_EXPIRED → cancel ctx
            end
            W->>S: POST /tasks/{id}/complete {lease_id, result}
            Note right of S: or /fail {lease_id, error}
        end
    end
```

| Response | Meaning for the worker |
| :-- | :-- |
| `200` | Accepted |
| `409 LEASE_EXPIRED` | The worker no longer owns the task. Stop and drop the result |
| `409 INVALID_STATE_TRANSITION` | The task moved on (for example it was cancelled). Stop |
| `404` | The task no longer exists |

## 4. Scheduling and dispatch

### From submission to queue

1. `POST /workflows` validates the request (Bean Validation), then `DagValidator` runs Kahn's algorithm in O(V + E). Invalid graphs are rejected with a `400` that names the problem, e.g. `Circular dependency detected: a -> b -> a`.
2. Workflow, tasks and edges are inserted in **one transaction**.
3. `POST /workflows/{id}/start` moves root tasks (in-degree 0) to `QUEUED`.
4. `SchedulerEngine` (5 s) promotes `PENDING` → `QUEUED` once all of a task's parents are `SUCCEEDED`.

### Claiming

```sql
WITH claimable AS (
    SELECT id FROM tasks
    WHERE status = 'QUEUED'
      AND (queued_at IS NULL OR queued_at <= NOW())
      AND (CAST(? AS TEXT) IS NULL OR type = ANY(?::text[]))
    ORDER BY priority DESC, queued_at ASC, created_at ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE tasks
SET status = 'LEASED', worker_id = ?, lease_id = gen_random_uuid(),
    lease_expires_at = NOW() + (heartbeat_timeout_seconds || ' seconds')::INTERVAL,
    lease_version = lease_version + 1, updated_at = NOW()
FROM claimable WHERE tasks.id = claimable.id
RETURNING tasks.*;
```

Why each clause matters:

- **`FOR UPDATE SKIP LOCKED`**: concurrent claimers skip rows that another transaction has locked instead of blocking on them. N workers can claim N different tasks in parallel with no contention and no duplicates.
- **`queued_at <= NOW()`**: retry backoff is just a future `queued_at`, so the queue enforces the delay with no timer process.
- **`type = ANY(…)`**: capability routing; a worker only receives task types it can execute.
- **`ORDER BY priority DESC, queued_at ASC`**: strict priority, FIFO within a priority.
- **CTE + `UPDATE … RETURNING`**: the selection and the lease grant are one statement, so there is no window between choosing a task and owning it.
- **Partial index** `idx_tasks_queue … WHERE status = 'QUEUED'`: the planner walks only queued rows in claim order, however large the table's history grows.

### Rate limiting

A task may declare `rate_limit_key` and `rate_limit_per_second`. Before dispatch, `RedisTokenBucketLimiter` runs an atomic Lua script (`GET` → compare → `INCR` → `EXPIRE 1`) against `ratelimit:{key}`, which makes it a fleet-wide fixed one-second window. Any Redis failure is caught and delegated to `NoopRateLimiter`, so the system **fails open**.

## 5. Ownership, leases and fencing

A **lease** is the pair (`lease_id`, `lease_version`) plus `lease_expires_at`:

| Event | `lease_id` | `lease_version` | `lease_expires_at` |
| :-- | :-- | :-- | :-- |
| claim | new UUID | +1 | now + `heartbeat_timeout_seconds` |
| heartbeat (valid lease) | unchanged | unchanged | now + `heartbeat_timeout_seconds` |
| reclaim by MonitorEngine | `NULL` | +1 | `NULL` |
| next claim | new UUID | +1 | now + timeout |

Every worker write (`start`, `heartbeat`, `complete`, `fail`) is a conditional update keyed on the presented `lease_id`. If zero rows match, the server throws `LeaseExpiredException` → **`409 LEASE_EXPIRED`**. Because reclaim always rotates the ID, a worker that was partitioned can never write again, however late it wakes up. That is the classic fencing-token construction ([ADR-0003](adr/0003-lease-fencing-tokens.md)).

Reproduce it live with `make demo-fencing`:

<p align="center"><img src="assets/terminal-fencing.png" alt="fencing proof" width="100%"></p>

## 6. Failure handling

`MonitorEngine.tick()` runs every `aegis.monitor.interval` (10 s):

```java
reclaimExpiredLeases();       // LEASED/RUNNING with lease_expires_at < now → QUEUED (or DLQ)
timeoutRunningTasks();        // RUNNING longer than timeout_seconds → TIMED_OUT
processTimedOutTasks();       // TIMED_OUT → QUEUED with backoff, or DEAD_LETTERED
markStaleWorkersOffline();    // no heartbeat for worker-offline-threshold (60 s) → OFFLINE
cleanupExpiredIdempotencyKeys();
```

Each step is **idempotent** and **set-based**: one SQL statement handles every affected row. Lease reclamation, for example, updates the tasks *and* inserts DLQ rows for exhausted tasks inside a single CTE, so a control-plane crash mid-recovery can't leave a task half-moved. Each step catches and logs its own exceptions, so one failing step never blocks the others.

| Failure | Detection latency | Outcome |
| :-- | :-- | :-- |
| Worker crash | ≤ `heartbeat_timeout_seconds` + monitor interval | Task re-queued, `retry_count+1`, old lease fenced |
| Network partition | same | same; the zombie's later writes get `409` |
| Hung task | ≤ `timeout_seconds` + monitor interval | `TIMED_OUT` → retry with backoff |
| Explicit failure (`/fail`) | immediate | retry with backoff, or DLQ when exhausted |
| Retries exhausted | at the failing transition | `DEAD_LETTERED` + DLQ row (reason, last error, payload) |
| Worker silent | 60 s | marked `OFFLINE` (visible in the fleet view) |
| Control-plane restart | n/a | no in-memory state; ticks resume from the DB |
| Redis down | per request | rate limiting disabled (fail-open); health reports it |

**Backoff:** `delay = min(base · 2^attempt, 300 s) + U[0, 1) s`, with `base = retry_backoff_base_seconds` (default 2).

**DLQ replay:** `POST /dlq/{id}/retry` resets the task to `QUEUED` with `retry_count = 0`, deletes the DLQ entry and moves a `FAILED` parent workflow back to `RUNNING`.

## 7. Workflow state aggregation

| Workflow status | Condition |
| :-- | :-- |
| `CREATED` | submitted, not started |
| `RUNNING` | started; at least one task not terminal |
| `COMPLETED` | all tasks `SUCCEEDED` |
| `FAILED` | a task is `DEAD_LETTERED` (or failed terminally) |
| `CANCELLED` | `POST /workflows/{id}/cancel`; non-terminal tasks → `CANCELLED` |

Workflow status updates are compare-and-set (`UPDATE … WHERE status = :expected`), and rows carry a `version` column for optimistic locking.

## 8. Agent and approval tasks

### `AGENT`

`AgentRunner` drives a loop between an `LLMClient` (OpenAI-compatible HTTP client, or a scripted mock for tests and demos) and a `ToolRegistry` (`echo`, `calculate`, `sleep`, extensible):

1. Send the message history and tool definitions to the LLM.
2. If it returns tool calls, execute each one with a per-tool timeout (30 s), append the results, and repeat.
3. If it returns plain content, that is the final answer and the task completes.

Guardrails: `MaxIterations` (10), `MaxTokens` per call (2048), a cumulative `TokenBudget` (estimated at ~4 chars/token when the provider gives no usage data), and rejection of empty tool or LLM responses with corrective feedback to the model. A tripped guardrail fails the task, which then follows the normal retry → DLQ path.

### `APPROVAL`

The worker parks on the task and polls its status until a human calls `POST /tasks/{id}/approve` or `/reject`, or until the task's `timeout_seconds` elapses, after which it is treated like any other timeout (retry, then DLQ). The column default is 300 s, so give human gates an explicit, longer `timeout_seconds`. Heartbeats keep the lease alive while it waits, and downstream tasks stay `PENDING`.

## 9. Data model

| Table | Purpose | Notable constraints / indexes |
| :-- | :-- | :-- |
| `workflows` | DAG container | status `CHECK`; `version` |
| `tasks` | unit of work + queue row + lease | status/type `CHECK`; partial indexes on queue, lease expiry, worker, idempotency key |
| `task_dependencies` | DAG edges | composite PK; `CHECK (task_id != depends_on_task_id)` |
| `task_attempts` | audit trail per execution | `UNIQUE (task_id, attempt_number)` |
| `dead_letter_queue` | isolated poison tasks | keyset index `(dead_lettered_at DESC, id DESC)` |
| `workers` | registry + health | `CHECK (current_tasks >= 0)` |
| `idempotency_keys` | cached results for deduplication | `UNIQUE (idempotency_key)`; `expires_at` index |

## 10. Configuration reference

| Setting | Default | Effect |
| :-- | :-- | :-- |
| `aegis.scheduler.interval` | `5000` ms | dependent-promotion tick |
| `aegis.monitor.interval` | `10000` ms | recovery tick |
| `aegis.monitor.worker-offline-threshold` | `60000` ms | silence before `OFFLINE` |
| `spring.datasource.hikari.maximum-pool-size` | `25` | DB connections |
| `spring.threads.virtual.enabled` | `true` | Loom request handling |
| task `heartbeat_timeout_seconds` | `30` (5–3600) | lease length |
| task `timeout_seconds` | `300` (1–86400) | max execution time |
| task `max_retries` | `3` (0–100) | retry budget |
| task `retry_backoff_base_seconds` | `2` | backoff base |
| `AEGIS_WORKER_POLL_INTERVAL` | `1s` | initial poll interval |
| `AEGIS_WORKER_HEARTBEAT_INTERVAL` | `10s` | lease renewal cadence |
| `AEGIS_WORKER_SHUTDOWN_TIMEOUT` | `30s` | graceful drain budget |

> Keep `AEGIS_WORKER_HEARTBEAT_INTERVAL` comfortably below every task's `heartbeat_timeout_seconds`, or healthy workers will lose their leases.

## 11. Correctness invariants

1. **Single owner:** at most one live lease exists per task (the claim is an atomic row update).
2. **Fenced writes:** a result is committed only with the task's current `lease_id`.
3. **Monotonic versions:** `lease_version` never decreases. Every ownership change increments it.
4. **Topological order:** a task leaves `PENDING` only after all its parents are `SUCCEEDED`.
5. **Bounded retries:** `retry_count ≤ max_retries + 1`; past that, the task is in the DLQ.
6. **No silent loss:** every non-terminal task is either queued, leased with a future expiry, or will be reclaimed by the next monitor tick.
7. **At-least-once execution:** a task body may run more than once (crash after side effect, before commit). Use `idempotency_key` for non-idempotent side effects.
