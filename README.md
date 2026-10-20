<p align="center">
  <img src="docs/assets/hero.svg" alt="AEGIS — distributed, fault-tolerant workflow and AI-agent orchestration engine" width="100%">
</p>

<p align="center">
  <a href="https://openjdk.org/projects/loom/"><img src="https://img.shields.io/badge/Java-21%20·%20Virtual%20Threads-ED8B00?style=for-the-badge&logo=openjdk&logoColor=white" alt="Java 21"></a>
  <a href="https://spring.io/projects/spring-boot"><img src="https://img.shields.io/badge/Spring%20Boot-3-6DB33F?style=for-the-badge&logo=springboot&logoColor=white" alt="Spring Boot 3"></a>
  <a href="https://go.dev/"><img src="https://img.shields.io/badge/Go-1.22+-00ADD8?style=for-the-badge&logo=go&logoColor=white" alt="Go"></a>
  <a href="https://www.postgresql.org/"><img src="https://img.shields.io/badge/PostgreSQL-16-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL 16"></a>
  <a href="https://redis.io/"><img src="https://img.shields.io/badge/Redis-7-DC382D?style=for-the-badge&logo=redis&logoColor=white" alt="Redis 7"></a>
  <a href="https://www.docker.com/"><img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker Compose"></a>
</p>
<p align="center">
  <img src="https://img.shields.io/badge/tests-527%20automated-34d399?style=flat-square" alt="527 tests">
  <img src="https://img.shields.io/badge/test%20%3A%20code-2.4%20%3A%201-34d399?style=flat-square" alt="test to code ratio">
  <img src="https://img.shields.io/badge/integration-Testcontainers-60a5fa?style=flat-square" alt="Testcontainers">
  <img src="https://img.shields.io/badge/chaos-kill%20·%20partition%20·%20fence-f87171?style=flat-square" alt="chaos tested">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue?style=flat-square" alt="Apache 2.0"></a>
</p>

<p align="center">
  <a href="#-quick-start"><b>Quick start</b></a> ·
  <a href="#-architecture"><b>Architecture</b></a> ·
  <a href="#-the-hard-problems-and-how-aegis-solves-them"><b>Hard problems</b></a> ·
  <a href="#-proof-not-promises"><b>Proof</b></a> ·
  <a href="#-benchmarks"><b>Benchmarks</b></a> ·
  <a href="docs/ARCHITECTURE.md"><b>Deep dive</b></a> ·
  <a href="docs/adr/"><b>ADRs</b></a>
</p>

---

**AEGIS** runs multi-step workflows (ETL pipelines, payment flows, LLM agents with tool use, human approval gates) as **DAGs across a fleet of workers that are expected to crash**. Workers die, networks partition and processes come back from the dead holding stale state. AEGIS is built so that none of that loses work or commits it twice.

It is a **polyglot system**: a **Java 21 control plane** that owns all state and correctness, a **fleet of Go workers** that own execution, and **PostgreSQL** acting as both the source of truth *and* the task queue, so dispatch and state changes commit in the **same ACID transaction**.

```text
 You submit a DAG ─► validated (Kahn) ─► roots queued ─► workers claim via SKIP LOCKED ─► leases + heartbeats
        ▲                                                                                        │
        └─── workflow COMPLETED ◄── dependents unlocked ◄── result committed (fenced) ◄──────────┘
                                      crash? ─► lease expires ─► reclaimed ─► retried w/ backoff ─► DLQ
```

## ✨ At a glance

<table>
<tr>
<td width="50%" valign="top">

### What it does
- **DAG workflows**: dependency graphs validated with Kahn's algorithm; cycles rejected with `400`
- **Distributed queue on Postgres**: `FOR UPDATE SKIP LOCKED`, priority-ordered, no broker
- **Lease-based ownership**: heartbeats, expiry and reclamation of orphaned work
- **Fencing tokens**: stale "zombie" writes rejected with `409 LEASE_EXPIRED`
- **Retries**: exponential backoff with jitter, capped at 300 s
- **Dead Letter Queue**: poison tasks isolated with payload + error; one-call replay
- **AI agent tasks**: LLM ⇄ tool loop with iteration, token and timeout guardrails
- **Human-in-the-loop**: approval gates that park a workflow until a person decides
- **Rate limiting**: per-key dispatch limits via atomic Redis Lua; fails open
- **Observability**: Prometheus metrics, structured JSON logs, request IDs, live dashboard

</td>
<td width="50%" valign="top">

### Measured on a live cluster
| Metric | Result |
| :-- | --: |
| Task throughput, end-to-end (median of 4 runs) | **≈ 65 tasks/s** |
| Claim latency: mean (3,006 claims) / p99 | **0.61 ms / ≤ 3 ms** |
| Worker killed → task re-queued | **6–15.4 s** ¹ |
| Re-queued → claimed by a warm survivor | **≈ 64 ms** |
| Stale (zombie) completions accepted | **0** |

<sub>¹ Bounded by design: task heartbeat timeout (5 s here) + one MonitorEngine tick (10 s).</sub>

### Engineering scale
| | |
| :-- | --: |
| Production code (Java + Go) | ~9.4k LOC |
| Test code | ~22.9k LOC |
| JUnit tests (incl. Testcontainers) | **394** |
| Go test functions (unit + e2e) | **133** |
| Chaos / demo / benchmark scripts | 14 |

</td>
</tr>
</table>

<p align="center">
  <img src="docs/assets/dashboard-overview.png" alt="AEGIS live control-plane dashboard" width="100%">
  <br><sub><b>Live dashboard</b> (real capture under load): 507 workflows, 119 tasks queued across five priority levels, 3 active workers, 4 poison tasks isolated in the DLQ.</sub>
</p>

---

## 🏛 Architecture

<p align="center">
  <img src="docs/assets/architecture.svg" alt="AEGIS system architecture" width="100%">
</p>

The single most important rule in the design: **workers never touch the database.** Every interaction is an idempotent HTTP call to the control plane, which is the only component allowed to change state. That one boundary is what makes the correctness story tractable:

| Concern | Owned by | Why there |
| :-- | :-- | :-- |
| State, transitions, invariants | **Java control plane** | One writer means invariants are enforced in one place, inside transactions |
| Execution, LLM calls, side effects | **Go workers** | Tiny static binaries, millisecond start, a goroutine per task, cheap to scale out |
| Queue + durable state | **PostgreSQL** | Dispatch and state change in one ACID commit, so there is no dual-write problem |
| Rate limits | **Redis** | Sub-millisecond atomic counters; optional, since the system fails open without it |

> 📐 Full component walk-through, data flow and schema: **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)**

### Life of a task

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant API as Control Plane (Java)
    participant DB as PostgreSQL
    participant W as Go Worker
    participant M as MonitorEngine

    C->>API: POST /workflows (DAG)
    API->>API: DagValidator: Kahn's sort, reject cycles
    API->>DB: INSERT workflow + tasks + edges (1 txn)
    C->>API: POST /workflows/{id}/start
    API->>DB: roots → QUEUED
    loop poll (1s → 10s backoff when idle)
        W->>API: POST /tasks/claim
        API->>DB: CTE … FOR UPDATE SKIP LOCKED → LEASED, lease_version+1
        API-->>W: task + lease_id
    end
    W->>API: POST /tasks/{id}/start (lease_id)
    par every 10s
        W->>API: POST /tasks/{id}/heartbeat → extend lease
    and execute
        W->>W: STANDARD | AGENT (LLM ⇄ tools) | APPROVAL
    end
    W->>API: POST /tasks/{id}/complete (lease_id, result)
    API->>DB: verify lease → SUCCEEDED, unlock dependents
    Note over M,DB: every 10s: reclaim expired leases,<br/>enforce timeouts, retry or dead-letter
```

### Task state machine

Transitions are enforced by a guarded table in [`StateMachine.java`](aegis-server/src/main/java/com/aegis/engine/StateMachine.java). Anything not listed is rejected with `409 INVALID_STATE_TRANSITION`.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> PENDING
    PENDING --> QUEUED: all deps SUCCEEDED
    QUEUED --> LEASED: claim (SKIP LOCKED)
    LEASED --> RUNNING: start
    LEASED --> QUEUED: lease expired
    RUNNING --> SUCCEEDED: complete (valid lease)
    RUNNING --> FAILED: fail
    RUNNING --> TIMED_OUT: timeout_seconds
    RUNNING --> QUEUED: lease expired (crash / partition)
    FAILED --> QUEUED: retry + backoff
    TIMED_OUT --> QUEUED: retry + backoff
    FAILED --> DEAD_LETTERED: retries exhausted
    TIMED_OUT --> DEAD_LETTERED: retries exhausted
    DEAD_LETTERED --> QUEUED: POST /dlq/{id}/retry
    PENDING --> CANCELLED
    QUEUED --> CANCELLED
    LEASED --> CANCELLED
    RUNNING --> CANCELLED
    SUCCEEDED --> [*]
    CANCELLED --> [*]
```

---

## 🧠 The hard problems (and how AEGIS solves them)

<details open>
<summary><b>1 · Many workers, one queue, no double-claims and no lock contention</b></summary>
<br>

A naive `SELECT … FOR UPDATE` makes every worker queue up behind the same row lock. AEGIS claims with **one statement**: a CTE that skips rows other transactions hold, then leases the winner atomically ([`TaskRepositoryCustomImpl.java`](aegis-server/src/main/java/com/aegis/repository/TaskRepositoryCustomImpl.java)):

```sql
WITH claimable AS (
    SELECT id FROM tasks
    WHERE status = 'QUEUED'
      AND (queued_at IS NULL OR queued_at <= NOW())          -- respects retry backoff
      AND (CAST(? AS TEXT) IS NULL OR type = ANY(?::text[]))  -- capability routing
    ORDER BY priority DESC, queued_at ASC, created_at ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE tasks
SET status = 'LEASED', worker_id = ?, lease_id = gen_random_uuid(),
    lease_expires_at = NOW() + (heartbeat_timeout_seconds || ' seconds')::INTERVAL,
    lease_version = lease_version + 1
FROM claimable WHERE tasks.id = claimable.id
RETURNING tasks.*;
```

A **partial index** `idx_tasks_queue (priority DESC, queued_at) WHERE status = 'QUEUED'` keeps the scan proportional to the *queue*, not the table's history. The result is **0.98 ms median claim latency** with 15 concurrent worker slots competing.

</details>

<details open>
<summary><b>2 · The zombie worker: a "dead" process wakes up and tries to commit</b></summary>
<br>

A worker partitioned from the network can't tell that it has been declared dead. Without a guard it will happily finish and write its result *after* another worker has re-run the task. AEGIS uses **fencing tokens**: each claim *and* each reclaim rotates `lease_id` and bumps `lease_version`, and every `start`, `heartbeat` and `complete` must present the current lease.

<p align="center"><img src="docs/assets/lease-fencing.svg" alt="Lease fencing timeline" width="100%"></p>

The same scenario run against the live cluster ([`scripts/demo_fencing.sh`](scripts/demo_fencing.sh)):

<p align="center"><img src="docs/assets/terminal-fencing.png" alt="Live fencing proof: stale lease rejected with HTTP 409" width="100%"></p>

</details>

<details>
<summary><b>3 · Crash recovery without losing or duplicating work</b></summary>
<br>

`MonitorEngine` ticks every 10 s and recovers orphans in **one statement**. The reclaim, the retry-budget check and the DLQ insert happen together, so a crash *of the control plane itself* mid-recovery can't leave a task half-moved:

```sql
WITH updated AS (
  UPDATE tasks SET
    status        = CASE WHEN retry_count >= max_retries THEN 'DEAD_LETTERED' ELSE 'QUEUED' END,
    lease_version = lease_version + 1,           -- fences the old owner
    retry_count   = retry_count + 1, worker_id = NULL, lease_id = NULL
  WHERE status IN ('LEASED','RUNNING') AND lease_expires_at < NOW()
  RETURNING *
), inserted_dlq AS (
  INSERT INTO dead_letter_queue (…) SELECT … FROM updated WHERE status = 'DEAD_LETTERED'
) …
```

It also enforces per-task `timeout_seconds`, marks workers silent for over 60 s `OFFLINE`, and expires idempotency keys (24 h TTL).

</details>

<details>
<summary><b>4 · Retries that don't stampede a struggling dependency</b></summary>
<br>

[`RetryPolicy`](aegis-server/src/main/java/com/aegis/engine/RetryPolicy.java) uses exponential backoff with jitter and a hard cap:

```
delay = min(base · 2^attempt, 300 s) + jitter,  jitter ∈ [0, 1) s
```

Backoff is implemented by setting `queued_at` in the future, and the claim query simply ignores rows that aren't due yet. There is no timer wheel and no extra process: **the database is the scheduler**.

</details>

<details>
<summary><b>5 · Rejecting impossible workflows before they run</b></summary>
<br>

[`DagValidator`](aegis-server/src/main/java/com/aegis/engine/DagValidator.java) runs Kahn's algorithm (O(V + E)) on submission and rejects cycles, self-dependencies, unknown dependencies and duplicate task names with a `400` that explains why. Dependents stay `PENDING` until **every** parent is `SUCCEEDED`; `SchedulerEngine` promotes them on a 5 s tick.

</details>

<details>
<summary><b>6 · Running LLM agents as first-class, bounded tasks</b></summary>
<br>

LLM agents are non-deterministic and can loop forever or burn budget. AEGIS treats them as ordinary leased tasks, so they get heartbeats, retries and fencing for free, and adds agent-specific guardrails ([`agent.go`](aegis-worker/internal/agent/agent.go), [`guardrails.go`](aegis-worker/internal/agent/guardrails.go)):

```mermaid
flowchart LR
    P([prompt]) --> L{LLM<br/>completion}
    L -- tool_calls --> T[Tool registry<br/>calculate · echo · …]
    T -- result --> G{Guardrails}
    G -- ok --> L
    G -- empty result --> L
    L -- final answer --> R([result → complete])
    G -- "> 10 iterations" --> X([fail → retry / DLQ])
    G -- token budget exceeded --> X
    T -- "> 30 s tool timeout" --> X
    style X fill:#3b0d0d,stroke:#f87171,color:#fecaca
    style R fill:#052e1f,stroke:#34d399,color:#d1fae5
```

`APPROVAL` tasks park the workflow until a human calls `POST /tasks/{id}/approve` or `/reject`, which is how agents get a person in the loop before a risky action.

</details>

<details>
<summary><b>7 · Rate-limiting third-party calls across the whole fleet</b></summary>
<br>

Tasks can carry a `rate_limit_key` and `rate_limit_per_second`. The dispatcher checks a fleet-wide counter in Redis with an atomic Lua script (a fixed one-second window):

```lua
local current = redis.call('GET', KEYS[1])
if current and tonumber(current) >= tonumber(ARGV[1]) then return 0 end
current = redis.call('INCR', KEYS[1])
if tonumber(current) == 1 then redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2])) end
return 1
```

If Redis is unreachable, the limiter **fails open** to a no-op and logs a warning. Rate limiting is a protection, not a dependency that can halt the engine.

</details>

---

## 🔬 Proof, not promises

Every guarantee above is backed by an automated test or a script you can run.

| Failure mode | Detected by | Recovery | Proven by |
| :-- | :-- | :-- | :-- |
| Worker process killed mid-task | missed heartbeats → lease expiry | `MonitorEngine` re-queues; a warm survivor claims in ~64 ms | `make demo-recovery`, `LeaseRecoveryIntegrationTest` |
| Network partition / zombie write | stale `lease_id` on `complete` | `409 LEASE_EXPIRED`; only the current lease commits | `make demo-fencing`, `StaleCompletionIntegrationTest` |
| Two workers race for one task | row lock skipped by `SKIP LOCKED` | exactly one claim wins | `DuplicateExecutionPreventionIntegrationTest`, `SkipLockedTaskQueueTest` |
| Task hangs forever | `timeout_seconds` exceeded | `TIMED_OUT` → retry with backoff | `TaskTimeoutIntegrationTest` |
| Poison task fails every time | `retry_count ≥ max_retries` | `DEAD_LETTERED` with payload + error; replayable | `DeadLetterQueueIntegrationTest` |
| Cyclic / invalid workflow | Kahn's algorithm | rejected at submit with `400` | `DagValidatorTest` |
| Duplicate side effect on retry | idempotency key | cached result returned (24 h TTL) | `IdempotencyIntegrationTest` |
| Redis outage | Redis client exception | rate limiter fails open; health reports `503` | `RateLimiterTest`, `UnreachableRedisHealthIntegrationTest` |
| Worker shutdown (deploy) | `SIGTERM` | drain in-flight, deregister | `shutdown_test.go` |

<p align="center">
  <img src="docs/assets/terminal-dag.png" alt="Diamond DAG verified end to end with aegis-cli" width="84%">
  <br><sub>A diamond DAG submitted with <code>aegis-cli</code>. The per-task execution windows read back from the API show both branches starting 4 ms apart and <code>load</code> waiting for both.</sub>
</p>

<p align="center">
  <img src="docs/assets/dashboard-timeline.png" alt="Execution timeline showing a failing task" width="100%">
  <br><sub>The execution timeline records every attempt. The failure shown here is a deliberately injected <code>upstream 503</code> that ends up in the DLQ.</sub>
</p>

---

## 📈 Benchmarks

<p align="center"><img src="docs/assets/terminal-benchmark.png" alt="Benchmark report" width="78%"></p>

**Methodology** ([`scripts/benchmark.sh`](scripts/benchmark.sh)): Docker Compose on a single Apple-silicon laptop, with 1 control plane, PostgreSQL 16, Redis 7 and 3 Go workers (5 slots each, 15 total). Four consecutive runs:

| Run | Tasks/s | p99 claim | Kill → re-queue | Re-queue → claim |
| :-: | --: | --: | --: | --: |
| 1 | 63.9 | 2.98 ms | n/a ³ | 66.6 ms |
| 2 | 47.6 | 2.98 ms | 6.12 s | 5.88 s ² |
| 3 | 74.8 | 0.98 ms | 15.38 s | 63.6 ms |
| 4 | 66.1 | 0.98 ms | 15.44 s | 64.3 ms |

- **Throughput** counts until **100 % of tasks reach `SUCCEEDED`**, not just until submissions are accepted. Each of the 500 tasks sleeps 100 ms, so the 15-slot ceiling is ~150 tasks/s; the gap is real scheduling, network and commit overhead.
- **Claim latency** comes from the Micrometer timer `aegis.task.claim.duration` around the lock-acquisition query. Prometheus reported 3,006 claims with a 0.61 ms mean and a 4 ms max over the session.
- **Recovery** kills a worker that is verifiably holding a canary task (`docker compose kill`). Kill → re-queue is bounded by the canary's 5 s heartbeat timeout plus at most one 10 s monitor tick, which is exactly the 6–15.4 s range observed.

<sub>² Survivors were in idle poll backoff (1 s → 10 s) when the task came back. ³ Recorded before a bug fix that made the canary's heartbeat timeout take effect, so its recovery timing is excluded.</sub>

> Running offline? `./scripts/benchmark.sh --simulate` produces a synthetic baseline that is clearly labelled `SIMULATED` in both console and JSON output.

---

## 🖥 Dashboard & CLI

Served by the control plane at **`http://localhost:8080/dashboard`**. It is plain HTML, CSS and JS with no build step, and it auto-refreshes every 5 s.

<p align="center"><img src="docs/assets/dashboard-workers.png" alt="Worker fleet health" width="100%"></p>

`aegis-cli` is a static Go binary for scripting and CI, with `--format json` for piping into `jq`:

<p align="center"><img src="docs/assets/terminal-cli.png" alt="aegis-cli output" width="100%"></p>

```bash
aegis-cli workflow create -f pipeline.json      aegis-cli workflow start  <id>
aegis-cli workflow list                         aegis-cli workflow cancel <id>
aegis-cli workflow get <id>                     aegis-cli task list <workflow-id>
aegis-cli worker list                           aegis-cli dlq list
```

---

## 🚀 Quick start

**Prerequisites:** Docker (Compose v2) and `make`. Java 21 and Go 1.22+ are only needed for running outside Docker.

```bash
git clone https://github.com/omgond7/AEGIS.git && cd AEGIS
make run                                # Postgres, Redis, control plane, 3 Go workers
make demo-fencing                       # watch a zombie write get rejected (409)
open http://localhost:8080/dashboard    # watch it live
```

Submit your own DAG:

```bash
curl -s -X POST localhost:8080/api/v1/workflows -H 'Content-Type: application/json' -d '{
  "name": "nightly-etl", "priority": 50,
  "tasks": [
    {"name": "extract",     "type": "STANDARD", "payload": {"sleep_ms": 500}},
    {"name": "transform-a", "type": "STANDARD", "depends_on": ["extract"]},
    {"name": "transform-b", "type": "STANDARD", "depends_on": ["extract"], "max_retries": 5},
    {"name": "load",        "type": "STANDARD", "depends_on": ["transform-a", "transform-b"]}
  ]}'
```

| Command | What it does |
| :-- | :-- |
| `make run` / `make stop` | Start / tear down the cluster (`stop` removes volumes) |
| `make demo` | Narrated walkthrough: DAG, retries, priorities, AI agent + approval |
| `make demo-recovery` | Kill a worker mid-flight and watch the work migrate |
| `make demo-fencing` | Reproduce the zombie-worker scenario; expect `409` then `200` |
| `make demo-partition` · `make chaos` | Network-partition and combined chaos scripts |
| `make benchmark` | Throughput, claim latency and failover timings |
| `make test` | Server + worker + CLI test suites |
| `make system-test` | 7-scenario end-to-end suite with zero-data-loss checks |

---

## 🔌 API

Everything is JSON over HTTP using `snake_case`. Errors share one envelope: `{"code", "message", "details"}`.

| Area | Endpoints |
| :-- | :-- |
| **Workflows** | `POST /api/v1/workflows` · `GET /workflows[?status=]` · `GET /workflows/{id}` · `POST /workflows/{id}/start` · `POST /workflows/{id}/cancel` |
| **Task protocol** (workers) | `POST /tasks/claim` · `POST /tasks/{id}/start` · `/heartbeat` · `/complete` · `/fail` |
| **Human gates** | `POST /tasks/{id}/approve` · `POST /tasks/{id}/reject` |
| **Tasks** (read) | `GET /tasks/{id}` · `GET /tasks/{id}/attempts` · `GET /tasks/queue/metrics` |
| **Workers** | `POST /workers/register` · `POST /workers/{id}/heartbeat` · `GET /workers[/{id}]` · `DELETE /workers/{id}` |
| **Dead letters** | `GET /dlq` · `GET /dlq/{id}` · `POST /dlq/{id}/retry` |
| **Idempotency** | `GET /idempotency/{key}` · `PUT /idempotency/{key}` |
| **Ops** | `GET /api/v1/health[/ready]` · `/actuator/health` · `/actuator/prometheus` · `/api/v1/dashboard/*` |

> 📘 Request/response examples and status codes: **[docs/API.md](docs/API.md)**

---

## 🗃 Data model

```mermaid
erDiagram
    WORKFLOWS ||--o{ TASKS : contains
    TASKS ||--o{ TASK_DEPENDENCIES : "depends on"
    TASKS ||--o{ TASK_ATTEMPTS : "audited by"
    TASKS ||--o| DEAD_LETTER_QUEUE : "isolated in"
    WORKERS ||--o{ TASKS : leases
    TASKS ||--o| IDEMPOTENCY_KEYS : "deduplicated by"

    WORKFLOWS {
        uuid id PK
        string status "CREATED to CANCELLED"
        int priority
        jsonb metadata
        int version "optimistic lock"
    }
    TASKS {
        uuid id PK
        uuid workflow_id FK
        string type "STANDARD, AGENT, APPROVAL"
        string status "9-state machine"
        uuid lease_id "fencing token"
        int lease_version "monotonic"
        timestamptz lease_expires_at
        int retry_count
        int max_retries
        timestamptz queued_at "doubles as backoff timer"
        string rate_limit_key
    }
    TASK_DEPENDENCIES {
        uuid task_id PK
        uuid depends_on_task_id PK
    }
    TASK_ATTEMPTS {
        uuid id PK
        uuid task_id FK
        int attempt_number "unique per task"
        string status
    }
    DEAD_LETTER_QUEUE {
        uuid id PK
        uuid task_id FK
        string reason
        jsonb original_payload
    }
    WORKERS {
        uuid id PK
        string status "ACTIVE, DRAINING, OFFLINE"
        jsonb capabilities
        int current_tasks "CHECK >= 0"
    }
    IDEMPOTENCY_KEYS {
        string idempotency_key UK
        jsonb response_data
        timestamptz expires_at
    }
```

Integrity is enforced in the schema itself, not only in application code: `CHECK` constraints on every status column, `CHECK (task_id != depends_on_task_id)`, `UNIQUE (task_id, attempt_number)`, cascading foreign keys and four partial indexes. Migrations are versioned with Flyway.

---

## 🧪 Testing strategy

```text
                    ▲  make system-test   7 end-to-end scenarios on the real cluster, zero-data-loss assertions
                   ╱ ╲ make chaos         worker kill · network partition · zombie fencing
                  ╱   ╲
                 ╱ E2E ╲   Go e2e suite   agent workflows, partitions, demo DAGs against a live server
                ╱───────╲
               ╱ Integr. ╲  JUnit + Testcontainers: real PostgreSQL 16 and Redis 7, no mocks for the DB
              ╱───────────╲ lease recovery · stale completion · fair scheduling · DLQ · rate limiting · timeouts
             ╱    Unit     ╲ DAG validator · state machine · retry math · guardrails · executors · CLI formatting
            ╱───────────────╲
             394 JUnit tests  ·  133 Go test functions  ·  ~22.9k lines of test code (2.4× production code)
```

Concurrency-sensitive code is tested against a **real Postgres**, because `SKIP LOCKED` semantics, partial indexes and CTE atomicity can't be meaningfully mocked.

```bash
make test-server    # JUnit 5 + Spring Boot Test + Testcontainers
make test-worker    # go test ./... (unit + e2e)
make test-cli
make system-test    # full-stack scenarios against docker compose
```

---

## 📊 Observability

| Signal | Where |
| :-- | :-- |
| **Metrics** (Prometheus) | `aegis.tasks.claimed` · `aegis.tasks.completed` · `aegis.tasks.failed` · `aegis.task.claim.duration` · `aegis.task.execution.duration` · `aegis.tasks.queue.depth` · `aegis.workers.active` · `aegis.lease.expirations` · `aegis.retries.total` · `aegis.dead.letter.total` · `aegis.heartbeat.renewals` · `aegis.rate.limit.rejections` |
| **Logs** | Structured JSON (logback / Go `slog`) with a per-request `request_id` carried in MDC |
| **Health** | Liveness + readiness covering Postgres and Redis, wired into Compose health checks |
| **UI** | Real-time dashboard: queue depth history, status distribution, per-priority depth, fleet load, attempt timeline |

---

## 📁 Repository layout

```text
AEGIS/
├── aegis-server/                     Java 21 · Spring Boot 3 control plane
│   └── src/main/java/com/aegis/
│       ├── controller/               REST API (8 controllers)
│       ├── engine/                   DagValidator · SchedulerEngine · MonitorEngine · StateMachine · RetryPolicy
│       ├── queue/                    SkipLockedTaskQueue
│       ├── ratelimit/                RedisTokenBucketLimiter (Lua) · NoopRateLimiter (fail-open)
│       ├── service/ repository/      transactional services · Spring Data JDBC + JdbcTemplate
│       ├── metrics/ config/          Micrometer · RequestId / size-limit filters
│       └── resources/db/migration/   Flyway V1 schema
├── aegis-worker/                     Go worker
│   ├── internal/worker/              poll loop · semaphore · graceful shutdown
│   ├── internal/heartbeat/           lease renewal · lease-loss cancellation
│   ├── internal/executor/            STANDARD · AGENT · APPROVAL executors
│   └── internal/agent/               LLM client (OpenAI-compatible, mock) · tools · guardrails
├── aegis-cli/                        Go CLI
├── scripts/                          demos · chaos · benchmark · system tests
├── deployments/docker/               multi-stage Dockerfiles
└── docs/                             architecture · API · ADRs · assets
```

---

## ⚖️ Design decisions & trade-offs

Each major decision is written up as an Architecture Decision Record, including the alternatives that were rejected:

| ADR | Decision | Main trade-off accepted |
| :-- | :-- | :-- |
| [0001](docs/adr/0001-postgres-skip-locked-queue.md) | PostgreSQL `SKIP LOCKED` as the queue instead of Kafka / RabbitMQ | Queue throughput is bounded by one primary, in exchange for atomic state + dispatch |
| [0002](docs/adr/0002-polyglot-java-control-plane-go-workers.md) | Java control plane, Go workers, HTTP-only boundary | Two toolchains, in exchange for isolation and right-sized runtimes |
| [0003](docs/adr/0003-lease-fencing-tokens.md) | Leases + fencing tokens for task ownership | At-least-once execution; side effects need idempotency keys |
| [0004](docs/adr/0004-virtual-threads-over-reactive.md) | Virtual threads instead of WebFlux | Requires Java 21; pinning on `synchronized` must be avoided |

**Known limits, stated plainly:**
- **At-least-once, not exactly-once.** A worker can finish its side effect and crash before reporting. Fencing guarantees exactly one *commit* of the result; tasks with external side effects should use `idempotency_key`.
- **Single Postgres primary.** It is the throughput ceiling and an availability dependency. The next step would be partitioning the `tasks` table by `workflow_id` hash, or sharding queues across primaries.
- **Polling workers.** Idle backoff (1 s → 10 s) keeps load low, but `LISTEN/NOTIFY` would cut wake-up latency.
- **Stage latency.** Dependents are promoted from `PENDING` on a 5 s scheduler tick, so each DAG level adds up to 5 s of wait (the diamond above spent 2.2 s working and took 21 s end to end). Promoting dependents inside the `complete` transaction would remove that.
- **Fixed-window rate limiting.** It allows a burst of up to 2× at window edges; a sliding-window or GCRA script would smooth that.

## 🗺 Roadmap

- [ ] Promote dependents inside the completion transaction (removes the per-stage tick wait)
- [ ] `LISTEN/NOTIFY` push wake-ups for idle workers
- [ ] OpenTelemetry traces spanning control plane → worker → LLM
- [ ] Workflow versioning and cron-triggered schedules
- [ ] Helm chart + horizontal autoscaling on `aegis.tasks.queue.depth`
- [ ] Sliding-window (GCRA) rate limiter

---

<p align="center">
  Built by <a href="https://github.com/omgond7"><b>Om Gond</b></a> · Licensed under <a href="LICENSE">Apache 2.0</a>
  <br><sub>If this project helped you understand distributed task orchestration, consider giving it a ⭐</sub>
</p>
