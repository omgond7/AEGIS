# AEGIS: Distributed Fault-Tolerant Workflow & Agent Orchestration Engine

[![Java](https://img.shields.io/badge/Java-21%20Loom-ED8B00?logo=openjdk&logoColor=white)](https://openjdk.org/projects/loom/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2+-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Go](https://img.shields.io/badge/Go-1.22+-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7%20Alpine-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

> **AEGIS** is a resilient, polyglot distributed workflow orchestration engine designed for mission-critical DAG pipelines and autonomous AI agent workflows. Built with a high-throughput **Java 21 (Virtual Threads / Loom)** orchestration brain, a distributed fleet of lightweight **Go worker agents**, and an ACID-compliant **PostgreSQL `SKIP LOCKED`** task queue with lease-based distributed ownership.

---

## Table of Contents

- [Architectural Overview](#architectural-overview)
- [System Architecture Diagram](#system-architecture-diagram)
- [Technology Stack](#technology-stack)
- [Key Design Decisions](#key-design-decisions)
- [Quick Start in 3 Steps](#quick-start-in-3-steps)
- [Interactive Web Dashboard](#interactive-web-dashboard)
- [CLI Client (`aegis-cli`)](#cli-client-aegis-cli)
- [Fault Tolerance & Chaos Demos](#fault-tolerance--chaos-demos)
- [Performance Benchmarks](#performance-benchmarks)
- [REST API Reference](#rest-api-reference)
- [State Machine & Consistency Guarantees](#state-machine--consistency-guarantees)
- [Testing & Verification](#testing--verification)
- [Engineering Highlights & Interview Talking Points](#engineering-highlights--interview-talking-points)

---

## Architectural Overview

AEGIS implements a **Polyglot Modular Monolith** architecture splitting centralized scheduling responsibilities from distributed task execution:

```
+-----------------------------------------------------------------------------+
|                                CLIENTS / USERS                              |
|   Web Dashboard (:8080/dashboard)  |  Go CLI (aegis-cli)  |  REST Consumers |
+-----------------------------------------------------------------------------+
                                       | HTTP / REST
                                       v
+-----------------------------------------------------------------------------+
|                      AEGIS ORCHESTRATION SERVER (Java 21)                   |
|  - Spring Boot 3 + Virtual Threads (Project Loom)                           |
|  - REST API & State Machine Management                                      |
|  - DAG Scheduler Engine (Kahn's Topological Sort & Cycle Detection)         |
|  - Heartbeat & Lease Recovery Monitor Engine                                |
|  - Redis Sliding Token-Bucket Rate Limiter                                  |
+-----------------------------------------------------------------------------+
             |                                              |
      SQL / ACID Transactions                   Token Bucket Rate Limiting
             v                                              v
+-------------------------------+              +------------------------------+
|     POSTGRESQL 16 CLUSTER     |              |           REDIS 7            |
| - Tasks & Workflows Tables    |              | - Rate Limit Keys            |
| - SKIP LOCKED Task Queue      |              | - Token Bucket Counters      |
| - Lease Versions & DLQ Logs   |              | - Atomic Lua Scripts         |
+-------------------------------+              +------------------------------+
                                       ^
                         REST API ONLY | (NO Direct DB Access)
                                       v
+-----------------------------------------------------------------------------+
|                        DISTRIBUTED WORKER FLEET (Go)                        |
|   Worker 1 (Standard Tasks)   |   Worker 2 (AI Agents)   |   Worker 3 (...) |
|   - Zero-allocation goroutines                           - Tool execution   |
|   - Autonomous lease heartbeats                          - Human approval   |
+-----------------------------------------------------------------------------+
```

---

## System Architecture Diagram

```mermaid
flowchart TB
    %% Clients
    Client(["Client / API Consumer"])
    CLI(["Go CLI Client (aegis-cli)"])
    Dashboard(["Web Dashboard UI (:8080/dashboard)"])

    subgraph CoreEngine ["AEGIS Core Orchestrator (Java 21 + Spring Boot 3)"]
        direction TB
        API["REST API Layer<br/>(Virtual Threads / Loom)"]
        Scheduler["Scheduler Engine<br/>(Kahn's Algorithm & DAG Resolver)"]
        Monitor["Monitor Engine<br/>(Lease Reclamation & Worker Health)"]
        Dispatcher["Task Dispatcher<br/>(SKIP LOCKED Query Engine)"]
        
        API --- Scheduler
        API --- Dispatcher
        API --- Monitor
    end

    subgraph DataLayer ["State & Infrastructure Layer"]
        direction LR
        DB[("PostgreSQL 16<br/>Persistent State &<br/>SKIP LOCKED Queue")]
        Redis[("Redis 7<br/>Token Bucket Rate Limiter<br/>Atomic Lua Script")]
    end

    subgraph WorkerFleet ["Distributed Worker Fleet (Go 1.22+)"]
        direction LR
        Worker1["Worker Node 1<br/>(Standard Tasks)"]
        Worker2["Worker Node 2<br/>(AI Agent LLM Tasks)"]
        Worker3["Worker Node 3<br/>(Human Approval Gates)"]
    end

    %% External LLMs
    LLM["LLM Providers<br/>(OpenAI / Gemini / Mock)"]

    %% Connections
    Client ==>|"HTTP / JSON"| API
    CLI ==>|"HTTP / JSON"| API
    Dashboard -.->|"HTTP / JSON"| API

    Scheduler <==>|"ACID Updates"| DB
    Monitor <==>|"Lease Expiry Checks"| DB
    Dispatcher <==>|"FOR UPDATE SKIP LOCKED"| DB
    Dispatcher <==>|"Check Limits"| Redis

    Worker1 ==>|"Claim / Heartbeat / Complete"| API
    Worker2 ==>|"Claim / Heartbeat / Complete"| API
    Worker3 ==>|"Claim / Heartbeat / Complete"| API

    Worker2 -.->|"Tool Calls & Reasoning"| LLM

    %% Strict Boundaries
    Worker1 -.-x|"DIRECT ACCESS FORBIDDEN"| DB
    Worker2 -.-x|"DIRECT ACCESS FORBIDDEN"| DB
    Worker3 -.-x|"DIRECT ACCESS FORBIDDEN"| DB

    style CoreEngine fill:#fbf6f0,stroke:#d08c60,stroke-width:2px,color:#222
    style DataLayer fill:#f0f7fa,stroke:#5c9ead,stroke-width:2px,color:#222
    style WorkerFleet fill:#f2f9f2,stroke:#5fa063,stroke-width:2px,color:#222
```

---

## Technology Stack

| Layer | Technology | Version | Purpose & Architectural Justification |
| :--- | :--- | :--- | :--- |
| **Server Engine** | **Java** | `21 (LTS)` | **Project Loom Virtual Threads** handles tens of thousands of concurrent worker connections with negligible memory overhead. Strong typing and mature ecosystem for complex domain state. |
| **Framework** | **Spring Boot** | `3.2.x` | Battle-tested enterprise framework providing dependency injection, JPA/JDBC transaction management, Actuator metrics, and validation. |
| **Worker Nodes** | **Go** | `1.22+` | Compiles to small (~15MB), statically linked binaries with instant cold starts ($<10\text{ms}$) and goroutine concurrency ideal for cloud worker pools. |
| **Primary Database** | **PostgreSQL** | `16-Alpine` | Single source of truth. Powers the queue via `FOR UPDATE SKIP LOCKED`, eliminating external message broker dependencies (e.g. Kafka/RabbitMQ). |
| **Rate Limiter** | **Redis** | `7-Alpine` | Sub-millisecond token-bucket rate limiting via atomic Lua scripts to pace high-throughput API task dispatches. |
| **Migration** | **Flyway** | `10.x` | Deterministic, versioned schema migrations ensuring repeatable deployments across environments. |
| **CLI Tool** | **Go (`aegis-cli`)** | `1.22+` | Native command-line interface with table formatting (`text/tabwriter`) and JSON output. |
| **Containerization** | **Docker Compose** | `v2+` | One-command orchestration bringing up PostgreSQL, Redis, Java Server, and 3 Go Workers. |

---

## Key Design Decisions

### 1. Polyglot Separation: Java Core + Go Workers
- **The Brain (Java Server)**: Complex business rules, strict DAG validation, state aggregation, transaction boundaries, and scheduled monitors require heavy transactional guarantees. Java 21's Virtual Threads enable millions of concurrent I/O operations without reactive framework complexity (no Mono/Flux callback hell).
- **The Muscle (Go Workers)**: Workers run compute, invoke CLI commands, or interface with external LLM APIs. Go's runtime footprint is microscopic compared to the JVM, starts in milliseconds, and spawns lightweight goroutines per task.
- **Strict Boundary**: Workers **never** access PostgreSQL or Redis directly. All interaction happens via idempotent REST contracts over HTTP. This prevents database connection exhaustion and isolates schema evolutions.

### 2. PostgreSQL `FOR UPDATE SKIP LOCKED` as Queue
Instead of introducing Kafka, RabbitMQ, or SQS:
- Task dispatching uses:
  ```sql
  SELECT * FROM tasks 
  WHERE status = 'QUEUED' 
  ORDER BY priority DESC, created_at ASC 
  FOR UPDATE SKIP LOCKED 
  LIMIT 1;
  ```
- **Benefits**:
  - Exactly-once lock acquisition without lock contention or thread blocking.
  - Zero queue lag or dual-write inconsistency between queue messages and database entities.
  - Transactional atomicity: task state transitions, attempt records, and lease assignments commit in a single ACID transaction.

### 3. Lease-Based Ownership & Zombie Fencing
- When a worker claims a task, the server grants a **Lease** containing:
  - `lease_id` (UUID)
  - `lease_version` (Monotonically increasing integer)
  - `lease_expires_at` (Timestamp, typically $+30\text{s}$)
- The worker maintains this lease by issuing background heartbeats every $5\text{s}$.
- If a worker crashes or partitions from the network:
  1. The lease expires.
  2. `MonitorEngine` reclaims the task back to `QUEUED` and increments `lease_version`.
  3. A healthy worker claims the task with `lease_version = N + 1`.
  4. If the crashed worker revives and attempts to complete the task with stale `lease_version = N`, the server rejects it with **`HTTP 409 Conflict` (`LEASE_EXPIRED`)**, protecting against stale completion anomalies.

### 4. DAG Validation & Kahn's Topological Algorithm
- Before accepting a workflow, `DagValidator` checks the task dependency graph for cycles using **Kahn's Algorithm**.
- Cyclic workflows are rejected immediately with the exact cyclic path returned to the caller (`HTTP 400 Bad Request`).
- Root tasks (tasks with zero upstream dependencies) are enqueued immediately. Dependent tasks remain `PENDING` until all dependencies reach `SUCCEEDED`.

---

## Quick Start in 3 Steps

### Prerequisites
- Docker & Docker Compose (`v2+`)
- Make (`GNU make 3.81+`)
- Java 21 & Go 1.22+ (only if running without Docker)

```bash
# Step 1: Start the entire AEGIS cluster (Postgres, Redis, Server, 3 Workers)
make run

# Step 2: Run all 4 comprehensive demo workflows
make demo

# Step 3: Open the interactive Web Dashboard
open http://localhost:8080/dashboard
```

To stop the cluster:
```bash
make stop
```

---

## Interactive Web Dashboard

AEGIS includes a responsive, dark-mode real-time web dashboard served directly from the orchestrator engine at `http://localhost:8080/dashboard`:

```
+--------------------------------------------------------------------------------------------------+
| AEGIS | WORKFLOW ORCHESTRATION ENGINE                                           Active Node: :8080|
+--------------------------------------------------------------------------------------------------+
| METRICS OVERVIEW                                                                                 |
| [ Active Workflows: 12 ]    [ Tasks Processed: 580 ]    [ Workers Online: 3 ]    [ DLQ Tasks: 0 ]|
+--------------------------------------------------------------------------------------------------+
| ACTIVE WORKFLOW EXECUTION GRAPH (DIAMOND DAG)                                                    |
|                                                                                                  |
|      [ extract-data ]  --> COMPLETED (120ms)                                                     |
|         /         \                                                                              |
|  [ transform-a ]   [ transform-b ]  --> RUNNING (Parallel Branches)                              |
|         \         /                                                                              |
|       [ load-analytics ]  --> PENDING (Awaiting Upstream Sinks)                                  |
|                                                                                                  |
+--------------------------------------------------------------------------------------------------+
| WORKER FLEET STATUS                                                                              |
| - worker-1: ACTIVE | Concurrency: 2/10 | Capabilities: [STANDARD, SHELL] | Heartbeat: 1s ago     |
| - worker-2: ACTIVE | Concurrency: 1/10 | Capabilities: [AGENT, LLM]     | Heartbeat: 2s ago     |
| - worker-3: ACTIVE | Concurrency: 0/10 | Capabilities: [APPROVAL]       | Heartbeat: 1s ago     |
+--------------------------------------------------------------------------------------------------+
| DEAD LETTER QUEUE (DLQ) & REPLAY ACTIONS                                                         |
| (No dead-lettered tasks currently. System running at optimal reliability.)                       |
+--------------------------------------------------------------------------------------------------+
```

---

## CLI Client (`aegis-cli`)

AEGIS provides a native Go CLI binary (`aegis-cli`) for headless scripting, automation, and pipeline integration:

### Build the CLI
```bash
make build-cli
# Generates ./bin/aegis-cli
```

### Supported Commands

```bash
# 1. Create a workflow from JSON definition
./bin/aegis-cli workflow create -f ./workflows/etl_pipeline.json

# 2. List all workflows
./bin/aegis-cli workflow list

# 3. Inspect detailed workflow status and DAG task states
./bin/aegis-cli workflow get <workflow-id>

# 4. Start workflow execution
./bin/aegis-cli workflow start <workflow-id>

# 5. Cancel running workflow
./bin/aegis-cli workflow cancel <workflow-id>

# 6. List tasks belonging to a workflow
./bin/aegis-cli task list <workflow-id>

# 7. List active workers and load
./bin/aegis-cli worker list

# 8. List dead-lettered tasks in DLQ
./bin/aegis-cli dlq list

# Optional: JSON output for piping into jq
./bin/aegis-cli --format json workflow list | jq '.[0].status'
```

---

## Fault Tolerance & Chaos Demos

AEGIS includes fully automated chaos testing scripts simulating real-world distributed failure modes:

### 1. Worker Kill & Recovery Demo (`make demo-recovery`)
```bash
make demo-recovery
```
- Submits 20 concurrent tasks across worker fleet.
- Abruptly issues `docker compose kill worker-1` during active processing.
- `MonitorEngine` detects missed heartbeats, reclaims expired leases, and marks worker `OFFLINE`.
- Surviving workers pick up all reclaimed tasks with zero lost progress.
- Revives `worker-1` and validates 100% workflow completion and zero data loss within SLA ($<15\text{s}$).

### 2. Network Partition Simulation (`make demo-partition`)
```bash
make demo-partition
```
- Disconnects worker from Docker bridge network via `docker network disconnect`.
- Leases expire on server; surviving worker claims tasks with incremented `lease_version`.
- Reconnects isolated worker.
- Old worker's late completion attempt is rejected with **`HTTP 409 Conflict`**.
- Surviving worker successfully completes task.

### 3. Automated Chaos Suite (`make chaos`)
```bash
make chaos
```
- Runs both worker crash recovery and network partition simulations with end-to-end timing metrics.

---

## Performance Benchmarks

AEGIS includes a reproducible performance benchmarking suite measuring task completion throughput, database claim latency, and crash failover recovery time.

```bash
# Run against the live cluster (PostgreSQL, Redis, Java Server, 3 Go Workers)
make benchmark

# Or run with custom parameters:
./scripts/benchmark.sh --workflows 100 --tasks 5

# JSON export for CI/CD pipelines:
./scripts/benchmark.sh --json
```

### Measured Results (Apple M-Series / Linux Cluster)

The benchmark was executed against a running cluster comprising the Java 21 Orchestration Brain, PostgreSQL 16 `SKIP LOCKED` task queue, Redis 7, and a fleet of 3 Go worker nodes (15 total concurrent worker slots, each task executing a 100ms compute payload):

```
================================================================================
   AEGIS SYSTEM PERFORMANCE BENCHMARK REPORT (LIVE EMPIRICAL MEASUREMENTS)   
================================================================================
Benchmark Category     | Metric Name              | Measured Value   | Status    
-----------------------+--------------------------+------------------+----------
Throughput             | Batch Workflows          | 100 workflows    | OPTIMAL   
Throughput             | Total Tasks Processed    | 500 tasks        | OPTIMAL   
Throughput             | Workflow Throughput      | 11.0 wf/sec      | OPTIMAL   
Throughput             | Task Throughput          | 55.1 tasks/sec   | OPTIMAL   
-----------------------+--------------------------+------------------+----------
Claim Latency          | P50 (Median Latency)     | 0.0ms (<1ms)     | OPTIMAL   
Claim Latency          | P95 Latency              | 0.98ms           | OPTIMAL   
Claim Latency          | P99 Latency              | 2.00ms           | OPTIMAL   
Claim Latency          | Average Queue Turnaround | 0.49ms           | OPTIMAL   
-----------------------+--------------------------+------------------+----------
Recovery & Failover    | Worker Kill to Re-Queue  | 15.52s           | PASS      
Recovery & Failover    | Re-Queue to Next Claim   | 75.6ms           | PASS      
Recovery & Failover    | Total Failover Recovery  | 15.60s           | PASS (<=20s)
-----------------------+--------------------------+------------------+----------
Total Benchmark Execution Window                 : 28.07s
================================================================================
```

### Benchmark Methodology & Verifiability

1. **Full-Lifecycle Task Throughput**:
   Unlike superficial benchmarks that measure only HTTP POST submission bursts, AEGIS actively polls `/api/v1/dashboard/stats` until **100% of tasks reach terminal `SUCCEEDED` status**. The measured throughput ($55.1\text{ tasks/sec}$) reflects real end-to-end task scheduling, network transmission, worker execution, and ACID state commits across the worker pool.
2. **Sub-Millisecond Claim Latency (`FOR UPDATE SKIP LOCKED`)**:
   Claim latency is instrumented via Spring Boot Actuator Micrometer Timers (`aegis.task.claim.duration`) directly wrapping the database lock-acquisition query. Because PostgreSQL bypasses locked rows without contention, median acquisition latency is sub-millisecond ($<1\text{ms}$), with P99 under $2.0\text{ms}$.
3. **Genuine Crash Recovery & Failover**:
   The recovery benchmark dynamically launches a canary task with a 10s heartbeat timeout, verifies that `worker-1` is actively executing it, and issues `docker compose kill worker-1`. The benchmark observes:
   - **Reclamation Delay ($15.52\text{s}$)**: Heartbeat expiration ($10\text{s}$) plus the server's periodic `MonitorEngine` tick ($5\text{s}$) to detect the dead worker and restore the task to `QUEUED`.
   - **Next Worker Claim ($75.6\text{ms}$)**: Surviving workers (`worker-2`, `worker-3`) pick up the orphaned task within milliseconds of lease reclamation, ensuring zero dropped work.
4. **Simulation Mode Transparency**:
   When running in environments without Docker or offline, pass `--simulate` to run a synthetic baseline. Synthetic runs are clearly branded with `[SIMULATED / SYNTHETIC BASELINE]` in both the console header and JSON payload (`"environment": "SIMULATION"`).

---

## REST API Reference

All requests and responses use `application/json`.

### Workflows
| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/workflows` | Create a new workflow definition with DAG tasks |
| `GET` | `/api/v1/workflows` | List workflows with status filtering (`?status=RUNNING`) |
| `GET` | `/api/v1/workflows/{id}` | Get workflow metadata, task status counts, and tasks |
| `POST` | `/api/v1/workflows/{id}/start` | Transition workflow to `RUNNING` and enqueue roots |
| `POST` | `/api/v1/workflows/{id}/cancel` | Cancel running workflow and active tasks |

### Tasks & Workers
| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/tasks/claim` | Workers atomically claim tasks via `SKIP LOCKED` |
| `POST` | `/api/v1/tasks/{id}/start` | Worker marks task `RUNNING` with `lease_id` |
| `POST` | `/api/v1/tasks/{id}/complete` | Worker submits results and marks task `SUCCEEDED` |
| `POST` | `/api/v1/tasks/{id}/fail` | Record failure reason and schedule retry or DLQ |
| `POST` | `/api/v1/tasks/{id}/heartbeat`| Extend active task lease |
| `POST` | `/api/v1/tasks/{id}/approve` | Human-in-the-loop: approve approval gate task |
| `POST` | `/api/v1/tasks/{id}/reject` | Human-in-the-loop: reject approval gate task |
| `POST` | `/api/v1/workers/register` | Register new worker node |
| `POST` | `/api/v1/workers/{id}/heartbeat`| Worker liveness heartbeat |
| `DELETE`| `/api/v1/workers/{id}` | Deregister worker on graceful shutdown |

### Dead Letter Queue (DLQ)
| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/api/v1/dlq` | List all dead-lettered tasks |
| `GET` | `/api/v1/dlq/{id}` | Inspect failed task payload and stack trace |
| `POST` | `/api/v1/dlq/{id}/retry` | Replay task from DLQ and resume parent workflow |

### Observability & Metrics
| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/actuator/health` | Liveness and readiness probe for Postgres/Redis |
| `GET` | `/actuator/prometheus`| Prometheus metrics scraper endpoint |

---

## State Machine & Consistency Guarantees

### Task Lifecycle State Machine

```
              [Create Workflow]
                      |
                      v
                 +---------+
                 | PENDING | <---------------+ (Upstream dependency not ready)
                 +---------+                 |
                      | (Dependencies Met)   |
                      v                      |
                 +---------+                 |
                 | QUEUED  | <---------------+ (Lease Reclaimed or Retry)
                 +---------+                 |
                      | (Worker Claim)       |
                      v                      |
                 +---------+                 |
                 | LEASED  |                 |
                 +---------+                 |
                      | (Start Task)         |
                      v                      |
                 +---------+                 |
        +------> | RUNNING | ----------------+ (Worker Crash / Lease Expired)
        |        +---------+
(Heartbeat)      /    |    \
        |       /     |     \
        v      v      |      v
  +-----------+       |     +---------------+
  | SUCCEEDED |       |     | DEAD_LETTERED | (Max Retries Exhausted)
  +-----------+       |     +---------------+
                      v             |
                +-----------+       | (DLQ Replay via API)
                | CANCELLED | <-----+
                +-----------+
```

### Consistency & Correctness Invariants
1. **At-Least-Once Execution**: If a worker node crashes mid-execution, its uncompleted task is guaranteed to be re-dispatched.
2. **Idempotency Guard**: Every task execution attempt records worker ID, attempt number, started timestamp, and completed timestamp. Idempotency keys prevent duplicate side-effects.
3. **Strict DAG Topological Ordering**: No dependent task can transition from `PENDING` to `QUEUED` until all parent tasks have reached terminal `SUCCEEDED`.
4. **Fencing Tokens**: Every lease renewal and task completion validates `lease_version` against the current database state, guaranteeing linearizable lease transitions.

---

## Testing & Verification

AEGIS includes a comprehensive, multi-layer verification suite spanning unit tests, integration testcontainers, and full end-to-end system tests:

```bash
# 1. Run all Server unit & integration tests (Java + Spring Boot + Testcontainers)
make test-server

# 2. Run all Worker unit & integration tests (Go)
make test-worker

# 3. Run all CLI client unit tests (Go)
make test-cli

# 4. Run the entire test suite across all services
make test

# 5. Run the 7-scenario End-to-End System Test Suite with Zero Data Loss verification
make system-test
```

---

## Engineering Highlights & Interview Talking Points

If discussing AEGIS in a systems engineering or architecture interview:

1. **Why `SKIP LOCKED` over RabbitMQ or Kafka?**
   - *Simplicity & Atomicity*: External queue brokers introduce distributed transactions (dual-write problem: updating database entity + publishing message). With `SKIP LOCKED`, task state updates and queue dispatch happen in the same ACID transaction.
   - *Zero Partitioning Bottlenecks*: Kafka partitions limit consumer parallelism; `SKIP LOCKED` allows any arbitrary number of workers to consume from the same table without partition rebalancing.

2. **Why Project Loom over Reactive Spring (WebFlux)?**
   - Reactive code is difficult to debug, trace, and profile (stack traces lose contextual thread information).
   - Java 21 Virtual Threads maintain standard imperative syntax and blocking APIs (`Thread.sleep()`, JDBC calls) while scaling to $100,000+$ concurrent virtual threads at 1% the memory cost of OS threads.

3. **How does AEGIS prevent the "Zombie Worker" anomaly?**
   - When a network partition occurs, the partitioned worker may believe it still owns the task and try to submit results after being reclaimed.
   - AEGIS uses **Fencing Tokens (`lease_version`)**. When the server reclaims a task, it increments `lease_version`. When the zombie worker attempts `POST /tasks/{id}/complete`, the server detects the stale version and rejects the payload with `HTTP 409 Conflict`.

4. **Autonomous AI Agent Workflows**:
   - Modern workflows aren't just batch ETL—they incorporate stochastic LLM agent loops.
   - AEGIS natively supports tool execution, dynamic recursion guardrails (preventing infinite LLM tool loops), and **Human-in-the-Loop Approval Gates** that pause execution until human authorization is received via API.

---

## License

AEGIS is released under the **Apache 2.0 License**. See [LICENSE](LICENSE) for details.
