# AEGIS — Distributed Workflow & Agent Execution Engine

## Project Blueprint

**Version**: 1.0  
**Status**: Authoritative Architecture Document  
**Last Updated**: 2025-09-02

---

## Table of Contents

1. [Project Vision](#1-project-vision)
2. [Scope & Non-Scope](#2-scope--non-scope)
3. [Architecture Overview](#3-architecture-overview)
4. [Technology Stack & Decisions](#4-technology-stack--decisions)
5. [Repository Structure](#5-repository-structure)
6. [Domain Model & Data Schema](#6-domain-model--data-schema)
7. [Task State Machine](#7-task-state-machine)
8. [Workflow Model](#8-workflow-model)
9. [Execution Semantics](#9-execution-semantics)
10. [Scheduling & Dispatching](#10-scheduling--dispatching)
11. [Worker Model](#11-worker-model)
12. [Reliability & Failure Handling](#12-reliability--failure-handling)
13. [AI Agent Architecture](#13-ai-agent-architecture)
14. [API Specification](#14-api-specification)
15. [Security Model](#15-security-model)
16. [Observability](#16-observability)
17. [Configuration](#17-configuration)
18. [Deployment](#18-deployment)
19. [Performance & Benchmarking](#19-performance--benchmarking)
20. [Architectural Decision Records](#20-architectural-decision-records)
21. [Major Failure Scenarios](#21-major-failure-scenarios)
22. [System Guarantees Summary](#22-system-guarantees-summary)

---

## 1. Project Vision

AEGIS is a distributed workflow and agent execution engine that reliably orchestrates work across independently running workers. It demonstrates serious understanding of distributed systems problems: task scheduling, lease-based ownership, DAG execution, failure recovery, idempotency, rate limiting, and AI agent orchestration.

The system is conceptually in the space of Temporal, Airflow, and AWS Step Functions, but is an original design built from first principles to solve the core engineering problem: **how do you ensure that distributed work is completed correctly, exactly the right number of times, even when workers crash, networks fail, and work takes variable time?**

AEGIS treats AI agent execution as a first-class task type, demonstrating that the same reliability guarantees that apply to standard compute tasks also apply to LLM-powered agent workflows — including timeout enforcement, tool-call auditing, and human-in-the-loop approval gates.

### Name

AEGIS (Ancient Greek: αἰγίς) — "shield" or "protection." The system shields workflow execution from the chaos of distributed failures.

---

## 2. Scope & Non-Scope

### In Scope

| Capability | Description |
|---|---|
| Workflow Definition | DAG-based workflow definition via API |
| Task Scheduling | Priority-aware, dependency-respecting task scheduling |
| Task Queue | PostgreSQL-backed task queue with SKIP LOCKED |
| Worker Framework | Multi-worker task execution with lease-based ownership |
| Heartbeat & Leasing | Workers maintain leases via heartbeats; stale leases are reclaimed |
| Retry with Backoff | Configurable exponential backoff with jitter |
| Timeout Enforcement | Per-task execution and heartbeat timeouts |
| Dead-Letter Queue | Tasks that exhaust retries are dead-lettered with full context |
| Idempotency | Idempotency key framework to prevent duplicate side effects |
| DAG Execution | Topological dependency resolution; tasks run only when predecessors complete |
| Priority Scheduling | Higher-priority tasks are dispatched first |
| Rate Limiting | Per-key rate limiting via Redis token bucket |
| Worker Failure Recovery | Automatic re-queuing of tasks from crashed workers |
| AI Agent Tasks | LLM agent execution as a task type with tool calling and guardrails |
| Human-in-the-Loop | Approval gate tasks that suspend until human action |
| Observability | Prometheus metrics, structured logging, health checks |
| Web Dashboard | Real-time dashboard showing job states, worker health, queue depth |
| Chaos Demo | Deliberate worker killing with visible recovery |
| Docker Deployment | Full system runs via Docker Compose |

### Out of Scope

| Capability | Rationale |
|---|---|
| Multi-tenancy | Adds complexity without proportional distributed-systems signal |
| Workflow versioning | V2 feature; adds schema migration complexity |
| Kubernetes deployment | Docker Compose is sufficient; K8s adds operational overhead |
| Distributed consensus (Raft/Paxos) | PostgreSQL provides the consistency guarantees we need |
| Event sourcing | Adds complexity; direct state mutation with audit logging is sufficient |
| Workflow DSL / visual editor | API-first is sufficient for portfolio demonstration |
| Sub-workflows / nested DAGs | Adds execution complexity; flat DAGs are sufficient |
| Cron scheduling | Out of scope; workflows are triggered explicitly |
| Multi-region deployment | Single-region is sufficient for demonstration |
| RBAC / authentication | Adds boilerplate without distributed-systems signal |

---

## 3. Architecture Overview

### Design Philosophy

AEGIS follows a **modular monolith** architecture with two separately deployed binaries:

1. **aegis-server**: API server + scheduler + heartbeat monitor (the "brain")
2. **aegis-worker**: Stateless task executor (the "hands")

Both binaries share the same Go module but have distinct responsibilities. This avoids the operational complexity of microservices while maintaining clear module boundaries.

### System Topology

```
┌─────────────────────────────────────────────────────────────────┐
│                        AEGIS SERVER                              │
│                                                                  │
│  ┌──────────┐  ┌────────────┐  ┌──────────────┐  ┌───────────┐ │
│  │ API      │  │ Scheduler  │  │ Heartbeat    │  │ Dashboard │ │
│  │ Server   │  │ (DAG eval) │  │ Monitor      │  │ (Web UI)  │ │
│  │          │  │            │  │              │  │           │ │
│  │ - REST   │  │ - Evaluate │  │ - Detect     │  │ - Job     │ │
│  │ - CRUD   │  │   readiness│  │   stale      │  │   states  │ │
│  │ - Worker │  │ - Enqueue  │  │   leases     │  │ - Worker  │ │
│  │   comms  │  │   ready    │  │ - Reclaim    │  │   health  │ │
│  │          │  │   tasks    │  │   tasks      │  │ - Queue   │ │
│  │          │  │ - Workflow │  │ - Track      │  │   depth   │ │
│  │          │  │   state    │  │   worker     │  │           │ │
│  │          │  │   updates  │  │   health     │  │           │ │
│  └────┬─────┘  └─────┬──────┘  └──────┬───────┘  └─────┬─────┘ │
│       │              │               │                │        │
│       └──────────────┴───────────────┴────────────────┘        │
│                              │                                  │
│                    ┌─────────▼──────────┐                      │
│                    │    Store Layer     │                      │
│                    │  (pgx connection   │                      │
│                    │   pool)            │                      │
│                    └─────────┬──────────┘                      │
└──────────────────────────────┼──────────────────────────────────┘
                               │
                    ┌──────────▼──────────┐
                    │    PostgreSQL       │
                    │  (source of truth)  │
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │      Redis         │
                    │  (rate limiting,   │
                    │   pub/sub notify)  │
                    └────────────────────┘
                               ▲
                               │
          ┌────────────────────┼────────────────────┐
          │                    │                    │
  ┌───────▼───────┐   ┌───────▼───────┐   ┌───────▼───────┐
  │ AEGIS WORKER  │   │ AEGIS WORKER  │   │ AEGIS WORKER  │
  │  Instance 1   │   │  Instance 2   │   │  Instance 3   │
  │               │   │               │   │               │
  │ - Poll/claim  │   │ - Poll/claim  │   │ - Poll/claim  │
  │ - Execute     │   │ - Execute     │   │ - Execute     │
  │ - Heartbeat   │   │ - Heartbeat   │   │ - Heartbeat   │
  │ - Report      │   │ - Report      │   │ - Report      │
  └───────────────┘   └───────────────┘   └───────────────┘
```

### Component Responsibilities

| Component | Responsibility | State Ownership |
|---|---|---|
| **API Server** | Accept workflow/task submissions, serve queries, handle worker communication | None (delegates to store) |
| **Scheduler** | Evaluate DAG readiness, transition PENDING→QUEUED, detect workflow completion | None (reads/writes via store) |
| **Heartbeat Monitor** | Detect expired leases, reclaim tasks, track worker liveness | None (reads/writes via store) |
| **Dashboard** | Serve web UI, provide aggregated metrics | None (reads via store + metrics) |
| **Store Layer** | Encapsulate all database access, enforce invariants | PostgreSQL (authoritative) |
| **Worker** | Claim tasks, execute them, heartbeat, report results | None (stateless) |
| **PostgreSQL** | Persistent state for all workflows, tasks, workers | **Single source of truth** |
| **Redis** | Rate limiting token buckets, pub/sub notifications to workers | Ephemeral only; loss is tolerable |

### Trust Boundaries

```
┌─────────────────────────────────────────────┐
│              TRUSTED ZONE                    │
│                                              │
│   PostgreSQL ◄──► Store Layer ◄──► Engine   │
│                                              │
└─────────────────────┬───────────────────────┘
                      │
         ┌────────────▼────────────┐
         │   SEMI-TRUSTED ZONE     │
         │                         │
         │   Workers (can crash,   │
         │   stall, duplicate)     │
         └────────────┬────────────┘
                      │
         ┌────────────▼────────────┐
         │    UNTRUSTED ZONE       │
         │                         │
         │   External API clients  │
         │   LLM API responses     │
         └─────────────────────────┘
```

**Key trust decisions**:
- Workers are semi-trusted: they can crash or stall, but we assume they don't actively lie about task results (Byzantine faults are out of scope).
- The store layer enforces all invariants; no component can bypass it.
- LLM responses are untrusted and are validated by the agent executor.

---

## 4. Technology Stack & Decisions

### Selected Stack — Polyglot Architecture

#### Core Engine (Server) — Java 21 + Spring Boot 3

| Layer | Technology | Version |
|---|---|---|
| Language | Java | 21 (LTS) |
| Framework | Spring Boot | 3.3+ |
| Concurrency | Project Loom (Virtual Threads) | JDK 21 |
| Database Driver | Spring Data JDBC + HikariCP | latest |
| Migrations | Flyway | latest |
| Logging | SLF4J + Logback | latest |
| Metrics | Micrometer + Prometheus | latest |
| Configuration | application.yml + env vars | — |
| Redis Client | Spring Data Redis (Lettuce) | latest |
| Testing | JUnit 5 + Testcontainers | latest |
| Build | Maven | 3.9+ |

#### Worker Fleet — Go

| Layer | Technology | Version |
|---|---|---|
| Language | Go | 1.22+ |
| HTTP Client | net/http (stdlib) | — |
| Logging | slog (stdlib) | — |
| AI/LLM Client | net/http (stdlib) | — |
| Configuration | envconfig | latest |
| Build | go build | — |

#### Shared Infrastructure

| Layer | Technology | Version |
|---|---|---|
| Database | PostgreSQL | 16 |
| Cache / Rate Limiter | Redis | 7 |
| Containerization | Docker + Docker Compose | latest |
| Dashboard Charts | Chart.js (CDN) | 4.x |

### Decision: Polyglot — Java Server + Go Workers

**Decision**: Use Java 21 + Spring Boot 3 for the core engine (API server, scheduler, monitor) and Go for the stateless worker fleet.

**Alternatives considered**: Pure Go, Pure Java, Rust workers

**Why Java 21 + Spring Boot 3 for the Server**:
- Spring Boot matches 75%+ of Tier-1 backend job descriptions — maximum portfolio relevance
- Project Loom (Virtual Threads) provides massive concurrency without reactive complexity — `Executors.newVirtualThreadPerTaskExecutor()` handles thousands of concurrent scheduling operations
- Spring Data JDBC provides clean repository patterns without JPA/Hibernate overhead
- Spring Boot Actuator gives health checks, metrics (Micrometer), and management endpoints out of the box
- Flyway for type-safe database migrations with Java-based callbacks
- Rich testing ecosystem: JUnit 5, Testcontainers, MockMvc, Spring Boot Test

**Why Go for the Workers**:
- Compiles to a single ~10MB static binary — ideal for Docker containers
- Goroutines are perfect for concurrent task execution + heartbeat management
- Lightweight runtime — workers can scale to hundreds with minimal memory
- Native HTTP client and JSON handling without dependencies
- Demonstrates polyglot engineering — proving you can work across language boundaries
- Go is the industry standard for infrastructure/DevTools (Docker, Kubernetes, Terraform)

**Trade-offs**:
- Two build systems (Maven + Go) add some complexity
- Shared contracts are JSON-over-REST (no shared type system across languages)
- Workers cannot share server-side code (but they shouldn't — workers are intentionally stateless)
- Java server has larger Docker image (~200MB vs ~20MB) but this is acceptable for the brain of the system

**Portfolio signal**:
- Proves fluency in both Java (enterprise) and Go (infrastructure)
- Shows understanding of when to use each language
- Demonstrates polyglot architecture design at system boundaries

### Decision: PostgreSQL SKIP LOCKED as Task Queue (not Kafka)

**Decision**: Use PostgreSQL `SELECT FOR UPDATE SKIP LOCKED` as the task queue mechanism.

**Alternatives considered**: Kafka, RabbitMQ, Redis Streams, dedicated queue table with polling

**Why PostgreSQL SKIP LOCKED**:
- Task state and queue membership are in the same transaction — no two-phase commit needed
- `SKIP LOCKED` was designed exactly for job queue patterns (PostgreSQL 9.5+)
- No additional infrastructure component (Kafka requires ZooKeeper/KRaft, topic management, consumer groups)
- Transactional consistency: claiming a task and updating its state is atomic
- Simpler failure semantics: if the transaction rolls back, the task is automatically "un-claimed"
- For our scale (hundreds to low thousands of tasks/second), PostgreSQL handles the load easily

**Trade-offs**:
- Lower throughput ceiling than Kafka (but we don't need millions of messages/second)
- No built-in pub/sub (we use Redis for optional low-latency notifications)
- Polling adds latency compared to push-based queues (mitigated by Redis NOTIFY pub/sub)

**Guarantees provided**:
- Exactly one worker claims a given task per scheduling round (SKIP LOCKED ensures no double-claim)
- Claim + state transition is atomic (single transaction)
- On worker crash, no explicit "nack" is needed — lease expiry handles recovery

### Decision: Redis for Rate Limiting (not in-process or PostgreSQL)

**Decision**: Use Redis for rate limiting via token bucket algorithm.

**Alternatives considered**: PostgreSQL advisory locks, in-process rate limiter, no rate limiting

**Why Redis**:
- Token bucket in Redis is a well-established pattern with atomic Lua scripts
- Shared across all server instances (if scaled horizontally)
- Sub-millisecond latency for rate limit checks
- Also provides pub/sub for optional worker notification (reducing poll latency)
- Adds genuine engineering signal to the project

**Trade-offs**:
- Additional infrastructure component
- Rate limiting state is ephemeral (but this is acceptable — rate limits reset on Redis restart)
- Adds Redis dependency to the task claiming path

**Redis loss behavior**: If Redis is unavailable, the system falls back to no rate limiting (fail-open). This is a deliberate choice — rate limiting is a performance optimization, not a correctness requirement.

### Decision: REST API (not gRPC)

**Decision**: Use RESTful HTTP/JSON for all communication (API clients, workers, dashboard).

**Alternatives considered**: gRPC, gRPC + REST gateway, GraphQL

**Why REST**:
- Dashboard can call REST directly from JavaScript
- Workers use REST (simpler than gRPC setup — no proto compilation)
- CLI can use REST with `curl` for debugging
- JSON is human-readable for demos and debugging
- Avoids proto compilation complexity for AI coding agents implementing the project

**Trade-offs**:
- No strong typing at the wire level (mitigated by Java Bean Validation + Go struct validation)
- Slightly higher serialization overhead than protobuf (negligible at our scale)
- No bidirectional streaming (not needed — workers poll + heartbeat)

### Decision: Modular Monolith (not microservices)

**Decision**: Two separately deployed components (Java server + Go worker fleet) with clear REST boundaries.

**Alternatives considered**: Separate microservices for API, scheduler, monitor; single binary

**Why modular monolith**:
- The scheduler and monitor need the same database connection pool as the API server
- Separate microservices would require inter-service communication for what are logically internal operations
- Spring Boot's package structure enforces module separation without network overhead
- Docker Compose scales Go workers independently (the key scaling axis)
- Dramatically simpler deployment and debugging

**Trade-offs**:
- Server is a single point of failure (but PostgreSQL is the real source of truth — a restarted server recovers immediately)
- Cannot independently scale scheduler vs. API (but they share the same bottleneck: PostgreSQL)

---

## 5. Repository Structure — Polyglot Monorepo

```
aegis/
├── aegis-server/                      # ☕ Java 21 + Spring Boot 3 (Core Engine)
│   ├── pom.xml
│   ├── src/main/java/com/aegis/
│   │   ├── AegisServerApplication.java
│   │   ├── config/
│   │   │   ├── DatabaseConfig.java
│   │   │   ├── RedisConfig.java
│   │   │   └── SchedulingConfig.java
│   │   ├── model/                     # Domain entities
│   │   │   ├── Workflow.java
│   │   │   ├── Task.java
│   │   │   ├── TaskAttempt.java
│   │   │   ├── DeadLetterEntry.java
│   │   │   ├── Worker.java
│   │   │   └── enums/
│   │   │       ├── WorkflowStatus.java
│   │   │       ├── TaskStatus.java
│   │   │       ├── TaskType.java
│   │   │       └── WorkerStatus.java
│   │   ├── repository/                # Spring Data JDBC repositories
│   │   │   ├── WorkflowRepository.java
│   │   │   ├── TaskRepository.java
│   │   │   ├── WorkerRepository.java
│   │   │   ├── TaskAttemptRepository.java
│   │   │   ├── DeadLetterRepository.java
│   │   │   └── IdempotencyRepository.java
│   │   ├── service/                   # Business logic
│   │   │   ├── WorkflowService.java
│   │   │   ├── TaskService.java
│   │   │   ├── DispatcherService.java
│   │   │   └── WorkerRegistryService.java
│   │   ├── engine/                    # Core engine components
│   │   │   ├── SchedulerEngine.java   # DAG evaluation, task readiness
│   │   │   ├── MonitorEngine.java     # Heartbeat monitor, lease recovery
│   │   │   ├── StateMachine.java      # Task state machine
│   │   │   ├── RetryPolicy.java       # Exponential backoff + jitter
│   │   │   └── DagValidator.java      # Kahn's algorithm cycle detection
│   │   ├── queue/
│   │   │   └── SkipLockedTaskQueue.java
│   │   ├── ratelimit/
│   │   │   ├── RateLimiter.java
│   │   │   └── RedisTokenBucketLimiter.java
│   │   ├── controller/                # REST controllers
│   │   │   ├── WorkflowController.java
│   │   │   ├── TaskController.java
│   │   │   ├── WorkerController.java
│   │   │   ├── DeadLetterController.java
│   │   │   ├── DashboardController.java
│   │   │   └── HealthController.java
│   │   ├── dto/                       # Request/Response DTOs
│   │   │   ├── request/
│   │   │   │   ├── CreateWorkflowRequest.java
│   │   │   │   ├── ClaimTaskRequest.java
│   │   │   │   ├── CompleteTaskRequest.java
│   │   │   │   ├── FailTaskRequest.java
│   │   │   │   └── RegisterWorkerRequest.java
│   │   │   └── response/
│   │   │       ├── WorkflowResponse.java
│   │   │       ├── TaskResponse.java
│   │   │       ├── ErrorResponse.java
│   │   │       └── DashboardStatsResponse.java
│   │   ├── exception/
│   │   │   ├── GlobalExceptionHandler.java
│   │   │   ├── NotFoundException.java
│   │   │   ├── ConflictException.java
│   │   │   └── ValidationException.java
│   │   └── dashboard/
│   │       └── static/                # Embedded dashboard assets
│   │           ├── index.html
│   │           ├── style.css
│   │           └── app.js
│   ├── src/main/resources/
│   │   ├── application.yml
│   │   ├── application-docker.yml
│   │   └── db/migration/              # Flyway migrations
│   │       └── V1__init_schema.sql
│   └── src/test/java/com/aegis/
│       ├── service/
│       ├── engine/
│       ├── repository/
│       ├── controller/
│       └── integration/
│
├── aegis-worker/                      # 🐹 Go 1.22+ (Worker Fleet)
│   ├── go.mod
│   ├── go.sum
│   ├── cmd/
│   │   └── worker/
│   │       └── main.go
│   ├── internal/
│   │   ├── client/                    # HTTP client to talk to Java server
│   │   │   └── server_client.go
│   │   ├── worker/
│   │   │   ├── worker.go              # Main worker loop + adaptive polling
│   │   │   └── shutdown.go            # Graceful shutdown
│   │   ├── executor/                  # Task executors
│   │   │   ├── executor.go            # Interface + registry
│   │   │   ├── standard.go            # Standard task executor
│   │   │   ├── agent.go               # AI agent executor
│   │   │   └── approval.go            # Approval task executor
│   │   ├── heartbeat/
│   │   │   └── heartbeat.go           # Per-task heartbeat goroutine
│   │   ├── agent/                     # AI agent framework
│   │   │   ├── agent.go               # Agent execution loop
│   │   │   ├── tool.go                # Tool registry
│   │   │   ├── llm.go                 # LLM client interface
│   │   │   └── mock_llm.go            # Mock LLM for testing
│   │   ├── model/                     # Lightweight DTOs (matches server JSON)
│   │   │   ├── task.go
│   │   │   ├── worker.go
│   │   │   └── enums.go
│   │   └── config/
│   │       └── config.go
│   └── tests/
│       ├── integration/
│       └── benchmark/
│
├── aegis-cli/                         # 🐹 Go CLI client
│   ├── go.mod
│   ├── cmd/
│   │   └── cli/
│   │       └── main.go
│   └── internal/
│
├── deployments/
│   ├── docker/
│   │   ├── Dockerfile.server          # Multi-stage Maven build
│   │   └── Dockerfile.worker          # Multi-stage Go build
│   └── docker-compose.yml
├── scripts/
│   ├── demo.sh
│   ├── chaos.sh
│   └── benchmark.sh
├── docs/
│   ├── 01-AEGIS-PROJECT-BLUEPRINT.md
│   ├── 02-AEGIS-IMPLEMENTATION-TASK-PLAN.md
│   └── 03-AEGIS-ANTIGRAVITY-TASK-LIST.md
├── Makefile
└── README.md
```

### Module Boundaries

#### Java Server (Spring Boot)

| Package | Responsibility | May Depend On |
|---|---|---|
| `controller` | HTTP request handling | `service`, `dto`, `exception` |
| `service` | Business logic, orchestration | `repository`, `model`, `engine`, `queue`, `ratelimit` |
| `engine` | Scheduling, monitoring, state machine | `repository`, `model` |
| `repository` | Database access (Spring Data JDBC) | `model` |
| `model` | Domain entities + enums | nothing |
| `dto` | Request/Response objects | `model` (for mapping) |
| `queue` | SKIP LOCKED queue operations | `repository`, `model` |
| `ratelimit` | Redis rate limiting | `config` |
| `config` | Spring configuration beans | nothing |
| `exception` | Custom exceptions + global handler | `dto` |

#### Go Worker

| Package | Responsibility | May Depend On |
|---|---|---|
| `cmd/worker` | Entry point | `internal/*` |
| `internal/client` | HTTP client to server | `model` |
| `internal/worker` | Main loop, polling, shutdown | `client`, `executor`, `heartbeat`, `config` |
| `internal/executor` | Task execution | `model`, `agent` |
| `internal/heartbeat` | Lease heartbeats | `client`, `model` |
| `internal/agent` | AI agent execution | `model` |
| `internal/model` | Lightweight DTOs | stdlib only |
| `internal/config` | Environment config | stdlib only |

Workers communicate with the server exclusively via REST API — they never access the database directly.

---

## 6. Domain Model & Data Schema

### Core Entities

#### Workflow

A workflow is a directed acyclic graph (DAG) of tasks. It is the top-level unit of work.

```go
type Workflow struct {
    ID          uuid.UUID         `json:"id"`
    Name        string            `json:"name"`
    Description string            `json:"description,omitempty"`
    Status      WorkflowStatus    `json:"status"`
    Priority    int               `json:"priority"`
    Metadata    map[string]any    `json:"metadata,omitempty"`
    CreatedAt   time.Time         `json:"created_at"`
    UpdatedAt   time.Time         `json:"updated_at"`
    StartedAt   *time.Time        `json:"started_at,omitempty"`
    CompletedAt *time.Time        `json:"completed_at,omitempty"`
    Version     int               `json:"version"`
}
```

#### Task

A task is a single unit of work within a workflow. Tasks have rich execution metadata.

```go
type Task struct {
    ID                     uuid.UUID    `json:"id"`
    WorkflowID             uuid.UUID    `json:"workflow_id"`
    Name                   string       `json:"name"`
    Type                   TaskType     `json:"type"`       // standard, agent, approval
    Status                 TaskStatus   `json:"status"`
    Priority               int          `json:"priority"`
    Payload                map[string]any `json:"payload"`
    Result                 map[string]any `json:"result,omitempty"`
    ErrorMessage           string       `json:"error_message,omitempty"`

    // Lease management
    WorkerID               *uuid.UUID   `json:"worker_id,omitempty"`
    LeaseID                *uuid.UUID   `json:"lease_id,omitempty"`
    LeaseExpiresAt         *time.Time   `json:"lease_expires_at,omitempty"`
    LeaseVersion           int          `json:"lease_version"`

    // Execution configuration
    MaxRetries             int          `json:"max_retries"`
    RetryCount             int          `json:"retry_count"`
    RetryBackoffBaseSeconds int         `json:"retry_backoff_base_seconds"`
    TimeoutSeconds         int          `json:"timeout_seconds"`
    HeartbeatTimeoutSeconds int         `json:"heartbeat_timeout_seconds"`

    // Idempotency
    IdempotencyKey         string       `json:"idempotency_key,omitempty"`

    // Rate limiting
    RateLimitKey           string       `json:"rate_limit_key,omitempty"`
    RateLimitPerSecond     int          `json:"rate_limit_per_second,omitempty"`

    // Dependencies (populated on read, not stored in tasks table)
    DependsOn              []uuid.UUID  `json:"depends_on,omitempty"`

    // Timestamps
    CreatedAt              time.Time    `json:"created_at"`
    UpdatedAt              time.Time    `json:"updated_at"`
    QueuedAt               *time.Time   `json:"queued_at,omitempty"`
    StartedAt              *time.Time   `json:"started_at,omitempty"`
    CompletedAt            *time.Time   `json:"completed_at,omitempty"`
    Version                int          `json:"version"`
}
```

#### Task Attempt

Records each execution attempt for audit and debugging.

```go
type TaskAttempt struct {
    ID            uuid.UUID      `json:"id"`
    TaskID        uuid.UUID      `json:"task_id"`
    AttemptNumber int            `json:"attempt_number"`
    WorkerID      *uuid.UUID     `json:"worker_id,omitempty"`
    Status        TaskStatus     `json:"status"`
    StartedAt     time.Time      `json:"started_at"`
    CompletedAt   *time.Time     `json:"completed_at,omitempty"`
    ErrorMessage  string         `json:"error_message,omitempty"`
    Output        map[string]any `json:"output,omitempty"`
}
```

#### Dead-Letter Entry

```go
type DeadLetterEntry struct {
    ID            uuid.UUID      `json:"id"`
    TaskID        uuid.UUID      `json:"task_id"`
    WorkflowID    uuid.UUID      `json:"workflow_id"`
    TaskName      string         `json:"task_name"`
    Reason        string         `json:"reason"`
    LastError     string         `json:"last_error"`
    TotalAttempts int            `json:"total_attempts"`
    Payload       map[string]any `json:"payload,omitempty"`
    CreatedAt     time.Time      `json:"created_at"`
}
```

#### Worker

```go
type Worker struct {
    ID              uuid.UUID      `json:"id"`
    Name            string         `json:"name"`
    Status          WorkerStatus   `json:"status"`  // ACTIVE, DRAINING, OFFLINE
    Capabilities    []string       `json:"capabilities"`
    ActiveTasks     int            `json:"active_tasks"`
    MaxConcurrency  int            `json:"max_concurrency"`
    LastHeartbeatAt time.Time      `json:"last_heartbeat_at"`
    RegisteredAt    time.Time      `json:"registered_at"`
    Metadata        map[string]any `json:"metadata,omitempty"`
}
```

### Enums

```go
type WorkflowStatus string
const (
    WorkflowStatusCreated   WorkflowStatus = "CREATED"
    WorkflowStatusRunning   WorkflowStatus = "RUNNING"
    WorkflowStatusCompleted WorkflowStatus = "COMPLETED"
    WorkflowStatusFailed    WorkflowStatus = "FAILED"
    WorkflowStatusCancelled WorkflowStatus = "CANCELLED"
)

type TaskStatus string
const (
    TaskStatusPending      TaskStatus = "PENDING"
    TaskStatusQueued       TaskStatus = "QUEUED"
    TaskStatusLeased       TaskStatus = "LEASED"
    TaskStatusRunning      TaskStatus = "RUNNING"
    TaskStatusSucceeded    TaskStatus = "SUCCEEDED"
    TaskStatusFailed       TaskStatus = "FAILED"
    TaskStatusTimedOut     TaskStatus = "TIMED_OUT"
    TaskStatusDeadLettered TaskStatus = "DEAD_LETTERED"
    TaskStatusCancelled    TaskStatus = "CANCELLED"
)

type TaskType string
const (
    TaskTypeStandard TaskType = "standard"
    TaskTypeAgent    TaskType = "agent"
    TaskTypeApproval TaskType = "approval"
)

type WorkerStatus string
const (
    WorkerStatusActive   WorkerStatus = "ACTIVE"
    WorkerStatusDraining WorkerStatus = "DRAINING"
    WorkerStatusOffline  WorkerStatus = "OFFLINE"
)
```

### Database Schema

```sql
-- ==========================================
-- WORKFLOWS
-- ==========================================
CREATE TABLE workflows (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            VARCHAR(255) NOT NULL,
    description     TEXT DEFAULT '',
    status          VARCHAR(32) NOT NULL DEFAULT 'CREATED'
                    CHECK (status IN ('CREATED','RUNNING','COMPLETED','FAILED','CANCELLED')),
    priority        INTEGER NOT NULL DEFAULT 0,
    metadata        JSONB NOT NULL DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    version         INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX idx_workflows_status ON workflows(status);

-- ==========================================
-- TASKS
-- ==========================================
CREATE TABLE tasks (
    id                          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id                 UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    name                        VARCHAR(255) NOT NULL,
    type                        VARCHAR(32) NOT NULL DEFAULT 'standard'
                                CHECK (type IN ('standard','agent','approval')),
    status                      VARCHAR(32) NOT NULL DEFAULT 'PENDING'
                                CHECK (status IN ('PENDING','QUEUED','LEASED','RUNNING',
                                       'SUCCEEDED','FAILED','TIMED_OUT','DEAD_LETTERED','CANCELLED')),
    priority                    INTEGER NOT NULL DEFAULT 0,
    payload                     JSONB NOT NULL DEFAULT '{}',
    result                      JSONB,
    error_message               TEXT DEFAULT '',

    -- Lease management
    worker_id                   UUID,
    lease_id                    UUID,
    lease_expires_at            TIMESTAMPTZ,
    lease_version               INTEGER NOT NULL DEFAULT 0,

    -- Execution configuration
    max_retries                 INTEGER NOT NULL DEFAULT 3,
    retry_count                 INTEGER NOT NULL DEFAULT 0,
    retry_backoff_base_seconds  INTEGER NOT NULL DEFAULT 2,
    timeout_seconds             INTEGER NOT NULL DEFAULT 300,
    heartbeat_timeout_seconds   INTEGER NOT NULL DEFAULT 30,

    -- Idempotency
    idempotency_key             VARCHAR(255),

    -- Rate limiting
    rate_limit_key              VARCHAR(255),
    rate_limit_per_second       INTEGER DEFAULT 0,

    -- Timestamps
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    queued_at                   TIMESTAMPTZ,
    started_at                  TIMESTAMPTZ,
    completed_at                TIMESTAMPTZ,

    version                     INTEGER NOT NULL DEFAULT 1
);

-- Index for SKIP LOCKED task claiming: only queued tasks, ordered by priority
CREATE INDEX idx_tasks_queue ON tasks(priority DESC, queued_at ASC)
    WHERE status = 'QUEUED';

-- Index for lease expiry scanning
CREATE INDEX idx_tasks_lease_expiry ON tasks(lease_expires_at)
    WHERE status IN ('LEASED', 'RUNNING') AND lease_expires_at IS NOT NULL;

-- Index for workflow task lookups
CREATE INDEX idx_tasks_workflow_id ON tasks(workflow_id);

-- Index for worker task lookups
CREATE INDEX idx_tasks_worker_id ON tasks(worker_id)
    WHERE worker_id IS NOT NULL;

-- Index for idempotency lookups
CREATE INDEX idx_tasks_idempotency ON tasks(idempotency_key)
    WHERE idempotency_key IS NOT NULL AND idempotency_key != '';

-- ==========================================
-- TASK DEPENDENCIES (DAG edges)
-- ==========================================
CREATE TABLE task_dependencies (
    task_id             UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    depends_on_task_id  UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (task_id, depends_on_task_id),
    CHECK (task_id != depends_on_task_id)
);

CREATE INDEX idx_task_deps_depends_on ON task_dependencies(depends_on_task_id);

-- ==========================================
-- TASK ATTEMPTS
-- ==========================================
CREATE TABLE task_attempts (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id         UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    attempt_number  INTEGER NOT NULL,
    worker_id       UUID,
    status          VARCHAR(32) NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ,
    error_message   TEXT DEFAULT '',
    output          JSONB,
    UNIQUE(task_id, attempt_number)
);

CREATE INDEX idx_attempts_task_id ON task_attempts(task_id);

-- ==========================================
-- DEAD LETTER QUEUE
-- ==========================================
CREATE TABLE dead_letter_queue (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id         UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    workflow_id     UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    task_name       VARCHAR(255) NOT NULL DEFAULT '',
    reason          TEXT NOT NULL,
    last_error      TEXT DEFAULT '',
    total_attempts  INTEGER NOT NULL,
    payload         JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_dlq_workflow_id ON dead_letter_queue(workflow_id);
CREATE INDEX idx_dlq_created_at ON dead_letter_queue(created_at);

-- ==========================================
-- WORKERS
-- ==========================================
CREATE TABLE workers (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name              VARCHAR(255) NOT NULL,
    status            VARCHAR(32) NOT NULL DEFAULT 'ACTIVE'
                      CHECK (status IN ('ACTIVE','DRAINING','OFFLINE')),
    capabilities      JSONB NOT NULL DEFAULT '[]',
    active_tasks      INTEGER NOT NULL DEFAULT 0,
    max_concurrency   INTEGER NOT NULL DEFAULT 5,
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    registered_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata          JSONB NOT NULL DEFAULT '{}'
);

CREATE INDEX idx_workers_status ON workers(status);
CREATE INDEX idx_workers_heartbeat ON workers(last_heartbeat_at);

-- ==========================================
-- IDEMPOTENCY KEYS
-- ==========================================
CREATE TABLE idempotency_keys (
    key         VARCHAR(255) PRIMARY KEY,
    task_id     UUID NOT NULL,
    result      JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_idempotency_expires ON idempotency_keys(expires_at);
```

---

## 7. Task State Machine

### State Diagram

```
                    ┌────────────────────────────────────────────────────┐
                    │                                                    │
                    │        CANCELLED ◄──────────────────────────┐      │
                    │            ▲                                │      │
                    │            │ (cancel)                       │      │
                    │            │                                │      │
     ┌──────────►  PENDING ─────┼───────────► QUEUED ──────► LEASED     │
     │           (initial)      │          (scheduler       (worker     │
     │                          │           enqueues)        claims)    │
     │                          │               ▲               │       │
     │                          │               │               │       │
     │                          │               │          ┌────▼────┐  │
     │                          │               │          │ RUNNING │  │
     │                          │               │          │         │  │
     │                          │               │          └────┬────┘  │
     │                          │               │               │       │
     │                          │          ┌────┴────┐     ┌────┴────┐  │
     │                          │          │ QUEUED  │     │         │  │
     │                          │          │ (retry) │     ▼         ▼  │
     │                          │          └─────────┘  SUCCEEDED  FAILED
     │                          │               ▲                    │  │
     │                          │               │                    │  │
     │                          │               │   retry_count      │  │
     │                          │               │   < max_retries    │  │
     │                          │               │◄───────────────────┘  │
     │                          │                                      │
     │                          │          retry_count >= max_retries   │
     │                          │               │                      │
     │                          │               ▼                      │
     │                          │         DEAD_LETTERED                │
     │                          │                                      │
     │                          │         TIMED_OUT ───► QUEUED (retry)│
     │                          │            or  ───► DEAD_LETTERED    │
     │                          │                                      │
     │      lease expires       │                                      │
     │      (monitor reclaims)  │                                      │
     │◄─── LEASED/RUNNING ─────┘                                      │
     │      status → QUEUED                                            │
     │      (lease_version++)                                          │
     └─────────────────────────────────────────────────────────────────┘
```

### Valid State Transitions

| From | To | Trigger | Invariants |
|---|---|---|---|
| PENDING | QUEUED | Scheduler: all dependencies SUCCEEDED | workflow.status must be RUNNING |
| PENDING | CANCELLED | User cancellation | — |
| QUEUED | LEASED | Worker: SELECT FOR UPDATE SKIP LOCKED | lease_id, worker_id, lease_expires_at set |
| QUEUED | CANCELLED | User cancellation | — |
| LEASED | RUNNING | Worker: reports execution started | Same lease_id required |
| LEASED | QUEUED | Monitor: lease expired | lease_version incremented, worker_id cleared |
| RUNNING | SUCCEEDED | Worker: reports success | Same lease_id required |
| RUNNING | FAILED | Worker: reports failure | Same lease_id required |
| RUNNING | TIMED_OUT | Monitor: execution timeout | lease_version incremented |
| RUNNING | QUEUED | Monitor: heartbeat timeout | lease_version incremented, worker_id cleared |
| FAILED | QUEUED | Engine: retry_count < max_retries | retry_count incremented, backoff delay applied |
| FAILED | DEAD_LETTERED | Engine: retry_count >= max_retries | DLQ entry created |
| TIMED_OUT | QUEUED | Engine: retry_count < max_retries | retry_count incremented |
| TIMED_OUT | DEAD_LETTERED | Engine: retry_count >= max_retries | DLQ entry created |

### Transition Invariants

1. **QUEUED → LEASED**: Must use `SELECT FOR UPDATE SKIP LOCKED` to prevent double-claim.
2. **LEASED/RUNNING → SUCCEEDED/FAILED**: Worker must present the current `lease_id`. If `lease_id` doesn't match (stale worker), the transition is **rejected**.
3. **LEASED/RUNNING → QUEUED** (recovery): Only the heartbeat monitor may perform this transition, and it must increment `lease_version`.
4. **Any terminal transition**: Must create a `task_attempt` record.
5. **FAILED → QUEUED** (retry): `queued_at` is set to `NOW() + backoff_duration` to enforce delay.
6. **→ DEAD_LETTERED**: Must create a `dead_letter_queue` entry with full context.

### Stale Completion Protection

When a worker completes a task after its lease has expired:

1. Worker calls `POST /api/v1/tasks/:id/complete` with `lease_id=ABC`
2. Server checks: `tasks.lease_id = ABC`?
3. If the monitor has already reclaimed the task, `lease_id` has been cleared or changed
4. Server rejects with `409 Conflict: lease expired`
5. Worker logs the rejection and moves on (the task will be re-executed by another worker)

This prevents stale results from overwriting newer execution state.

---

## 8. Workflow Model

### Workflow Lifecycle

```
CREATED ──► RUNNING ──► COMPLETED
                    ──► FAILED
         ──► CANCELLED
```

| Transition | Condition |
|---|---|
| CREATED → RUNNING | User calls `POST /workflows/:id/start`; root tasks (no dependencies) transition to QUEUED |
| RUNNING → COMPLETED | All tasks in SUCCEEDED status |
| RUNNING → FAILED | Any task in DEAD_LETTERED status (configurable: fail-fast or continue) |
| CREATED/RUNNING → CANCELLED | User cancels; all non-terminal tasks transition to CANCELLED |

### DAG Model

A workflow's tasks form a DAG where edges represent "depends on" relationships:

```
Task A ──► Task C ──► Task E
Task B ──► Task C
Task B ──► Task D ──► Task E
```

**Interpretation**: Task C cannot begin until both A and B have SUCCEEDED. Task E cannot begin until both C and D have SUCCEEDED.

### DAG Validation

On workflow creation, the DAG is validated using Kahn's algorithm for topological sort:

1. Build adjacency list from `task_dependencies`
2. Compute in-degree for each task
3. Process tasks with in-degree 0
4. If all tasks are processed, the DAG is valid
5. If tasks remain unprocessed, a cycle exists → reject with error

### Workflow State Aggregation

The scheduler periodically evaluates workflow state:

```sql
-- Count tasks by status for a workflow
SELECT
    COUNT(*) FILTER (WHERE status = 'SUCCEEDED') as succeeded,
    COUNT(*) FILTER (WHERE status = 'DEAD_LETTERED') as dead_lettered,
    COUNT(*) FILTER (WHERE status = 'CANCELLED') as cancelled,
    COUNT(*) as total
FROM tasks WHERE workflow_id = $1;
```

- If `succeeded = total` → workflow COMPLETED
- If `dead_lettered > 0` → workflow FAILED (under fail-fast policy)
- If `succeeded + dead_lettered + cancelled = total` → workflow FAILED

### Workflow Submission API

A workflow is submitted as a single atomic API call:

```json
{
    "name": "data-pipeline-v1",
    "description": "ETL pipeline for user analytics",
    "priority": 5,
    "tasks": [
        {
            "name": "extract-users",
            "type": "standard",
            "payload": {"source": "users_db", "query": "SELECT * FROM users"},
            "timeout_seconds": 120,
            "max_retries": 3
        },
        {
            "name": "extract-events",
            "type": "standard",
            "payload": {"source": "events_db", "query": "SELECT * FROM events"},
            "timeout_seconds": 120,
            "max_retries": 3
        },
        {
            "name": "transform-data",
            "type": "standard",
            "payload": {"transform": "join_and_aggregate"},
            "depends_on": ["extract-users", "extract-events"],
            "timeout_seconds": 300,
            "max_retries": 2
        },
        {
            "name": "load-warehouse",
            "type": "standard",
            "payload": {"target": "analytics_warehouse"},
            "depends_on": ["transform-data"],
            "timeout_seconds": 600,
            "max_retries": 1
        }
    ]
}
```

The server:
1. Validates the DAG (no cycles, all dependency names resolve)
2. Creates the workflow and all tasks in a single transaction
3. Tasks start in PENDING status
4. Returns the workflow ID

---

## 9. Execution Semantics

### Delivery Guarantee: At-Least-Once

Tasks may be delivered to workers more than once. This happens when:
- A worker crashes after claiming a task but before completing it
- The heartbeat monitor reclaims the task and re-queues it
- A new worker claims and executes the task

**Implication**: Task execution logic must be idempotent or use the provided idempotency key.

### Execution Guarantee: At-Least-Once with Idempotency Support

- The engine guarantees that every task will be executed at least once (barring permanent system failure)
- The engine provides an `idempotency_key` field that workers can use to deduplicate side effects
- The engine does NOT guarantee exactly-once execution of side effects — that is the task implementor's responsibility
- The engine prevents stale completions via lease version checking

### Ordering Guarantee: DAG-Defined Partial Order

- Tasks within a workflow respect DAG dependencies
- Tasks at the same DAG level may execute in any order and on any worker
- Cross-workflow task ordering is NOT guaranteed
- Priority affects scheduling order but not correctness

### Durability Guarantee: PostgreSQL WAL

- All state is persisted to PostgreSQL with WAL-backed durability
- Any process crash leaves the system in a consistent state
- Recovery is automatic: the scheduler and monitor resume from current database state

### Retry Semantics

- Each task has `max_retries` (default 3)
- On failure, if `retry_count < max_retries`: re-queue with backoff delay
- Backoff formula: `min(base * 2^attempt + jitter, max_backoff)`
  - `base`: `retry_backoff_base_seconds` (default 2s)
  - `jitter`: random 0-1s
  - `max_backoff`: 300s (5 minutes)
- On failure, if `retry_count >= max_retries`: move to DEAD_LETTERED

### Timeout Semantics (Two-Level)

1. **Heartbeat timeout** (`heartbeat_timeout_seconds`, default 30s):
   - If a worker hasn't sent a heartbeat within this duration, the lease expires
   - The monitor reclaims the task (sets status to QUEUED)
   - This detects crashed workers

2. **Execution timeout** (`timeout_seconds`, default 300s):
   - Maximum wall-clock time from when the task starts RUNNING
   - If exceeded, the monitor sets the task to TIMED_OUT
   - Counts as a failure attempt for retry purposes

### Cancellation Semantics: Cooperative

- User calls `POST /workflows/:id/cancel`
- All non-terminal tasks in the workflow transition to CANCELLED
- Tasks that are currently LEASED or RUNNING: the `cancelled` flag is set
- Workers check the cancelled flag on their next heartbeat response
- Workers are expected to stop execution and report cancellation
- If a worker ignores cancellation, the lease will eventually expire and the task stays CANCELLED

### Duplicate Behavior

- If two workers somehow both claim the same task (should be impossible with SKIP LOCKED, but defense in depth):
  - Only one will have the correct `lease_id`
  - The other's completion will be rejected with 409 Conflict
- Idempotency keys allow task implementations to detect and skip duplicate execution

### Recovery Behavior

When the AEGIS server starts (or restarts):
1. The scheduler immediately scans for workflows in RUNNING state
2. It evaluates DAG readiness for all PENDING tasks
3. The monitor scans for expired leases and reclaims them
4. Normal scheduling resumes within one scheduler tick (default 5s)

No manual intervention is required.

---

## 10. Scheduling & Dispatching

### Scheduler (Server-Side)

The scheduler runs as a goroutine in the AEGIS server. It ticks every `AEGIS_SCHEDULER_INTERVAL` (default 5s).

On each tick:
1. Load all workflows in RUNNING status
2. For each workflow, find PENDING tasks whose dependencies are all SUCCEEDED
3. Transition those tasks from PENDING → QUEUED (set `queued_at = NOW()`)
4. Check workflow completion conditions
5. Update workflow status if all tasks are terminal

**Concurrency protection**: The scheduler acquires a PostgreSQL advisory lock per workflow to prevent duplicate scheduling if multiple server instances run (future horizontal scaling).

```sql
-- Advisory lock per workflow (prevents duplicate scheduling)
SELECT pg_try_advisory_xact_lock(hashtext($1::text))
```

### Dispatcher (Worker-Side Claiming)

Workers poll the server for available tasks. The server uses SKIP LOCKED to atomically claim a task.

**Claiming query**:

```sql
WITH claimable AS (
    SELECT id
    FROM tasks
    WHERE status = 'QUEUED'
      AND (queued_at <= NOW())  -- respects retry backoff delay
    ORDER BY priority DESC, queued_at ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE tasks
SET status = 'LEASED',
    worker_id = $1,
    lease_id = gen_random_uuid(),
    lease_expires_at = NOW() + (heartbeat_timeout_seconds || ' seconds')::INTERVAL,
    lease_version = lease_version + 1,
    updated_at = NOW()
FROM claimable
WHERE tasks.id = claimable.id
RETURNING tasks.*;
```

**Key properties**:
- `SKIP LOCKED` ensures no two workers claim the same task
- Priority ordering ensures higher-priority tasks are claimed first
- `queued_at` check respects retry backoff delays
- `lease_version` increment provides stale-completion protection
- The entire operation is atomic (single UPDATE with CTE)

### Worker Polling Strategy

Workers poll at a configurable interval (default 1s). To reduce unnecessary polling:

1. **Exponential backoff on empty poll**: If no task is found, double the poll interval up to 10s
2. **Reset on success**: When a task is found, reset poll interval to 1s
3. **Redis pub/sub notification** (optional optimization): Server publishes to a Redis channel when new tasks are enqueued; workers that are subscribed reset their poll interval immediately

### Fair Scheduling Across Workflows

Tasks are ordered by `priority DESC, queued_at ASC`. This means:
- Higher-priority tasks are always served first
- Among equal-priority tasks, oldest-queued tasks are served first (FIFO)
- This prevents workflow starvation: a workflow that submitted tasks earlier gets priority among equals

---

## 11. Worker Model

### Worker Lifecycle

```
Register ──► Poll ──► Claim ──► Execute ──► Report ──► Poll (loop)
    │                                                      │
    │                  Heartbeat (parallel goroutine)       │
    │◄─────────────────────────────────────────────────────►│
    │
    ▼
Shutdown ──► Drain ──► Deregister
```

### Worker Binary Architecture

```
┌─────────────────────────────────────────────────┐
│                 AEGIS WORKER                     │
│                                                  │
│  ┌──────────────┐  ┌───────────────────────┐    │
│  │ Poll Loop    │  │ Executor Pool          │    │
│  │              │  │ (max_concurrency       │    │
│  │ - HTTP GET   │  │  goroutines)           │    │
│  │   /tasks/    │  │                        │    │
│  │   claim      │  │ ┌─────────┐           │    │
│  │              │──►│ Executor │           │    │
│  │              │  │ │ goroutine│           │    │
│  │              │  │ └─────────┘           │    │
│  │              │  │ ┌─────────┐           │    │
│  │              │──►│ Executor │           │    │
│  │              │  │ │ goroutine│           │    │
│  │              │  │ └─────────┘           │    │
│  └──────────────┘  └───────────────────────┘    │
│                                                  │
│  ┌──────────────┐  ┌───────────────────────┐    │
│  │ Heartbeat    │  │ Executor Registry      │    │
│  │ Manager      │  │                        │    │
│  │              │  │ "standard" → StdExec   │    │
│  │ - Periodic   │  │ "agent"    → AgentExec │    │
│  │   heartbeat  │  │ "approval" → WaitExec  │    │
│  │ - Per active │  │                        │    │
│  │   task       │  │                        │    │
│  └──────────────┘  └───────────────────────┘    │
│                                                  │
│  ┌──────────────┐                               │
│  │ Signal       │                               │
│  │ Handler      │                               │
│  │              │                               │
│  │ SIGTERM →    │                               │
│  │ graceful     │                               │
│  │ shutdown     │                               │
│  └──────────────┘                               │
└─────────────────────────────────────────────────┘
```

### Worker-Server Communication

Workers communicate with the server exclusively via HTTP:

| Operation | Method | Endpoint | Frequency |
|---|---|---|---|
| Register | POST | `/api/v1/workers/register` | Once on startup |
| Claim task | POST | `/api/v1/tasks/claim` | 1s poll (adaptive) |
| Start task | POST | `/api/v1/tasks/:id/start` | Once per task |
| Heartbeat | POST | `/api/v1/tasks/:id/heartbeat` | Every 10s per task |
| Complete task | POST | `/api/v1/tasks/:id/complete` | Once per task |
| Fail task | POST | `/api/v1/tasks/:id/fail` | Once per task |
| Worker heartbeat | POST | `/api/v1/workers/:id/heartbeat` | Every 15s |
| Deregister | DELETE | `/api/v1/workers/:id` | Once on shutdown |

### Executor Framework

Task execution is delegated to type-specific executors:

```go
type TaskExecutor interface {
    // Execute runs the task. It receives the task payload and a context
    // that is cancelled on timeout or shutdown. It must return a result
    // or an error.
    Execute(ctx context.Context, task TaskPayload) (map[string]any, error)

    // Type returns the task type this executor handles.
    Type() TaskType
}
```

Executors are registered at worker startup:

```go
registry.Register(TaskTypeStandard, &StandardExecutor{})
registry.Register(TaskTypeAgent, &AgentExecutor{llmClient: client})
registry.Register(TaskTypeApproval, &ApprovalExecutor{serverURL: url})
```

### Graceful Shutdown

On SIGTERM:
1. Stop accepting new tasks (stop poll loop)
2. Set worker status to DRAINING via API
3. Wait for in-progress tasks to complete (with a deadline)
4. If tasks don't complete within the deadline, log a warning (the monitor will reclaim them)
5. Deregister worker
6. Exit

### Concurrency Control

Each worker has `max_concurrency` (configurable, default 5). The poll loop uses a semaphore (buffered channel) to limit concurrent task executions:

```go
sem := make(chan struct{}, maxConcurrency)
// In poll loop:
sem <- struct{}{} // blocks if at capacity
go func() {
    defer func() { <-sem }()
    executeTask(task)
}()
```

---

## 12. Reliability & Failure Handling

### Heartbeat Protocol

**Worker → Server**:
- Every 10 seconds per active task, the worker sends `POST /api/v1/tasks/:id/heartbeat`
- The request includes `lease_id` for verification
- Server response includes `cancelled` flag for cooperative cancellation

**Server → Lease Extension**:
- On valid heartbeat, the server extends `lease_expires_at` by `heartbeat_timeout_seconds`
- This is a simple UPDATE with lease_id verification:

```sql
UPDATE tasks
SET lease_expires_at = NOW() + (heartbeat_timeout_seconds || ' seconds')::INTERVAL,
    updated_at = NOW()
WHERE id = $1 AND lease_id = $2 AND status IN ('LEASED', 'RUNNING')
RETURNING id;
```

If 0 rows are updated, the lease has expired → server returns 409 → worker must stop execution.

### Heartbeat Monitor (Server-Side)

The monitor runs as a goroutine, ticking every `AEGIS_MONITOR_INTERVAL` (default 10s).

On each tick:

1. **Scan for expired leases**:
```sql
SELECT id, workflow_id, name, retry_count, max_retries, lease_version
FROM tasks
WHERE status IN ('LEASED', 'RUNNING')
  AND lease_expires_at < NOW()
FOR UPDATE SKIP LOCKED;
```

2. **For each expired task**:
   - If `retry_count < max_retries`:
     - Set status = QUEUED, clear worker_id/lease_id, increment lease_version and retry_count
     - Set `queued_at = NOW() + backoff_delay` for delayed re-queuing
   - If `retry_count >= max_retries`:
     - Set status = DEAD_LETTERED
     - Create dead-letter entry

3. **Scan for stale workers**:
```sql
UPDATE workers
SET status = 'OFFLINE'
WHERE status = 'ACTIVE'
  AND last_heartbeat_at < NOW() - INTERVAL '60 seconds';
```

### Retry with Exponential Backoff and Jitter

```go
func CalculateBackoff(attempt int, baseSeconds int) time.Duration {
    // Exponential: base * 2^attempt
    exp := math.Pow(2, float64(attempt))
    backoff := float64(baseSeconds) * exp

    // Cap at 5 minutes
    maxBackoff := 300.0
    if backoff > maxBackoff {
        backoff = maxBackoff
    }

    // Add jitter: 0 to 1 second
    jitter := rand.Float64()

    return time.Duration((backoff + jitter) * float64(time.Second))
}
```

The backoff is enforced by setting `queued_at` to a future time. The SKIP LOCKED query only considers tasks where `queued_at <= NOW()`.

### Dead-Letter Queue

When a task exhausts all retries:

1. Task status → DEAD_LETTERED
2. Create entry in `dead_letter_queue` table with:
   - Task ID, workflow ID, task name
   - Reason: "retry exhaustion" / "permanent failure" / "timeout exhaustion"
   - Last error message
   - Total attempts
   - Original payload (for debugging/replay)
3. Trigger workflow failure evaluation

Dead-lettered tasks can be manually retried via:
```
POST /api/v1/dead-letter/:id/retry
```

This resets the task to QUEUED with `retry_count = 0`.

### Idempotency Framework

Tasks can specify an `idempotency_key`. Before executing a task, the worker (or task implementation) can check:

```
GET /api/v1/idempotency/:key
```

If the key exists and has a result, the task can skip execution and return the cached result.

After successful execution, the task stores:
```
PUT /api/v1/idempotency/:key
Body: {"result": {...}, "ttl_seconds": 86400}
```

This is an opt-in mechanism — not all tasks need idempotency.

### Worker Failure Scenarios

| Scenario | Detection | Recovery |
|---|---|---|
| Worker crashes mid-execution | Heartbeat stops → lease expires | Monitor reclaims task → re-queued |
| Worker hangs (infinite loop) | Heartbeat stops → lease expires | Monitor reclaims task → re-queued |
| Worker network partition | Heartbeat fails to reach server → lease expires | Monitor reclaims → worker detects 409 on next heartbeat |
| Worker completes after lease expiry | Worker sends completion with stale lease_id | Server rejects with 409 Conflict |
| Worker process OOM-killed | Heartbeat stops → lease expires | Monitor reclaims task → re-queued |
| Docker container killed | Heartbeat stops → lease expires | Monitor reclaims task → re-queued |
| All workers die | All leases expire | Tasks accumulate in QUEUED; resume when workers restart |

### Server Failure Recovery

| Scenario | Impact | Recovery |
|---|---|---|
| Server crashes | No scheduling/monitoring | Restart server; all state in PostgreSQL; scheduler/monitor resume from DB state |
| Server restart | Brief scheduling gap | Tasks already QUEUED continue to be claimable; PENDING tasks wait for next scheduler tick |
| Database connection lost | Server cannot schedule/dispatch | Exponential reconnect backoff; health check reports unhealthy |

---

## 13. AI Agent Architecture

### Design Principle

AI agent execution is a task type, not a separate system. The same reliability guarantees (leasing, heartbeats, timeouts, retries, dead-letter) apply to agent tasks.

### Agent Task Payload

```json
{
    "type": "agent",
    "payload": {
        "system_prompt": "You are a data analysis assistant...",
        "user_prompt": "Analyze the sales data and identify top-performing regions",
        "tools": [
            {
                "name": "query_database",
                "description": "Execute a SQL query against the analytics database",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "sql": {"type": "string", "description": "The SQL query to execute"}
                    },
                    "required": ["sql"]
                }
            },
            {
                "name": "generate_chart",
                "description": "Generate a chart from data",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "data": {"type": "array"},
                        "chart_type": {"type": "string", "enum": ["bar", "line", "pie"]}
                    }
                }
            }
        ],
        "constraints": {
            "max_iterations": 10,
            "max_tokens": 4096,
            "allowed_tools": ["query_database", "generate_chart"]
        }
    },
    "timeout_seconds": 600,
    "heartbeat_timeout_seconds": 60
}
```

### Agent Executor

The `AgentExecutor` implements the `TaskExecutor` interface:

```go
type AgentExecutor struct {
    llmClient LLMClient
    tools     ToolRegistry
}

func (e *AgentExecutor) Execute(ctx context.Context, task TaskPayload) (map[string]any, error) {
    config := parseAgentConfig(task.Payload)
    messages := []Message{{Role: "system", Content: config.SystemPrompt}}
    messages = append(messages, Message{Role: "user", Content: config.UserPrompt})

    for iteration := 0; iteration < config.MaxIterations; iteration++ {
        // Check context (timeout/cancellation)
        if err := ctx.Err(); err != nil {
            return nil, fmt.Errorf("agent cancelled: %w", err)
        }

        // Call LLM
        response, err := e.llmClient.Complete(ctx, CompletionRequest{
            Messages: messages,
            Tools:    config.Tools,
        })
        if err != nil {
            return nil, fmt.Errorf("LLM call failed: %w", err)
        }

        // If LLM returns final answer (no tool calls)
        if len(response.ToolCalls) == 0 {
            return map[string]any{
                "answer":     response.Content,
                "iterations": iteration + 1,
            }, nil
        }

        // Execute tool calls
        for _, toolCall := range response.ToolCalls {
            result, err := e.tools.Execute(ctx, toolCall.Name, toolCall.Arguments)
            // ... append tool result to messages
        }
    }

    return nil, fmt.Errorf("agent exceeded max iterations (%d)", config.MaxIterations)
}
```

### LLM Client Interface

```go
type LLMClient interface {
    Complete(ctx context.Context, req CompletionRequest) (CompletionResponse, error)
}

type CompletionRequest struct {
    Messages []Message      `json:"messages"`
    Tools    []ToolDef      `json:"tools,omitempty"`
    MaxTokens int           `json:"max_tokens,omitempty"`
}

type CompletionResponse struct {
    Content   string         `json:"content"`
    ToolCalls []ToolCall     `json:"tool_calls,omitempty"`
}
```

For testing and demos, a `MockLLMClient` simulates agent behavior with deterministic tool-call sequences.

### Tool Registry

```go
type ToolFunc func(ctx context.Context, args map[string]any) (map[string]any, error)

type ToolRegistry struct {
    tools map[string]ToolFunc
}

func (r *ToolRegistry) Register(name string, fn ToolFunc)
func (r *ToolRegistry) Execute(ctx context.Context, name string, args map[string]any) (map[string]any, error)
```

Tools are sandboxed:
- Each tool call has a timeout (30s default)
- Tool names are validated against `allowed_tools` in the agent config
- All tool calls are logged for audit

### Human-in-the-Loop: Approval Tasks

Approval tasks (`type: "approval"`) are a special task type that suspends execution until a human approves:

1. Worker claims the approval task
2. Worker calls `POST /api/v1/tasks/:id/start` to indicate it's waiting
3. Worker polls `GET /api/v1/tasks/:id` periodically (every 5s) for approval status
4. Human approves via `POST /api/v1/tasks/:id/approve` (or rejects via `POST /api/v1/tasks/:id/reject`)
5. Worker detects approval and completes the task
6. Downstream DAG tasks become eligible

Approval tasks have a much longer `heartbeat_timeout_seconds` (e.g., 3600s = 1 hour) since they wait for human action.

### Agent Guardrails

| Guardrail | Implementation |
|---|---|
| Iteration limit | `max_iterations` in agent config |
| Token limit | `max_tokens` passed to LLM |
| Timeout | Standard task timeout enforcement |
| Tool allowlist | `allowed_tools` validated before execution |
| Tool call timeout | 30s per tool call (configurable) |
| Output validation | Agent result must be valid JSON |
| Audit logging | All LLM calls and tool calls logged to task attempt |

---

## 14. API Specification

### Base URL

```
http://localhost:8080/api/v1
```

### Workflow Endpoints

#### Create Workflow
```
POST /api/v1/workflows
Content-Type: application/json

Request Body: {
    "name": "string (required)",
    "description": "string",
    "priority": "integer (default 0)",
    "metadata": {},
    "tasks": [
        {
            "name": "string (required, unique within workflow)",
            "type": "standard|agent|approval (default standard)",
            "payload": {},
            "depends_on": ["task-name-1", "task-name-2"],
            "priority": "integer (default inherits workflow priority)",
            "max_retries": "integer (default 3)",
            "retry_backoff_base_seconds": "integer (default 2)",
            "timeout_seconds": "integer (default 300)",
            "heartbeat_timeout_seconds": "integer (default 30)",
            "idempotency_key": "string (optional)",
            "rate_limit_key": "string (optional)",
            "rate_limit_per_second": "integer (optional)"
        }
    ]
}

Response 201: {
    "workflow": { ... full workflow object ... },
    "tasks": [ ... task objects with generated IDs ... ]
}

Errors:
    400: Invalid request (missing fields, invalid types)
    400: DAG validation failed (cycle detected, unknown dependency)
    409: Duplicate idempotency key
```

#### List Workflows
```
GET /api/v1/workflows?status=RUNNING&limit=20&offset=0

Response 200: {
    "workflows": [...],
    "total": 42
}
```

#### Get Workflow
```
GET /api/v1/workflows/:id

Response 200: {
    "workflow": { ... },
    "tasks": [ ... ],
    "stats": {
        "total_tasks": 10,
        "pending": 2,
        "queued": 1,
        "running": 3,
        "succeeded": 4,
        "failed": 0,
        "dead_lettered": 0
    }
}
```

#### Start Workflow
```
POST /api/v1/workflows/:id/start

Response 200: { "workflow": { ... status: "RUNNING" ... } }

Errors:
    404: Workflow not found
    409: Workflow not in CREATED status
```

#### Cancel Workflow
```
POST /api/v1/workflows/:id/cancel

Response 200: { "workflow": { ... status: "CANCELLED" ... } }
```

#### Get Workflow DAG
```
GET /api/v1/workflows/:id/graph

Response 200: {
    "nodes": [
        {"id": "uuid", "name": "task-name", "status": "SUCCEEDED"}
    ],
    "edges": [
        {"from": "uuid-a", "to": "uuid-b"}
    ]
}
```

### Task Endpoints (Worker Communication)

#### Claim Task
```
POST /api/v1/tasks/claim
Content-Type: application/json

Request Body: {
    "worker_id": "uuid (required)",
    "task_types": ["standard", "agent"]  // optional filter
}

Response 200: { "task": { ... full task object including lease_id ... } }
Response 204: No task available
```

#### Start Task
```
POST /api/v1/tasks/:id/start
Content-Type: application/json

Request Body: { "lease_id": "uuid (required)" }

Response 200: { "task": { ... status: "RUNNING" ... } }
Errors:
    409: Lease expired or invalid
```

#### Task Heartbeat
```
POST /api/v1/tasks/:id/heartbeat
Content-Type: application/json

Request Body: { "lease_id": "uuid (required)" }

Response 200: {
    "lease_extended_until": "2025-01-01T00:00:30Z",
    "cancelled": false
}
Errors:
    409: Lease expired or invalid
```

#### Complete Task
```
POST /api/v1/tasks/:id/complete
Content-Type: application/json

Request Body: {
    "lease_id": "uuid (required)",
    "result": {}
}

Response 200: { "task": { ... status: "SUCCEEDED" ... } }
Errors:
    409: Lease expired or invalid (stale completion)
```

#### Fail Task
```
POST /api/v1/tasks/:id/fail
Content-Type: application/json

Request Body: {
    "lease_id": "uuid (required)",
    "error_message": "string"
}

Response 200: { "task": { ... status: "FAILED" or "QUEUED" (retry) or "DEAD_LETTERED" ... } }
Errors:
    409: Lease expired or invalid
```

### Worker Endpoints

#### Register Worker
```
POST /api/v1/workers/register
Content-Type: application/json

Request Body: {
    "name": "worker-1",
    "capabilities": ["standard", "agent"],
    "max_concurrency": 5,
    "metadata": {"host": "container-abc"}
}

Response 201: { "worker": { ... with generated ID ... } }
```

#### Worker Heartbeat
```
POST /api/v1/workers/:id/heartbeat

Response 200: { "status": "ok" }
```

#### Deregister Worker
```
DELETE /api/v1/workers/:id

Response 204: No content
```

### Dead-Letter Endpoints

#### List Dead-Lettered Tasks
```
GET /api/v1/dead-letter?workflow_id=uuid&limit=20

Response 200: {
    "entries": [...],
    "total": 5
}
```

#### Retry Dead-Lettered Task
```
POST /api/v1/dead-letter/:id/retry

Response 200: { "task": { ... status: "QUEUED", retry_count: 0 ... } }
```

### Approval Endpoints

#### Approve Task
```
POST /api/v1/tasks/:id/approve
Content-Type: application/json

Request Body: { "approved_by": "user@example.com" }

Response 200: { "task": { ... } }
```

#### Reject Task
```
POST /api/v1/tasks/:id/reject
Content-Type: application/json

Request Body: {
    "rejected_by": "user@example.com",
    "reason": "Does not meet criteria"
}

Response 200: { "task": { ... status: "FAILED" ... } }
```

### Health & Metrics Endpoints

```
GET /api/v1/health          → 200 { "status": "healthy", "uptime": "..." }
GET /api/v1/health/ready    → 200 { "postgres": "ok", "redis": "ok" }
GET /metrics                → Prometheus metrics (text format)
```

### Dashboard Endpoints

```
GET /dashboard                  → HTML dashboard page
GET /api/v1/dashboard/stats     → { workflow counts, task counts, queue depth, worker count }
GET /api/v1/dashboard/workers   → [ worker list with health ]
GET /api/v1/dashboard/queue     → { depth, by_priority, by_type }
GET /api/v1/dashboard/timeline  → [ recent task completions/failures ]
```

### Standard Error Response

```json
{
    "error": {
        "code": "LEASE_EXPIRED",
        "message": "The task lease has expired. Another worker may have claimed this task.",
        "details": {}
    }
}
```

Error codes: `VALIDATION_ERROR`, `NOT_FOUND`, `CONFLICT`, `LEASE_EXPIRED`, `DAG_CYCLE`, `INTERNAL_ERROR`

---

## 15. Security Model

### Scope

Security is scoped to prevent accidental misuse, not malicious actors (no authentication/RBAC).

### Protections Implemented

| Protection | Implementation |
|---|---|
| Lease verification | All task state transitions require valid `lease_id` |
| SQL injection | Parameterized queries via pgx (no string concatenation) |
| Input validation | Request body validation with size limits |
| Request size limits | 1MB max request body |
| Timeout enforcement | Context-based timeouts on all operations |
| Agent tool allowlist | Agent tasks can only call declared tools |
| Agent iteration limits | Max iterations prevent runaway agents |
| Panic recovery | HTTP middleware recovers panics and returns 500 |
| Graceful shutdown | SIGTERM handling prevents data corruption |

### Trust Assumptions

- Workers are semi-trusted (can fail but don't intentionally corrupt state)
- PostgreSQL is trusted (single source of truth)
- Redis is untrusted for durability (used only for ephemeral data)
- LLM API responses are untrusted (validated by agent executor)
- All state-mutating operations go through the store layer (no direct DB access from handlers)

---

## 16. Observability

### Prometheus Metrics

| Metric | Type | Labels | Description |
|---|---|---|---|
| `aegis_workflows_total` | Counter | `status` | Total workflows by status |
| `aegis_tasks_total` | Counter | `status`, `type` | Total tasks by status and type |
| `aegis_tasks_queue_depth` | Gauge | `priority` | Current number of QUEUED tasks |
| `aegis_task_claim_duration_seconds` | Histogram | — | Time to claim a task (SKIP LOCKED) |
| `aegis_task_execution_duration_seconds` | Histogram | `type`, `status` | Task execution duration |
| `aegis_task_scheduling_duration_seconds` | Histogram | — | Time from PENDING to QUEUED |
| `aegis_heartbeat_renewals_total` | Counter | — | Successful heartbeat renewals |
| `aegis_lease_expirations_total` | Counter | — | Tasks reclaimed due to lease expiry |
| `aegis_retries_total` | Counter | — | Total retry enqueue operations |
| `aegis_dead_letter_total` | Counter | — | Tasks moved to dead-letter queue |
| `aegis_workers_active` | Gauge | — | Currently active workers |
| `aegis_rate_limit_rejections_total` | Counter | `key` | Rate limit rejections |
| `aegis_api_request_duration_seconds` | Histogram | `method`, `path`, `status` | API request latency |
| `aegis_scheduler_tick_duration_seconds` | Histogram | — | Scheduler evaluation duration |
| `aegis_monitor_tick_duration_seconds` | Histogram | — | Monitor scan duration |
| `aegis_agent_iterations_total` | Counter | — | Agent LLM iterations |
| `aegis_agent_tool_calls_total` | Counter | `tool` | Agent tool calls by tool name |

### Structured Logging

All logging uses Go's `slog` with JSON output:

```json
{
    "time": "2025-01-01T00:00:00.000Z",
    "level": "INFO",
    "msg": "task claimed",
    "task_id": "abc-123",
    "workflow_id": "def-456",
    "worker_id": "ghi-789",
    "lease_id": "jkl-012",
    "component": "dispatcher"
}
```

Key log events:
- Task state transitions (all)
- Lease expirations and reclaims
- Worker registration/deregistration
- Heartbeat failures
- Dead-letter events
- Agent tool calls
- Scheduler/monitor tick metrics
- Error conditions

### Health Checks

```
GET /api/v1/health       → Basic liveness (server is running)
GET /api/v1/health/ready → Dependency readiness:
    - PostgreSQL: SELECT 1
    - Redis: PING
    Returns 503 if any dependency is unhealthy
```

### Web Dashboard

The dashboard is a single-page web application served by the AEGIS server. It displays:

1. **Overview Panel**: Workflow counts by status, total tasks, queue depth
2. **Worker Health Panel**: Worker list with status, last heartbeat, active tasks
3. **Queue Depth Chart**: Real-time queue depth over time (Chart.js line chart)
4. **Task Status Distribution**: Pie chart of task statuses
5. **Recent Activity**: Timeline of recent task completions, failures, dead-letters
6. **Workflow Detail View**: Click into a workflow to see DAG visualization and task states

The dashboard auto-refreshes every 5 seconds via polling.

---

## 17. Configuration

All configuration is via environment variables (12-factor app):

### Server Configuration

| Variable | Default | Description |
|---|---|---|
| `AEGIS_SERVER_PORT` | `8080` | HTTP server port |
| `AEGIS_DB_URL` | `postgres://aegis:aegis@localhost:5432/aegis?sslmode=disable` | PostgreSQL connection string |
| `AEGIS_DB_MAX_CONNS` | `25` | Max database connections |
| `AEGIS_REDIS_URL` | `redis://localhost:6379/0` | Redis connection string |
| `AEGIS_SCHEDULER_INTERVAL` | `5s` | Scheduler tick interval |
| `AEGIS_MONITOR_INTERVAL` | `10s` | Heartbeat monitor tick interval |
| `AEGIS_WORKER_OFFLINE_THRESHOLD` | `60s` | Time before marking worker offline |
| `AEGIS_LOG_LEVEL` | `info` | Log level (debug, info, warn, error) |
| `AEGIS_LOG_FORMAT` | `json` | Log format (json, text) |

### Worker Configuration

| Variable | Default | Description |
|---|---|---|
| `AEGIS_SERVER_URL` | `http://localhost:8080` | AEGIS server URL |
| `AEGIS_WORKER_NAME` | `worker-{hostname}` | Worker name |
| `AEGIS_WORKER_MAX_CONCURRENCY` | `5` | Max concurrent tasks |
| `AEGIS_WORKER_POLL_INTERVAL` | `1s` | Task poll interval |
| `AEGIS_WORKER_HEARTBEAT_INTERVAL` | `10s` | Task heartbeat interval |
| `AEGIS_WORKER_TASK_TYPES` | `standard,agent,approval` | Accepted task types |
| `AEGIS_WORKER_SHUTDOWN_TIMEOUT` | `30s` | Graceful shutdown deadline |

### AI Agent Configuration

| Variable | Default | Description |
|---|---|---|
| `AEGIS_LLM_PROVIDER` | `mock` | LLM provider (mock, openai) |
| `AEGIS_LLM_API_KEY` | `` | LLM API key |
| `AEGIS_LLM_MODEL` | `gpt-4` | LLM model name |
| `AEGIS_LLM_MAX_TOKENS` | `4096` | Default max tokens |
| `AEGIS_AGENT_TOOL_TIMEOUT` | `30s` | Per-tool-call timeout |

---

## 18. Deployment

### Docker Compose

```yaml
version: '3.8'

services:
  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: aegis
      POSTGRES_PASSWORD: aegis
      POSTGRES_DB: aegis
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U aegis"]
      interval: 5s
      timeout: 5s
      retries: 5

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 5s
      retries: 5

  server:
    build:
      context: .
      dockerfile: deployments/docker/Dockerfile.server
    ports:
      - "8080:8080"
    environment:
      AEGIS_DB_URL: postgres://aegis:aegis@postgres:5432/aegis?sslmode=disable
      AEGIS_REDIS_URL: redis://redis:6379/0
      AEGIS_LOG_LEVEL: info
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy

  worker-1:
    build:
      context: .
      dockerfile: deployments/docker/Dockerfile.worker
    environment:
      AEGIS_SERVER_URL: http://server:8080
      AEGIS_WORKER_NAME: worker-1
      AEGIS_WORKER_MAX_CONCURRENCY: 5
    depends_on:
      - server

  worker-2:
    build:
      context: .
      dockerfile: deployments/docker/Dockerfile.worker
    environment:
      AEGIS_SERVER_URL: http://server:8080
      AEGIS_WORKER_NAME: worker-2
      AEGIS_WORKER_MAX_CONCURRENCY: 5
    depends_on:
      - server

  worker-3:
    build:
      context: .
      dockerfile: deployments/docker/Dockerfile.worker
    environment:
      AEGIS_SERVER_URL: http://server:8080
      AEGIS_WORKER_NAME: worker-3
      AEGIS_WORKER_MAX_CONCURRENCY: 5
    depends_on:
      - server

volumes:
  postgres_data:
```

### Dockerfiles

**Server** (multi-stage build):
```dockerfile
FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o aegis-server ./cmd/server

FROM alpine:3.19
RUN apk --no-cache add ca-certificates
COPY --from=builder /app/aegis-server /usr/local/bin/
EXPOSE 8080
ENTRYPOINT ["aegis-server"]
```

**Worker** (similar multi-stage):
```dockerfile
FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o aegis-worker ./cmd/worker

FROM alpine:3.19
RUN apk --no-cache add ca-certificates
COPY --from=builder /app/aegis-worker /usr/local/bin/
ENTRYPOINT ["aegis-worker"]
```

### Makefile Targets

```makefile
.PHONY: build run test lint migrate demo chaos

build:              # Build server + worker binaries
run:                # docker-compose up --build
stop:               # docker-compose down
test:               # Run unit tests
test-integration:   # Run integration tests (requires Docker)
test-chaos:         # Run chaos tests
benchmark:          # Run performance benchmarks
lint:               # Run golangci-lint
migrate-up:         # Run database migrations
migrate-down:       # Rollback last migration
demo:               # Submit demo workflows
chaos-kill-worker:  # Kill a random worker container
```

---

## 19. Performance & Benchmarking

### Benchmark Methodology

We do not claim performance numbers. Instead, we define reproducible benchmarks:

#### Throughput Benchmark
- Submit N workflows with M tasks each (no dependencies)
- Measure: tasks completed per second across W workers
- Variables: N={100, 1000}, M={10, 50}, W={1, 3, 5}
- Task execution: sleep 100ms (simulated work)

#### Scheduling Latency Benchmark
- Measure time from workflow.start() to first task QUEUED
- Measure time from task QUEUED to task LEASED (claim latency)
- Report: p50, p95, p99

#### Recovery Time Benchmark
- Start workflow with 100 tasks, 3 workers
- Kill 1 worker after 30 tasks complete
- Measure: time from worker death to task re-queue (= heartbeat_timeout)
- Measure: total workflow completion time with and without failure

#### Queue Depth Under Load
- Submit tasks faster than workers can process
- Measure: queue depth growth, worker utilization, memory usage

#### SKIP LOCKED Contention
- Run 10 workers all polling simultaneously
- Measure: claim success rate, claim latency under contention

### Benchmark Implementation

Benchmarks are Go test benchmarks in `tests/benchmark/`:

```go
func BenchmarkTaskThroughput(b *testing.B) { ... }
func BenchmarkClaimLatency(b *testing.B) { ... }
func BenchmarkSchedulerTick(b *testing.B) { ... }
```

Plus shell scripts in `scripts/benchmark.sh` for end-to-end Docker-based benchmarks.

---

## 20. Architectural Decision Records

### ADR-001: PostgreSQL as Single Source of Truth

**Decision**: All persistent state lives in PostgreSQL. No component maintains authoritative state outside the database.

**Rationale**: Simplifies failure recovery — any process can restart and reconstruct its state from the database. Eliminates split-brain scenarios between in-memory state and persistent state.

**Consequence**: Higher database load (every state transition is a DB write). Acceptable at our scale.

### ADR-002: Lease-Based Ownership (not lock-based)

**Decision**: Workers hold time-limited leases on tasks, not indefinite locks.

**Rationale**: Locks require explicit release; crashed workers can't release locks. Leases expire automatically, enabling recovery without coordination.

**Consequence**: Workers must heartbeat to maintain leases. Stale completions are possible (mitigated by lease_version checks).

### ADR-003: Workers Are Stateless

**Decision**: Workers maintain no persistent state. All execution context comes from the task payload and API responses.

**Rationale**: Enables horizontal scaling — any worker can execute any task. Simplifies failure recovery — crashed workers leave no orphaned state.

**Consequence**: Task payloads must be self-contained. Large data should be referenced by URL, not embedded.

### ADR-004: At-Least-Once Delivery (not exactly-once)

**Decision**: The system guarantees at-least-once task execution. Exactly-once side effects are the task implementor's responsibility.

**Rationale**: True exactly-once delivery is impossible in distributed systems without application-level cooperation. Claiming otherwise would be dishonest. Providing idempotency keys gives implementors the tools to achieve effectively-once behavior.

**Consequence**: All task implementations should be idempotent or use idempotency keys.

### ADR-005: No Kafka

**Decision**: Use PostgreSQL SKIP LOCKED instead of Kafka for task queuing.

**Rationale**: Kafka adds operational complexity (topics, partitions, consumer groups, offset management) that is unnecessary for our workload. SKIP LOCKED provides exactly the semantics we need: atomic, priority-ordered, contention-free task claiming within the same transaction as state updates.

**Consequence**: Throughput ceiling is lower than Kafka (~10K tasks/sec vs ~1M msgs/sec). Acceptable for our use case.

### ADR-006: No Event Sourcing

**Decision**: Use mutable state with audit logging instead of event sourcing.

**Rationale**: Event sourcing adds significant complexity (event stores, projections, eventual consistency) without proportional benefit for this system. Direct state mutation with task attempt records provides sufficient auditability.

**Consequence**: Cannot replay events to reconstruct historical state. Task attempt history provides adequate debugging information.

### ADR-007: Redis Failure is Non-Fatal

**Decision**: If Redis is unavailable, the system operates without rate limiting (fail-open).

**Rationale**: Rate limiting is a performance optimization, not a correctness requirement. System correctness must not depend on Redis availability.

**Consequence**: Under Redis failure, tasks may be dispatched without rate limiting. This is acceptable and self-heals when Redis recovers.

---

## 21. Major Failure Scenarios

### Scenario 1: Worker Crashes During Task Execution

```
Timeline:
T=0s   Worker-1 claims Task-A (lease_expires_at = T+30s)
T=5s   Worker-1 sends heartbeat (lease extended to T+35s)
T=12s  Worker-1 process crashes (OOM, kill -9, Docker kill)
T=35s  Heartbeat monitor detects: lease_expires_at < NOW()
T=35s  Monitor sets Task-A status = QUEUED, clears worker_id, increments lease_version
T=36s  Worker-2 claims Task-A (new lease, new lease_id)
T=40s  Worker-2 completes Task-A successfully

Impact: ~23s delay (heartbeat_timeout), no data loss, no duplicate execution
```

### Scenario 2: Stale Worker Completes After Lease Expiry

```
Timeline:
T=0s   Worker-1 claims Task-A (lease_id = X, lease_version = 1)
T=30s  Lease expires (Worker-1 is slow, not crashed)
T=30s  Monitor reclaims: status = QUEUED, lease_version = 2
T=31s  Worker-2 claims Task-A (lease_id = Y, lease_version = 3)
T=35s  Worker-1 finishes! Calls POST /tasks/:id/complete with lease_id = X
T=35s  Server checks: tasks.lease_id = X? No (it's Y now). Returns 409 Conflict.
T=35s  Worker-1 logs the rejection and discards the result
T=40s  Worker-2 completes Task-A with lease_id = Y. Accepted.

Impact: Wasted work on Worker-1, but no state corruption
```

### Scenario 3: All Workers Die

```
Timeline:
T=0s   Workflow with 20 tasks starts. 5 tasks are RUNNING across 3 workers.
T=5s   All 3 worker containers are killed simultaneously.
T=35s  Monitor detects 5 expired leases.
T=35s  All 5 tasks reclaimed: status = QUEUED.
T=35s  15 PENDING tasks remain in DAG.
...    Tasks accumulate in QUEUED with no workers to claim them.
T=60s  New workers start (docker-compose scale or manual restart).
T=61s  Workers claim tasks and resume execution.

Impact: Workflow execution stalls until workers restart. No data loss.
         All state is preserved in PostgreSQL.
```

### Scenario 4: Server Crashes Mid-Scheduling

```
Timeline:
T=0s   Scheduler evaluates Workflow-1. Finds 3 ready tasks.
T=0s   Server crashes mid-transaction (e.g., after enqueuing 1 of 3 tasks).
T=0s   PostgreSQL rolls back the incomplete transaction. Zero tasks were enqueued.
T=5s   Server restarts. Scheduler resumes from DB state.
T=10s  Scheduler evaluates Workflow-1 again. Finds 3 ready tasks. Enqueues all 3.

Impact: 10-second scheduling delay. No inconsistency (transaction rollback).
```

### Scenario 5: Database Connection Loss

```
Timeline:
T=0s   Server loses PostgreSQL connection (network issue).
T=0s   All API requests return 503. Health check returns unhealthy.
T=0s   Workers' claim requests fail (server returns error). Workers back off.
T=0s   In-progress tasks continue (workers have the task payload already).
T=0s   Heartbeat requests from workers fail. Workers log warnings but continue.
T=30s  Worker leases begin to expire (no heartbeat renewal).
T=45s  PostgreSQL recovers. Server reconnects (pgx auto-reconnect).
T=45s  Health check returns healthy. API resumes.
T=50s  Monitor scans for expired leases and reclaims them.
T=51s  Workers resume claiming and heartbeating.

Impact: Tasks in progress may be re-executed (lease expiry during outage).
        Idempotency keys prevent duplicate side effects.
```

### Scenario 6: Network Partition Between Worker and Server

```
Timeline:
T=0s   Worker-1 is executing Task-A. Network to server is partitioned.
T=10s  Worker-1's heartbeat fails. Worker logs warning, continues executing.
T=20s  Worker-1's heartbeat fails again. Worker continues.
T=30s  Server-side: Task-A lease expires. Monitor reclaims: QUEUED.
T=31s  Worker-2 claims Task-A. New lease_id.
T=35s  Network heals. Worker-1 sends heartbeat with old lease_id.
T=35s  Server returns 409. Worker-1 detects lease loss, aborts execution.
T=40s  Worker-2 completes Task-A.

Impact: Task-A is executed once (Worker-2). Worker-1's partial work is discarded.
        If Worker-1 had completed before the partition healed, its stale completion
        would also be rejected (409).
```

---

## 22. System Guarantees Summary

| Property | Guarantee | Mechanism |
|---|---|---|
| **Task execution** | At-least-once | Lease expiry + re-queuing |
| **Task ownership** | Single owner at any time | SELECT FOR UPDATE SKIP LOCKED |
| **State durability** | Survives any process crash | PostgreSQL WAL |
| **Stale completion** | Rejected | lease_id verification |
| **DAG ordering** | Respected | Scheduler evaluates dependencies |
| **Retry exhaustion** | Handled | Dead-letter queue |
| **Worker crash** | Auto-recovered | Heartbeat monitor + lease expiry |
| **Server crash** | Auto-recovered | Stateless server; state in PostgreSQL |
| **Duplicate execution** | Detectable | Idempotency key framework |
| **Rate limiting** | Best-effort | Redis token bucket (fail-open on Redis loss) |
| **Cancellation** | Cooperative | Flag in heartbeat response |
| **Timeout enforcement** | Guaranteed | Monitor checks execution start time |

---

*End of AEGIS Project Blueprint*
