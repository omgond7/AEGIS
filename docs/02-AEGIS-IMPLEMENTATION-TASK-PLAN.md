# AEGIS — Implementation Task Plan

## Authoritative Implementation Plan for Coding Agents — Polyglot Architecture

**Version**: 2.0 — Polyglot (Java 21 + Spring Boot 3 Server | Go 1.22+ Workers)  
**Status**: Authoritative Task Plan  
**Reference**: [01-AEGIS-PROJECT-BLUEPRINT.md](file:///Users/omgond/Projects/AGIS/docs/01-AEGIS-PROJECT-BLUEPRINT.md)  
**Antigravity Task List**: [03-AEGIS-ANTIGRAVITY-TASK-LIST.md](file:///Users/omgond/Projects/AGIS/docs/03-AEGIS-ANTIGRAVITY-TASK-LIST.md)

---

## Usage

```text
Open repository
↓
Read 01-AEGIS-PROJECT-BLUEPRINT.md (architecture)
↓
Read this task plan
↓
Tell coding agent: "Implement TASK-001"
↓
Agent reads task definition
↓
Agent implements the task
↓
Agent runs verification
↓
Acceptance criteria checked
↓
Move to next task
```

---

## Table of Contents

- [Phase Map](#phase-map)
- [Dependency Graph](#dependency-graph)
- [Phase 1: Foundation & Data Layer](#phase-1-foundation--data-layer)
- [Phase 2: API Server & Core Handlers](#phase-2-api-server--core-handlers)
- [Phase 3: Task Queue & Dispatcher](#phase-3-task-queue--dispatcher)
- [Phase 4: Worker Framework & Leasing](#phase-4-worker-framework--leasing)
- [Phase 5: Heartbeat Monitor & Lease Recovery](#phase-5-heartbeat-monitor--lease-recovery)
- [Phase 6: DAG & Workflow Orchestration](#phase-6-dag--workflow-orchestration)
- [Phase 7: Reliability & Fault Tolerance](#phase-7-reliability--fault-tolerance)
- [Phase 8: Rate Limiting & Redis Integration](#phase-8-rate-limiting--redis-integration)
- [Phase 9: Observability & Dashboard](#phase-9-observability--dashboard)
- [Phase 10: AI Agent Execution](#phase-10-ai-agent-execution)
- [Phase 11: Chaos Engineering, Benchmarks & Polish](#phase-11-chaos-engineering-benchmarks--polish)

---

## Architecture Note — Polyglot Split

| Component | Language | Location |
|---|---|---|
| Core Engine (API, Scheduler, Monitor) | **Java 21 + Spring Boot 3** | `aegis-server/` |
| Worker Fleet (Task Execution, AI Agents) | **Go 1.22+** | `aegis-worker/` |
| CLI Client | **Go 1.22+** | `aegis-cli/` |
| Database | PostgreSQL 16 | Docker Compose |
| Cache / Rate Limiter | Redis 7 | Docker Compose |

**Why polyglot**: The server uses Java 21 + Spring Boot 3 with Project Loom (Virtual Threads) for enterprise JD alignment and massive concurrency without reactive complexity. The workers use Go for lightweight, efficient task execution with goroutines, compiling to ~10MB static binaries ideal for scaling.

Workers communicate with the server exclusively via REST API — they never access the database directly. The contract between them is the JSON HTTP API.

---

## Phase Map

| Phase | Name | Tasks | Focus | Language |
|---|---|---|---|---|
| 1 | Foundation & Data Layer | TASK-001 to TASK-009 | Project setup, DB, models, store layer | Java + Go + SQL |
| 2 | API Server & Core Handlers | TASK-010 to TASK-016 | HTTP server, CRUD endpoints, validation | Java (Spring Boot) |
| 3 | Task Queue & Dispatcher | TASK-017 to TASK-020 | SKIP LOCKED queue, claiming, priority | Java (Spring Boot) |
| 4 | Worker Framework & Leasing | TASK-021 to TASK-028 | Worker binary, heartbeat, executor, shutdown | **Go** |
| 5 | Heartbeat Monitor & Lease Recovery | TASK-029 to TASK-033 | Server-side monitoring, lease reclaim | Java (Spring Boot) |
| 6 | DAG & Workflow Orchestration | TASK-034 to TASK-040 | DAG validation, scheduling, workflow lifecycle | Java (Spring Boot) |
| 7 | Reliability & Fault Tolerance | TASK-041 to TASK-047 | Retries, timeouts, dead-letter, idempotency | Java (Spring Boot) |
| 8 | Rate Limiting & Redis Integration | TASK-048 to TASK-052 | Redis client, token bucket, rate-limited dispatch | Java (Spring Boot) |
| 9 | Observability & Dashboard | TASK-053 to TASK-059 | Metrics, health, web dashboard, logging | Java + HTML/JS |
| 10 | AI Agent Execution | TASK-060 to TASK-066 | Agent executor, tool framework, guardrails | **Go** |
| 11 | Chaos Engineering, Benchmarks & Polish | TASK-067 to TASK-074 | Fault injection, demos, benchmarks, README | Shell + Go |

**Total Tasks**: 74

---

## Dependency Graph

```
TASK-001 ──► TASK-002 ──► TASK-003 ──► TASK-005
TASK-001 ──► TASK-004
TASK-004 + TASK-005 ──► TASK-006, TASK-007, TASK-008
TASK-001 ──► TASK-009

TASK-006 + TASK-007 + TASK-008 + TASK-009 ──► TASK-010
TASK-010 ──► TASK-011 ──► TASK-013 ──► TASK-015
TASK-010 ──► TASK-012
TASK-011 + TASK-012 ──► TASK-014
TASK-014 + TASK-015 ──► TASK-016

TASK-007 + TASK-010 ──► TASK-017
TASK-017 ──► TASK-018
TASK-017 ──► TASK-019
TASK-018 + TASK-019 ──► TASK-020

TASK-010 + TASK-012 ──► TASK-021
TASK-021 ──► TASK-022 ──► TASK-023 ──► TASK-025
TASK-021 ──► TASK-024
TASK-025 ──► TASK-026
TASK-021 ──► TASK-027
TASK-023 + TASK-025 + TASK-027 ──► TASK-028

TASK-007 + TASK-008 + TASK-010 ──► TASK-029
TASK-029 ──► TASK-030
TASK-030 ──► TASK-031
TASK-029 ──► TASK-032
TASK-030 + TASK-031 + TASK-032 ──► TASK-033

TASK-004 ──► TASK-034
TASK-034 + TASK-007 ──► TASK-035
TASK-035 ──► TASK-036
TASK-035 ──► TASK-037
TASK-036 + TASK-037 ──► TASK-038
TASK-038 ──► TASK-039
TASK-038 + TASK-039 ──► TASK-040

TASK-018 + TASK-029 ──► TASK-041
TASK-029 ──► TASK-042
TASK-007 ──► TASK-043
TASK-043 + TASK-041 ──► TASK-044
TASK-007 ──► TASK-045
TASK-041 + TASK-042 + TASK-044 + TASK-045 ──► TASK-046
TASK-046 ──► TASK-047

TASK-009 ──► TASK-048
TASK-048 ──► TASK-049
TASK-049 + TASK-017 ──► TASK-050
TASK-050 ──► TASK-051
TASK-050 + TASK-051 ──► TASK-052

TASK-010 ──► TASK-053
TASK-053 ──► TASK-054
TASK-053 ──► TASK-055
TASK-055 ──► TASK-056
TASK-053 ──► TASK-057
TASK-054 + TASK-056 + TASK-057 ──► TASK-058
TASK-058 ──► TASK-059

TASK-004 ──► TASK-060
TASK-060 + TASK-025 ──► TASK-061
TASK-061 ──► TASK-062
TASK-061 ──► TASK-063
TASK-062 + TASK-063 ──► TASK-064
TASK-064 ──► TASK-065
TASK-065 ──► TASK-066

TASK-028 + TASK-033 + TASK-040 ──► TASK-067
TASK-067 ──► TASK-068
TASK-067 ──► TASK-069
TASK-040 + TASK-047 ──► TASK-070
TASK-047 + TASK-052 + TASK-059 + TASK-066 ──► TASK-071
TASK-071 ──► TASK-072
TASK-072 ──► TASK-073
TASK-073 ──► TASK-074
```

### Parallelizable Work

| After completing... | These tasks can run in parallel |
|---|---|
| TASK-005 (schema) + TASK-004 (models) | TASK-006, TASK-007, TASK-008 |
| TASK-010 (HTTP server) | TASK-011, TASK-012 |
| TASK-017 (SKIP LOCKED) | TASK-018, TASK-019 |
| TASK-021 (worker scaffold) | TASK-022, TASK-024, TASK-027 |
| TASK-029 (monitor service) | TASK-030, TASK-032 |
| TASK-035 (dependency resolution) | TASK-036, TASK-037 |
| TASK-053 (metrics) | TASK-054, TASK-055, TASK-057 |
| TASK-061 (agent executor) | TASK-062, TASK-063 |

---

## Phase 1: Foundation & Data Layer

### Phase 1 Exit Gate

**Required completed tasks**: TASK-001 through TASK-009

**Integration check**:
- `cd aegis-server && ./mvnw clean compile` succeeds (Java server)
- `cd aegis-worker && go build ./...` succeeds (Go worker)
- `cd aegis-server && ./mvnw test` passes (model + repository tests)
- `cd aegis-worker && go test ./...` passes (worker model tests)
- Docker Compose starts PostgreSQL and Redis successfully
- Flyway migrations run on server startup
- Repository layer can CRUD workflows, tasks, workers, attempts, and dead-letter entries

---

### TASK-001: Project Scaffolding & Polyglot Monorepo

**Title**: Initialize polyglot monorepo with Java server module, Go worker module, and build tooling

**Objective**: Create the project skeleton with all directories, Maven project for server, Go module for worker, and a top-level Makefile.

**Why**: Every subsequent task depends on the project structure existing. The directory layout must match the architecture document exactly — `aegis-server/` for Java, `aegis-worker/` for Go.

**Prerequisites**: None

**Scope**:
- Create all directories from the polyglot repository structure in the blueprint
- Initialize Maven project for `aegis-server/` with Spring Boot parent
- Initialize Go module for `aegis-worker/`
- Initialize Go module for `aegis-cli/`
- Create `Makefile` with polyglot build, test, and Docker targets
- Create `.gitignore` covering both Java and Go artifacts

**Files / modules affected**:
- `aegis-server/pom.xml`
- `aegis-server/src/main/java/com/aegis/AegisServerApplication.java`
- `aegis-worker/go.mod`
- `aegis-worker/cmd/worker/main.go`
- `aegis-cli/go.mod`
- `aegis-cli/cmd/cli/main.go`
- `Makefile`
- `.gitignore`
- All source directories (create with placeholder files)

**Implementation procedure**:

1. Create the top-level directory structure:
   ```
   aegis-server/
   aegis-worker/
   aegis-cli/
   deployments/docker/
   scripts/
   docs/          (already exists)
   ```

2. Create `aegis-server/pom.xml`:
   ```xml
   <?xml version="1.0" encoding="UTF-8"?>
   <project xmlns="http://maven.apache.org/POM/4.0.0"
            xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
            xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
       <modelVersion>4.0.0</modelVersion>

       <parent>
           <groupId>org.springframework.boot</groupId>
           <artifactId>spring-boot-starter-parent</artifactId>
           <version>3.3.5</version>
           <relativePath/>
       </parent>

       <groupId>com.aegis</groupId>
       <artifactId>aegis-server</artifactId>
       <version>1.0.0-SNAPSHOT</version>
       <name>AEGIS Server</name>
       <description>Distributed Workflow and Agent Execution Engine — Core Server</description>

       <properties>
           <java.version>21</java.version>
       </properties>

       <dependencies>
           <!-- Web -->
           <dependency>
               <groupId>org.springframework.boot</groupId>
               <artifactId>spring-boot-starter-web</artifactId>
           </dependency>

           <!-- Database -->
           <dependency>
               <groupId>org.springframework.boot</groupId>
               <artifactId>spring-boot-starter-data-jdbc</artifactId>
           </dependency>
           <dependency>
               <groupId>org.postgresql</groupId>
               <artifactId>postgresql</artifactId>
               <scope>runtime</scope>
           </dependency>
           <dependency>
               <groupId>org.flywaydb</groupId>
               <artifactId>flyway-core</artifactId>
           </dependency>
           <dependency>
               <groupId>org.flywaydb</groupId>
               <artifactId>flyway-database-postgresql</artifactId>
           </dependency>

           <!-- Redis -->
           <dependency>
               <groupId>org.springframework.boot</groupId>
               <artifactId>spring-boot-starter-data-redis</artifactId>
           </dependency>

           <!-- Observability -->
           <dependency>
               <groupId>org.springframework.boot</groupId>
               <artifactId>spring-boot-starter-actuator</artifactId>
           </dependency>
           <dependency>
               <groupId>io.micrometer</groupId>
               <artifactId>micrometer-registry-prometheus</artifactId>
           </dependency>

           <!-- JSON -->
           <dependency>
               <groupId>com.fasterxml.jackson.core</groupId>
               <artifactId>jackson-databind</artifactId>
           </dependency>
           <dependency>
               <groupId>com.fasterxml.jackson.datatype</groupId>
               <artifactId>jackson-datatype-jsr310</artifactId>
           </dependency>

           <!-- Lombok -->
           <dependency>
               <groupId>org.projectlombok</groupId>
               <artifactId>lombok</artifactId>
               <scope>provided</scope>
           </dependency>

           <!-- Validation -->
           <dependency>
               <groupId>org.springframework.boot</groupId>
               <artifactId>spring-boot-starter-validation</artifactId>
           </dependency>

           <!-- Test -->
           <dependency>
               <groupId>org.springframework.boot</groupId>
               <artifactId>spring-boot-starter-test</artifactId>
               <scope>test</scope>
           </dependency>
           <dependency>
               <groupId>org.testcontainers</groupId>
               <artifactId>postgresql</artifactId>
               <scope>test</scope>
           </dependency>
           <dependency>
               <groupId>org.testcontainers</groupId>
               <artifactId>junit-jupiter</artifactId>
               <scope>test</scope>
           </dependency>
       </dependencies>

       <dependencyManagement>
           <dependencies>
               <dependency>
                   <groupId>org.testcontainers</groupId>
                   <artifactId>testcontainers-bom</artifactId>
                   <version>1.20.4</version>
                   <type>pom</type>
                   <scope>import</scope>
               </dependency>
           </dependencies>
       </dependencyManagement>

       <build>
           <plugins>
               <plugin>
                   <groupId>org.springframework.boot</groupId>
                   <artifactId>spring-boot-maven-plugin</artifactId>
                   <configuration>
                       <excludes>
                           <exclude>
                               <groupId>org.projectlombok</groupId>
                               <artifactId>lombok</artifactId>
                           </exclude>
                       </excludes>
                   </configuration>
               </plugin>
           </plugins>
       </build>
   </project>
   ```

3. Generate Maven Wrapper: `cd aegis-server && mvn wrapper:wrapper` (or copy `mvnw`, `mvnw.cmd`, `.mvn/wrapper/` files).

4. Create `aegis-server/src/main/java/com/aegis/AegisServerApplication.java`:
   ```java
   package com.aegis;

   import org.springframework.boot.SpringApplication;
   import org.springframework.boot.autoconfigure.SpringBootApplication;

   @SpringBootApplication
   public class AegisServerApplication {
       public static void main(String[] args) {
           SpringApplication.run(AegisServerApplication.class, args);
       }
   }
   ```

5. Create all Java source directories under `aegis-server/src/main/java/com/aegis/`:
   ```
   config/
   model/
   model/enums/
   repository/
   service/
   engine/
   queue/
   ratelimit/
   controller/
   dto/request/
   dto/response/
   exception/
   dashboard/
   ```

6. Create `aegis-server/src/main/resources/application.yml`:
   ```yaml
   server:
     port: 8080

   spring:
     threads:
       virtual:
         enabled: true
     datasource:
       url: jdbc:postgresql://localhost:5432/aegis
       username: aegis
       password: aegis
       hikari:
         maximum-pool-size: 25
     flyway:
       enabled: true
       locations: classpath:db/migration
     data:
       redis:
         host: localhost
         port: 6379

   aegis:
     scheduler:
       interval: 5000
     monitor:
       interval: 10000
       worker-offline-threshold: 60000

   management:
     endpoints:
       web:
         exposure:
           include: health,prometheus,info
     metrics:
       tags:
         application: aegis
   ```

7. Initialize Go worker module:
   ```bash
   cd aegis-worker && go mod init github.com/omgond7/AEGIS/aegis-worker
   ```

8. Create `aegis-worker/cmd/worker/main.go`:
   ```go
   package main

   import (
       "fmt"
       "os"
       "os/signal"
       "syscall"
   )

   func main() {
       fmt.Println("AEGIS Worker starting...")

       quit := make(chan os.Signal, 1)
       signal.Notify(quit, syscall.SIGTERM, syscall.SIGINT)
       <-quit

       fmt.Println("AEGIS Worker shutting down...")
   }
   ```

9. Create all Go worker directories:
   ```
   aegis-worker/internal/client/
   aegis-worker/internal/worker/
   aegis-worker/internal/executor/
   aegis-worker/internal/heartbeat/
   aegis-worker/internal/agent/
   aegis-worker/internal/model/
   aegis-worker/internal/config/
   ```

10. Initialize Go CLI module:
    ```bash
    cd aegis-cli && go mod init github.com/omgond7/AEGIS/aegis-cli
    ```

11. Create `aegis-cli/cmd/cli/main.go`:
    ```go
    package main

    import "fmt"

    func main() {
        fmt.Println("AEGIS CLI")
    }
    ```

12. Create root `Makefile`:
    ```makefile
    .PHONY: build build-server build-worker build-cli test test-server test-worker run stop demo chaos clean

    build: build-server build-worker build-cli

    build-server:
    	cd aegis-server && ./mvnw clean package -DskipTests

    build-worker:
    	cd aegis-worker && CGO_ENABLED=0 go build -o ../bin/aegis-worker ./cmd/worker

    build-cli:
    	cd aegis-cli && CGO_ENABLED=0 go build -o ../bin/aegis-cli ./cmd/cli

    test: test-server test-worker

    test-server:
    	cd aegis-server && ./mvnw test

    test-worker:
    	cd aegis-worker && go test ./... -v -count=1

    run:
    	docker compose up --build -d

    stop:
    	docker compose down -v

    demo:
    	./scripts/demo.sh

    chaos:
    	./scripts/chaos.sh

    clean:
    	rm -rf bin/ aegis-server/target/
    ```

13. Create `.gitignore`:
    ```
    # Java
    aegis-server/target/
    *.class
    *.jar
    !.mvn/wrapper/*.jar
    .idea/
    *.iml

    # Go
    bin/
    aegis-worker/vendor/
    aegis-cli/vendor/

    # General
    .env
    *.log
    .DS_Store
    ```

**Coding requirements**:
- Java server must use Java 21 with `<java.version>21</java.version>`
- Spring Boot parent must be 3.3.x
- Virtual Threads must be enabled: `spring.threads.virtual.enabled=true`
- Go modules must use Go 1.22 minimum version
- Maven Wrapper must be included for reproducible builds
- All main entry points must be valid and compilable

**Error/failure cases**: None (setup task)

**Concurrency/race considerations**: None

**Transaction/consistency requirements**: None

**Observability requirements**: None

**Security requirements**: None

**Tests required**: None (verified by build)

**Verification**:
```bash
# Java server
cd aegis-server && ./mvnw clean compile && echo "Server compiles"

# Go worker
cd aegis-worker && go build ./cmd/worker && echo "Worker builds"

# Go CLI
cd aegis-cli && go build ./cmd/cli && echo "CLI builds"

# Makefile
make build && echo "Full build succeeds"
```

**Acceptance criteria**:
1. `cd aegis-server && ./mvnw clean compile` exits with code 0
2. `cd aegis-worker && go build ./cmd/worker` exits with code 0
3. `cd aegis-cli && go build ./cmd/cli` exits with code 0
4. All directories from the blueprint exist
5. `make build` succeeds and produces binaries in `bin/` and `aegis-server/target/`

**Definition of done**: The polyglot monorepo is initialized with a Java server project, Go worker module, Go CLI module, and all directories exist. All three components compile successfully.

**Explicitly forbidden behavior**:
- Do not add any business logic
- Do not create Docker files yet (that is TASK-002)
- Do not add unnecessary dependencies beyond Spring Boot starters and Go stdlib
- Do not use Gradle — use Maven
- Do not use reactive/WebFlux — use Spring Web MVC with Virtual Threads

---

### TASK-002: Docker Compose Infrastructure

**Title**: Create Docker Compose configuration and multi-stage Dockerfiles for Java server and Go worker

**Objective**: Set up Docker Compose with PostgreSQL, Redis, Java server, and Go worker services. Create multi-stage Dockerfiles for both languages.

**Why**: The Docker Compose environment is the primary deployment and testing platform. PostgreSQL and Redis must be available for all subsequent development.

**Prerequisites**: TASK-001

**Scope**:
- `deployments/docker/Dockerfile.server` — multi-stage Maven build for Java
- `deployments/docker/Dockerfile.worker` — multi-stage Go build
- `docker-compose.yml` — all services with health checks

**Files / modules affected**:
- `deployments/docker/Dockerfile.server`
- `deployments/docker/Dockerfile.worker`
- `docker-compose.yml`

**Implementation procedure**:

1. Create `deployments/docker/Dockerfile.server` (multi-stage Java build):
   ```dockerfile
   # Stage 1: Build
   FROM maven:3.9-eclipse-temurin-21-alpine AS builder
   WORKDIR /build

   # Copy POM and download dependencies (cached layer)
   COPY aegis-server/pom.xml aegis-server/pom.xml
   COPY aegis-server/.mvn aegis-server/.mvn
   COPY aegis-server/mvnw aegis-server/mvnw
   RUN cd aegis-server && chmod +x mvnw && ./mvnw dependency:go-offline -B

   # Copy source and build
   COPY aegis-server/src aegis-server/src
   RUN cd aegis-server && ./mvnw clean package -DskipTests -B

   # Stage 2: Runtime
   FROM eclipse-temurin:21-jre-alpine
   RUN apk --no-cache add curl
   WORKDIR /app
   COPY --from=builder /build/aegis-server/target/*.jar aegis-server.jar
   EXPOSE 8080
   ENTRYPOINT ["java", "-jar", "aegis-server.jar"]
   ```

2. Create `deployments/docker/Dockerfile.worker` (multi-stage Go build):
   ```dockerfile
   # Stage 1: Build
   FROM golang:1.22-alpine AS builder
   WORKDIR /build
   COPY aegis-worker/go.mod aegis-worker/go.sum ./
   RUN go mod download
   COPY aegis-worker/ .
   RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o aegis-worker ./cmd/worker

   # Stage 2: Runtime
   FROM alpine:3.19
   RUN apk --no-cache add ca-certificates
   COPY --from=builder /build/aegis-worker /usr/local/bin/aegis-worker
   ENTRYPOINT ["aegis-worker"]
   ```

3. Create `docker-compose.yml` at the project root:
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
         SPRING_PROFILES_ACTIVE: docker
         SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/aegis
         SPRING_DATASOURCE_USERNAME: aegis
         SPRING_DATASOURCE_PASSWORD: aegis
         SPRING_DATA_REDIS_HOST: redis
       depends_on:
         postgres:
           condition: service_healthy
         redis:
           condition: service_healthy
       healthcheck:
         test: ["CMD", "curl", "-f", "http://localhost:8080/actuator/health"]
         interval: 10s
         timeout: 5s
         retries: 10
         start_period: 30s

     worker-1:
       build:
         context: .
         dockerfile: deployments/docker/Dockerfile.worker
       environment:
         AEGIS_SERVER_URL: http://server:8080
         AEGIS_WORKER_NAME: worker-1
       depends_on:
         server:
           condition: service_healthy

     worker-2:
       build:
         context: .
         dockerfile: deployments/docker/Dockerfile.worker
       environment:
         AEGIS_SERVER_URL: http://server:8080
         AEGIS_WORKER_NAME: worker-2
       depends_on:
         server:
           condition: service_healthy

     worker-3:
       build:
         context: .
         dockerfile: deployments/docker/Dockerfile.worker
       environment:
         AEGIS_SERVER_URL: http://server:8080
         AEGIS_WORKER_NAME: worker-3
       depends_on:
         server:
           condition: service_healthy

   volumes:
     postgres_data:
   ```

4. Create `aegis-server/src/main/resources/application-docker.yml` for Docker profile overrides:
   ```yaml
   spring:
     datasource:
       url: jdbc:postgresql://postgres:5432/aegis
     data:
       redis:
         host: redis
   ```

5. Verify with `docker compose config` (validates YAML syntax).

**Coding requirements**:
- Java Dockerfile must use multi-stage build: `maven:3.9-eclipse-temurin-21-alpine` builder → `eclipse-temurin:21-jre-alpine` runtime
- Go Dockerfile must use multi-stage build: `golang:1.22-alpine` builder → `alpine:3.19` runtime
- `CGO_ENABLED=0` for static Go binaries
- Docker Compose health checks must have `interval: 5s`, `timeout: 5s`, `retries: 5`
- Java server health check must use Spring Boot Actuator with `start_period: 30s` (JVM startup time)
- Docker context must be the project root (.) so both Dockerfiles can access their respective subdirectories

**Error/failure cases**:
- Java Docker build may fail if `pom.xml` dependencies are not resolved → Maven `dependency:go-offline` caches them
- Go Docker build may fail if `go.sum` is missing → run `go mod tidy` first

**Concurrency/race considerations**: None

**Transaction/consistency requirements**: None

**Observability requirements**: None

**Security requirements**: None

**Tests required**: None (verified by docker compose up)

**Verification**:
```bash
docker compose config  # Validates YAML
docker compose up -d postgres redis  # Start infrastructure
docker compose exec postgres pg_isready -U aegis  # Should return "accepting connections"
docker compose exec redis redis-cli ping  # Should return "PONG"
docker compose down -v
```

**Acceptance criteria**:
1. `docker compose config` succeeds without errors
2. `docker compose up -d postgres redis` starts PostgreSQL and Redis
3. PostgreSQL health check passes
4. Redis health check passes
5. Dockerfile.server uses multi-stage Java build with Eclipse Temurin JDK 21
6. Dockerfile.worker uses multi-stage Go build with static binary
7. Server has `start_period: 30s` in health check to allow JVM startup

**Definition of done**: Docker Compose file is valid, PostgreSQL and Redis start with health checks, and Dockerfiles are ready for both Java server and Go worker builds.

**Explicitly forbidden behavior**:
- Do not use `docker-compose` (use `docker compose` — the Compose V2 command)
- Do not use `latest` tags for postgres/redis (use specific versions: `postgres:16-alpine`, `redis:7-alpine`)
- Do not hardcode connection strings in Dockerfiles (use environment variables)
- Do not use OpenJDK — use Eclipse Temurin (TCK-certified)

---

### TASK-003: Database Connection & Flyway Migration Framework

**Title**: Configure Spring Data JDBC with HikariCP connection pool and Flyway migration framework

**Objective**: Set up the database connection layer via Spring Boot auto-configuration and Flyway for schema migrations.

**Why**: Every repository operation depends on a database connection. Flyway must run migrations on application startup before any schema exists.

**Prerequisites**: TASK-002

**Scope**:
- `aegis-server/src/main/java/com/aegis/config/DatabaseConfig.java` — Database configuration
- Flyway migration file structure in `aegis-server/src/main/resources/db/migration/`
- Spring Boot auto-configuration for DataSource, JdbcTemplate, and Flyway

**Files / modules affected**:
- `aegis-server/src/main/java/com/aegis/config/DatabaseConfig.java`
- `aegis-server/src/main/resources/db/migration/` (create directory)
- `aegis-server/src/main/resources/application.yml` (already created, verify settings)

**Interfaces / contracts**:

```java
// aegis-server/src/main/java/com/aegis/config/DatabaseConfig.java

package com.aegis.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.jdbc.repository.config.EnableJdbcRepositories;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

@Configuration
@EnableJdbcRepositories(basePackages = "com.aegis.repository")
public class DatabaseConfig {

    @Bean
    public NamedParameterJdbcTemplate namedParameterJdbcTemplate(JdbcTemplate jdbcTemplate) {
        return new NamedParameterJdbcTemplate(jdbcTemplate);
    }

    // Custom converters for JSONB ↔ Map<String, Object>
    // Will be added as needed in TASK-006/007
}
```

**Implementation procedure**:

1. Create `aegis-server/src/main/java/com/aegis/config/DatabaseConfig.java`:
   - Annotate with `@Configuration` and `@EnableJdbcRepositories(basePackages = "com.aegis.repository")`
   - Create a `NamedParameterJdbcTemplate` bean
   - Register JSONB read/write converters using Spring's `AbstractJdbcConfiguration`:
     ```java
     @Configuration
     public class DatabaseConfig extends AbstractJdbcConfiguration {

         private final ObjectMapper objectMapper;

         public DatabaseConfig(ObjectMapper objectMapper) {
             this.objectMapper = objectMapper;
         }

         @Override
         protected List<?> userConverters() {
             return List.of(
                 new JsonbReadingConverter(objectMapper),
                 new JsonbWritingConverter(objectMapper)
             );
         }
     }
     ```
   - Create inner `JsonbReadingConverter` (PGobject → Map<String, Object>) and `JsonbWritingConverter` (Map<String, Object> → PGobject)

2. Create empty `aegis-server/src/main/resources/db/migration/` directory with a `.gitkeep` file. Actual migration files will be created in TASK-005.

3. Verify Spring Boot auto-configuration in `application.yml`:
   - `spring.datasource.url`, `username`, `password` are set
   - `spring.datasource.hikari.maximum-pool-size` is set to 25
   - `spring.flyway.enabled` is true
   - `spring.flyway.locations` is `classpath:db/migration`

**Coding requirements**:
- Use Spring Data JDBC (NOT JPA/Hibernate) — `@EnableJdbcRepositories`
- Use HikariCP connection pool (auto-configured by Spring Boot)
- Use Flyway for migrations (auto-configured by Spring Boot)
- JSONB converters must handle null values gracefully
- Custom converters must use Jackson `ObjectMapper` for JSON serialization

**Error/failure cases**:
- Database unreachable at startup → Spring Boot fails with clear error message
- Invalid migration files → Flyway reports error and prevents startup
- No pending migrations → Flyway silently succeeds (no error)

**Concurrency/race considerations**:
- HikariCP is thread-safe (connection pool)
- Flyway uses advisory locks to prevent concurrent migration execution

**Transaction/consistency requirements**: None (connection setup only)

**Observability requirements**:
- Spring Boot logs database connection on startup
- Flyway logs migration execution details
- HikariCP logs pool statistics

**Security requirements**:
- Database password is in `application.yml` (acceptable for development; use env vars or secrets in production)

**Tests required**:
- `@DataJdbcTest` with Testcontainers PostgreSQL to verify database connectivity
- Verify that JSONB converters round-trip correctly

**Verification**:
```bash
# Start PostgreSQL
docker compose up -d postgres
# Run server (should connect and log "no migrations found")
cd aegis-server && ./mvnw spring-boot:run
# Should see: "Flyway Community Edition ... by Redgate" in logs
# Should see: "HikariPool-1 - Start completed" in logs
```

**Acceptance criteria**:
1. Spring Boot starts and connects to PostgreSQL via HikariCP
2. Flyway runs (even with no migrations) without error
3. JSONB converters are registered
4. `NamedParameterJdbcTemplate` bean is available
5. Database connectivity test passes with Testcontainers

**Definition of done**: The database connection layer is configured via Spring Boot auto-configuration with HikariCP, Flyway, and JSONB converters.

**Explicitly forbidden behavior**:
- Do not use JPA/Hibernate — use Spring Data JDBC only
- Do not use `database/sql` or raw JDBC without Spring's JdbcTemplate
- Do not embed migration files in the binary — use Flyway's classpath scanning
- Do not create schema migrations in this task (that is TASK-005)

---

### TASK-004: Core Domain Models

**Title**: Define all Java domain model entities, enums, and validation

**Objective**: Create the Java types that represent the domain: Workflow, Task, TaskAttempt, DeadLetterEntry, Worker, IdempotencyKey, and all enum types. Also create the Go worker-side DTOs.

**Why**: Every component (repository, API, engine, worker) depends on these shared types. They must be defined before any business logic.

**Prerequisites**: TASK-001

**Scope**:
- All Java model entities from the blueprint (Section 6) with Spring Data JDBC annotations
- All Java enum types with helper methods
- Go worker-side DTO structs matching JSON responses
- Validation annotations on entities

**Files / modules affected**:
- `aegis-server/src/main/java/com/aegis/model/enums/WorkflowStatus.java`
- `aegis-server/src/main/java/com/aegis/model/enums/TaskStatus.java`
- `aegis-server/src/main/java/com/aegis/model/enums/TaskType.java`
- `aegis-server/src/main/java/com/aegis/model/enums/WorkerStatus.java`
- `aegis-server/src/main/java/com/aegis/model/Workflow.java`
- `aegis-server/src/main/java/com/aegis/model/Task.java`
- `aegis-server/src/main/java/com/aegis/model/TaskAttempt.java`
- `aegis-server/src/main/java/com/aegis/model/DeadLetterEntry.java`
- `aegis-server/src/main/java/com/aegis/model/Worker.java`
- `aegis-server/src/main/java/com/aegis/model/IdempotencyKey.java`
- `aegis-worker/internal/model/enums.go`
- `aegis-worker/internal/model/task.go`
- `aegis-worker/internal/model/worker.go`

**Interfaces / contracts**:

```java
// aegis-server/src/main/java/com/aegis/model/enums/WorkflowStatus.java
package com.aegis.model.enums;

public enum WorkflowStatus {
    CREATED, RUNNING, COMPLETED, FAILED, CANCELLED;

    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED || this == CANCELLED;
    }
}
```

```java
// aegis-server/src/main/java/com/aegis/model/enums/TaskStatus.java
package com.aegis.model.enums;

public enum TaskStatus {
    PENDING, QUEUED, LEASED, RUNNING, SUCCEEDED, FAILED, TIMED_OUT, DEAD_LETTERED, CANCELLED;

    public boolean isTerminal() {
        return this == SUCCEEDED || this == FAILED || this == TIMED_OUT
               || this == DEAD_LETTERED || this == CANCELLED;
    }

    public boolean isActive() {
        return this == LEASED || this == RUNNING;
    }
}
```

```java
// aegis-server/src/main/java/com/aegis/model/enums/TaskType.java
package com.aegis.model.enums;

public enum TaskType {
    STANDARD, AGENT, APPROVAL
}
```

```java
// aegis-server/src/main/java/com/aegis/model/enums/WorkerStatus.java
package com.aegis.model.enums;

public enum WorkerStatus {
    ACTIVE, DRAINING, OFFLINE
}
```

```java
// aegis-server/src/main/java/com/aegis/model/Workflow.java
package com.aegis.model;

import com.aegis.model.enums.WorkflowStatus;
import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;
import org.springframework.data.relational.core.mapping.Column;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Data
@Table("workflows")
public class Workflow {
    @Id
    private UUID id;
    private String name;
    private String description;
    private WorkflowStatus status;
    private int priority;
    private Map<String, Object> metadata;

    @Column("created_at")
    private Instant createdAt;
    @Column("updated_at")
    private Instant updatedAt;
    @Column("started_at")
    private Instant startedAt;
    @Column("completed_at")
    private Instant completedAt;

    private int version;
}
```

```java
// aegis-server/src/main/java/com/aegis/model/Task.java
package com.aegis.model;

import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Transient;
import org.springframework.data.relational.core.mapping.Table;
import org.springframework.data.relational.core.mapping.Column;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Data
@Table("tasks")
public class Task {
    @Id
    private UUID id;
    @Column("workflow_id")
    private UUID workflowId;
    private String name;
    private TaskType type;
    private TaskStatus status;
    private int priority;
    private Map<String, Object> payload;
    private Map<String, Object> result;

    // Execution configuration
    @Column("max_retries")
    private int maxRetries;
    @Column("retry_count")
    private int retryCount;
    @Column("timeout_seconds")
    private int timeoutSeconds;
    @Column("heartbeat_timeout_seconds")
    private int heartbeatTimeoutSeconds;

    // Lease management
    @Column("worker_id")
    private UUID workerId;
    @Column("lease_id")
    private UUID leaseId;
    @Column("lease_expires_at")
    private Instant leaseExpiresAt;
    @Column("lease_version")
    private int leaseVersion;

    // Rate limiting
    @Column("rate_limit_key")
    private String rateLimitKey;
    @Column("rate_limit_per_second")
    private Integer rateLimitPerSecond;

    // Idempotency
    @Column("idempotency_key")
    private String idempotencyKey;

    // Timestamps
    @Column("created_at")
    private Instant createdAt;
    @Column("updated_at")
    private Instant updatedAt;
    @Column("queued_at")
    private Instant queuedAt;
    @Column("started_at")
    private Instant startedAt;
    @Column("completed_at")
    private Instant completedAt;

    @Column("error_message")
    private String errorMessage;

    // Transient fields (not in database, populated on read)
    @Transient
    private List<UUID> dependsOn;
}
```

```java
// aegis-server/src/main/java/com/aegis/model/TaskAttempt.java
package com.aegis.model;

import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;
import org.springframework.data.relational.core.mapping.Column;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Data
@Table("task_attempts")
public class TaskAttempt {
    @Id
    private UUID id;
    @Column("task_id")
    private UUID taskId;
    @Column("worker_id")
    private UUID workerId;
    @Column("attempt_number")
    private int attemptNumber;
    private String status;
    @Column("started_at")
    private Instant startedAt;
    @Column("completed_at")
    private Instant completedAt;
    private Map<String, Object> result;
    @Column("error_message")
    private String errorMessage;
}
```

```java
// aegis-server/src/main/java/com/aegis/model/DeadLetterEntry.java
package com.aegis.model;

import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;
import org.springframework.data.relational.core.mapping.Column;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Data
@Table("dead_letter_queue")
public class DeadLetterEntry {
    @Id
    private UUID id;
    @Column("task_id")
    private UUID taskId;
    @Column("workflow_id")
    private UUID workflowId;
    @Column("task_name")
    private String taskName;
    private String reason;
    @Column("last_error")
    private String lastError;
    @Column("total_attempts")
    private int totalAttempts;
    @Column("original_payload")
    private Map<String, Object> originalPayload;
    @Column("dead_lettered_at")
    private Instant deadLetteredAt;
}
```

```java
// aegis-server/src/main/java/com/aegis/model/Worker.java
package com.aegis.model;

import com.aegis.model.enums.WorkerStatus;
import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;
import org.springframework.data.relational.core.mapping.Column;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Data
@Table("workers")
public class Worker {
    @Id
    private UUID id;
    private String name;
    private WorkerStatus status;
    @Column("capabilities")
    private List<String> capabilities;
    @Column("max_concurrency")
    private int maxConcurrency;
    @Column("current_tasks")
    private int currentTasks;
    @Column("registered_at")
    private Instant registeredAt;
    @Column("last_heartbeat_at")
    private Instant lastHeartbeatAt;
}
```

```java
// aegis-server/src/main/java/com/aegis/model/IdempotencyKey.java
package com.aegis.model;

import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;
import org.springframework.data.relational.core.mapping.Column;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Data
@Table("idempotency_keys")
public class IdempotencyKey {
    @Id
    private UUID id;
    @Column("idempotency_key")
    private String key;
    @Column("task_id")
    private UUID taskId;
    @Column("response_data")
    private Map<String, Object> responseData;
    @Column("created_at")
    private Instant createdAt;
    @Column("expires_at")
    private Instant expiresAt;
}
```

**Go Worker-side DTOs** (lightweight, JSON-only):

```go
// aegis-worker/internal/model/enums.go
package model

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

func (s TaskStatus) IsTerminal() bool {
    return s == TaskStatusSucceeded || s == TaskStatusFailed ||
           s == TaskStatusTimedOut || s == TaskStatusDeadLettered ||
           s == TaskStatusCancelled
}

func (s TaskStatus) IsActive() bool {
    return s == TaskStatusLeased || s == TaskStatusRunning
}

type TaskType string

const (
    TaskTypeStandard TaskType = "STANDARD"
    TaskTypeAgent    TaskType = "AGENT"
    TaskTypeApproval TaskType = "APPROVAL"
)

type WorkerStatus string

const (
    WorkerStatusActive   WorkerStatus = "ACTIVE"
    WorkerStatusDraining WorkerStatus = "DRAINING"
    WorkerStatusOffline  WorkerStatus = "OFFLINE"
)
```

```go
// aegis-worker/internal/model/task.go
package model

import "time"

type Task struct {
    ID                      string         `json:"id"`
    WorkflowID              string         `json:"workflow_id"`
    Name                    string         `json:"name"`
    Type                    TaskType       `json:"type"`
    Status                  TaskStatus     `json:"status"`
    Priority                int            `json:"priority"`
    Payload                 map[string]any `json:"payload,omitempty"`
    Result                  map[string]any `json:"result,omitempty"`
    MaxRetries              int            `json:"max_retries"`
    RetryCount              int            `json:"retry_count"`
    TimeoutSeconds          int            `json:"timeout_seconds"`
    HeartbeatTimeoutSeconds int            `json:"heartbeat_timeout_seconds"`
    WorkerID                string         `json:"worker_id,omitempty"`
    LeaseID                 string         `json:"lease_id,omitempty"`
    LeaseExpiresAt          *time.Time     `json:"lease_expires_at,omitempty"`
    LeaseVersion            int            `json:"lease_version"`
    RateLimitKey            string         `json:"rate_limit_key,omitempty"`
    IdempotencyKey          string         `json:"idempotency_key,omitempty"`
    CreatedAt               time.Time      `json:"created_at"`
    UpdatedAt               time.Time      `json:"updated_at"`
    QueuedAt                *time.Time     `json:"queued_at,omitempty"`
    StartedAt               *time.Time     `json:"started_at,omitempty"`
    CompletedAt             *time.Time     `json:"completed_at,omitempty"`
    ErrorMessage            string         `json:"error_message,omitempty"`
}
```

```go
// aegis-worker/internal/model/worker.go
package model

import "time"

type Worker struct {
    ID              string    `json:"id"`
    Name            string    `json:"name"`
    Status          string    `json:"status"`
    Capabilities    []string  `json:"capabilities,omitempty"`
    MaxConcurrency  int       `json:"max_concurrency"`
    CurrentTasks    int       `json:"current_tasks"`
    RegisteredAt    time.Time `json:"registered_at"`
    LastHeartbeatAt time.Time `json:"last_heartbeat_at"`
}
```

**Implementation procedure**:

1. Create all Java enum files in `com.aegis.model.enums` package with the exact values specified above. Each enum must include helper methods (`isTerminal()`, `isActive()` where applicable).

2. Create all Java entity files in `com.aegis.model` package with Spring Data JDBC annotations (`@Table`, `@Id`, `@Column`). Use Lombok `@Data` for getters/setters/equals/hashCode/toString.

3. Create Go worker DTOs in `aegis-worker/internal/model/` with JSON tags using `snake_case` to match Jackson's default serialization from the Java server.

4. Verify Java models compile: `cd aegis-server && ./mvnw compile`

5. Verify Go models compile: `cd aegis-worker && go build ./...`

**Coding requirements**:
- Java entities must use `UUID` for ID fields (from `java.util.UUID`)
- Java entities must use `Instant` for timestamps (from `java.time.Instant`)
- Java entities must use `Map<String, Object>` for JSONB fields
- Java entities must use Lombok `@Data` (not records, because Spring Data JDBC needs mutable entities)
- Go DTOs must use `string` for UUIDs (not a UUID type — simple JSON interop)
- Go DTOs must use `*time.Time` for nullable timestamps
- Go DTOs must use `map[string]any` for dynamic JSON fields
- JSON tags must match: Java's Jackson default (`camelCase` or `snake_case` via config) must align with Go's JSON tags
- Configure Jackson in `application.yml` for `snake_case`:
  ```yaml
  spring:
    jackson:
      property-naming-strategy: SNAKE_CASE
  ```

**Error/failure cases**:
- Enum values must match the CHECK constraints in the database schema exactly
- JSONB null handling must not cause NPE in Java or nil-map panics in Go

**Concurrency/race considerations**: None (data types only)

**Transaction/consistency requirements**: None

**Observability requirements**: None

**Security requirements**: None

**Tests required**:
- `aegis-server/src/test/java/com/aegis/model/TaskStatusTest.java`: Test `isTerminal()`, `isActive()` for all values
- `aegis-server/src/test/java/com/aegis/model/WorkflowStatusTest.java`: Test `isTerminal()` for all values
- `aegis-worker/internal/model/enums_test.go`: Test `IsTerminal()`, `IsActive()` for all values

**Verification**:
```bash
# Java
cd aegis-server && ./mvnw compile && echo "Java models compile"
cd aegis-server && ./mvnw test -Dtest="*StatusTest" && echo "Java enum tests pass"

# Go
cd aegis-worker && go build ./... && echo "Go DTOs compile"
cd aegis-worker && go test ./internal/model/... -v && echo "Go enum tests pass"
```

**Acceptance criteria**:
1. All Java entities compile without errors
2. All Go DTOs compile without errors
3. Enum constants match the values in the blueprint exactly
4. `TaskStatus.SUCCEEDED.isTerminal()` returns `true` (Java)
5. `TaskStatus.RUNNING.isActive()` returns `true` (Java)
6. `TaskStatusSucceeded.IsTerminal()` returns `true` (Go)
7. `TaskStatusRunning.IsActive()` returns `true` (Go)
8. Jackson `snake_case` configuration ensures Java JSON matches Go JSON tags
9. All tests pass in both Java and Go

**Definition of done**: All domain model types are defined in both Java (entities) and Go (DTOs) with proper annotations, JSON interop, and passing tests.

**Explicitly forbidden behavior**:
- Do not use JPA annotations (`@Entity`, `@GeneratedValue`) — use Spring Data JDBC annotations only
- Do not use Java records for entities (Spring Data JDBC requires mutable POJOs)
- Do not add database access methods to model classes
- Do not import any database-specific packages in model classes
- Do not add Go database dependencies — Go DTOs are pure JSON structs

---

### TASK-005: Database Schema & Flyway Migrations

**Title**: Create the initial Flyway migration with the complete schema

**Objective**: Create the SQL migration file that sets up all tables, indexes, and constraints.

**Why**: The database schema is the foundation for all persistent state. The repository layer and all queries depend on this schema.

**Prerequisites**: TASK-003

**Scope**:
- `aegis-server/src/main/resources/db/migration/V1__init_schema.sql` — Create all tables and indexes

**Files / modules affected**:
- `aegis-server/src/main/resources/db/migration/V1__init_schema.sql`

**Implementation procedure**:

1. Create `aegis-server/src/main/resources/db/migration/V1__init_schema.sql` containing ALL SQL from the blueprint's Database Schema section (Section 6). This includes:
   - `workflows` table with CHECK constraint on status
   - `tasks` table with CHECK constraints on type and status, all columns
   - `task_dependencies` table with PRIMARY KEY and self-reference CHECK
   - `task_attempts` table with UNIQUE constraint
   - `dead_letter_queue` table
   - `workers` table with CHECK constraint on status
   - `idempotency_keys` table
   - ALL indexes from the blueprint

2. Flyway naming convention: `V1__init_schema.sql` (double underscore, no leading zeros)

3. Verify by starting the server against a running PostgreSQL — Flyway auto-applies on startup.

**Coding requirements**:
- Use `gen_random_uuid()` for default UUIDs (PostgreSQL 13+)
- Use `TIMESTAMPTZ` for all timestamps (not `TIMESTAMP`)
- Use `CASCADE` on foreign key references where appropriate
- CHECK constraints must enumerate valid values exactly as the Java enums in TASK-004
- Index names must be descriptive: `idx_{table}_{columns}`
- Flyway versioned migration: `V1__description.sql` format

**Error/failure cases**:
- Migration failure on duplicate table names → drop and recreate
- Foreign key violations if tables are created in wrong order → create in dependency order: workflows → tasks → task_dependencies → task_attempts → dead_letter_queue → workers → idempotency_keys

**Concurrency/race considerations**: None (DDL runs sequentially via Flyway advisory lock)

**Transaction/consistency requirements**:
- PostgreSQL DDL is transactional — the entire migration succeeds or fails atomically

**Observability requirements**: None

**Security requirements**: None

**Tests required**:
- Start server → verify all tables exist
- Restart server → verify Flyway doesn't re-apply (idempotent)

**Verification**:
```bash
# Start PostgreSQL
docker compose up -d postgres

# Run server (Flyway auto-applies migration)
cd aegis-server && ./mvnw spring-boot:run

# In another terminal, verify tables exist
docker compose exec postgres psql -U aegis -d aegis -c "\dt"
# Should list: workflows, tasks, task_dependencies, task_attempts, dead_letter_queue, workers, idempotency_keys

# Verify indexes
docker compose exec postgres psql -U aegis -d aegis -c "\di"
```

**Acceptance criteria**:
1. Flyway applies V1 migration on first startup
2. All 7 tables are created
3. All CHECK constraints are present
4. All indexes from the blueprint are created
5. Restarting server doesn't re-apply migration (Flyway tracks applied versions)

**Definition of done**: The complete database schema is defined in a Flyway migration file and is auto-applied on server startup.

**Explicitly forbidden behavior**:
- Do not use `SERIAL` or `BIGSERIAL` for IDs — use `UUID` with `gen_random_uuid()`
- Do not add columns not in the blueprint schema
- Do not use `TIMESTAMP` without time zone — always use `TIMESTAMPTZ`
- Do not use golang-migrate format — use Flyway `V1__` naming convention

---

### TASK-006: Repository Layer — Workflow Repository

**Title**: Implement workflow database operations with Spring Data JDBC

**Objective**: Create the workflow repository with CRUD operations and status transitions using Spring Data JDBC.

**Why**: The API server and scheduler need to create, read, update, and query workflows.

**Prerequisites**: TASK-004, TASK-005

**Scope**:
- `aegis-server/src/main/java/com/aegis/repository/WorkflowRepository.java` — Spring Data JDBC repository

**Files / modules affected**:
- `aegis-server/src/main/java/com/aegis/repository/WorkflowRepository.java`

**Interfaces / contracts**:

```java
// aegis-server/src/main/java/com/aegis/repository/WorkflowRepository.java
package com.aegis.repository;

import com.aegis.model.Workflow;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Map;
import java.util.UUID;

public interface WorkflowRepository extends CrudRepository<Workflow, UUID> {

    @Query("SELECT * FROM workflows WHERE (:status IS NULL OR status = :status) ORDER BY created_at DESC LIMIT :limit OFFSET :offset")
    List<Workflow> findFiltered(@Param("status") String status, @Param("limit") int limit, @Param("offset") int offset);

    @Query("SELECT COUNT(*) FROM workflows WHERE (:status IS NULL OR status = :status)")
    long countFiltered(@Param("status") String status);

    @Modifying
    @Query("UPDATE workflows SET status = :newStatus, updated_at = NOW(), version = version + 1 WHERE id = :id AND status = :expectedStatus")
    int updateStatus(@Param("id") UUID id, @Param("expectedStatus") String expectedStatus, @Param("newStatus") String newStatus);

    @Modifying
    @Query("UPDATE workflows SET status = 'RUNNING', started_at = NOW(), updated_at = NOW(), version = version + 1 WHERE id = :id AND status = 'CREATED'")
    int setStarted(@Param("id") UUID id);

    @Modifying
    @Query("UPDATE workflows SET status = 'COMPLETED', completed_at = NOW(), updated_at = NOW(), version = version + 1 WHERE id = :id AND status = 'RUNNING'")
    int setCompleted(@Param("id") UUID id);

    @Modifying
    @Query("UPDATE workflows SET status = 'FAILED', completed_at = NOW(), updated_at = NOW(), version = version + 1 WHERE id = :id AND status = 'RUNNING'")
    int setFailed(@Param("id") UUID id);

    @Query("SELECT status, COUNT(*) as cnt FROM workflows GROUP BY status")
    List<Map<String, Object>> countByStatus();

    @Query("SELECT * FROM workflows WHERE status = :status ORDER BY created_at DESC")
    List<Workflow> findByStatus(@Param("status") String status);
}
```

**Implementation procedure**:

1. Create `aegis-server/src/main/java/com/aegis/repository/WorkflowRepository.java` with the interface definition above.

2. Spring Data JDBC auto-generates the implementation at runtime — no manual implementation needed for standard `CrudRepository` methods (`save()`, `findById()`, `findAll()`, `deleteById()`).

3. Custom queries are defined with `@Query` annotations. Use `@Modifying` for UPDATE/DELETE queries.

4. For `updateStatus`: the method returns `int` (number of rows affected). If 0, the caller knows the expected status didn't match (optimistic concurrency).

5. For `countByStatus`: returns a list of maps with `status` and `cnt` keys for dashboard aggregation.

**Coding requirements**:
- Use Spring Data JDBC's `CrudRepository<Workflow, UUID>` as the base
- All `@Query` annotations must use parameterized `:param` syntax (not positional `$1`)
- `@Modifying` must be present on all UPDATE/DELETE queries
- Status parameters are passed as `String` to match database column type
- Return `int` from `@Modifying` queries to check affected row count

**Error/failure cases**:
- `findById` with non-existent ID → returns `Optional.empty()` (Spring Data standard)
- `updateStatus` with wrong expected status → returns 0 (no rows affected)
- Database connection failure → Spring Data throws `DataAccessException`

**Concurrency/race considerations**:
- `updateStatus` uses optimistic concurrency via `WHERE status = :expectedStatus`
- `version` column is incremented on every update for future optimistic locking

**Transaction/consistency requirements**:
- Individual `@Query` operations are single-statement transactions (auto-commit)
- Multi-step operations (e.g., create workflow + tasks) use `@Transactional` in the service layer

**Observability requirements**: None (logging is at the service/controller layer)

**Security requirements**:
- Parameterized queries only (Spring Data JDBC handles this)

**Tests required**:
- `aegis-server/src/test/java/com/aegis/repository/WorkflowRepositoryTest.java` using `@DataJdbcTest` + Testcontainers:
  - Test `save()` + `findById()` roundtrip
  - Test `findFiltered` with status filter
  - Test `findFiltered` with pagination
  - Test `updateStatus` happy path
  - Test `updateStatus` with wrong expected status → returns 0
  - Test `findById` with non-existent ID → `Optional.empty()`
  - Test `setStarted`, `setCompleted`, `setFailed`
  - Test `countByStatus` returns correct counts

**Verification**:
```bash
cd aegis-server && ./mvnw test -Dtest="WorkflowRepositoryTest" -pl . -DfailIfNoTests=false
```

**Acceptance criteria**:
1. `save()` + `findById()` returns identical workflow data
2. `findFiltered` returns workflows filtered by status
3. `updateStatus` rejects incorrect expected status by returning 0
4. `findById` returns `Optional.empty()` for non-existent IDs
5. `setStarted` sets `started_at` and status to RUNNING
6. `setCompleted` sets `completed_at` and status to COMPLETED
7. `countByStatus` returns correct group counts
8. All tests pass with Testcontainers PostgreSQL

**Definition of done**: WorkflowRepository is fully implemented via Spring Data JDBC interface with all queries and passing tests.

**Explicitly forbidden behavior**:
- Do not write a manual implementation class — Spring Data JDBC generates it
- Do not use JPA/Hibernate — use Spring Data JDBC only
- Do not use string concatenation in queries
- Do not return `null` from `findById` — it returns `Optional<Workflow>`

---

### TASK-007: Repository Layer — Task Repository (SKIP LOCKED)

**Title**: Implement task database operations including the critical SKIP LOCKED claiming query

**Objective**: Create the task repository with CRUD operations, dependency management, task state transitions, and the SKIP LOCKED claiming mechanism.

**Why**: The task repository is the most critical data access component — it handles task creation, state transitions, lease management, and the core concurrency mechanism (SKIP LOCKED).

**Prerequisites**: TASK-004, TASK-005

**Scope**:
- `aegis-server/src/main/java/com/aegis/repository/TaskRepository.java` — Spring Data JDBC interface for standard queries
- `aegis-server/src/main/java/com/aegis/repository/TaskRepositoryCustom.java` — Custom repository interface for complex queries
- `aegis-server/src/main/java/com/aegis/repository/TaskRepositoryCustomImpl.java` — Implementation using JdbcTemplate for CTE + RETURNING queries

**Files / modules affected**:
- `aegis-server/src/main/java/com/aegis/repository/TaskRepository.java`
- `aegis-server/src/main/java/com/aegis/repository/TaskRepositoryCustom.java`
- `aegis-server/src/main/java/com/aegis/repository/TaskRepositoryCustomImpl.java`

**Interfaces / contracts**:

```java
// aegis-server/src/main/java/com/aegis/repository/TaskRepository.java
package com.aegis.repository;

import com.aegis.model.Task;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public interface TaskRepository extends CrudRepository<Task, UUID>, TaskRepositoryCustom {

    @Query("SELECT * FROM tasks WHERE workflow_id = :workflowId ORDER BY created_at ASC")
    List<Task> findByWorkflowId(@Param("workflowId") UUID workflowId);

    @Modifying
    @Query("UPDATE tasks SET status = :status, updated_at = NOW() WHERE id = :id")
    int updateStatus(@Param("id") UUID id, @Param("status") String status);

    @Modifying
    @Query("""
        UPDATE tasks SET status = 'RUNNING',
            started_at = NOW(), updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status = 'LEASED'
        """)
    int startTask(@Param("id") UUID id, @Param("leaseId") UUID leaseId);

    @Modifying
    @Query("""
        UPDATE tasks SET status = 'SUCCEEDED',
            result = :result::jsonb, completed_at = NOW(), updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status IN ('LEASED', 'RUNNING')
        """)
    int completeTask(@Param("id") UUID id, @Param("leaseId") UUID leaseId, @Param("result") String result);

    @Modifying
    @Query("""
        UPDATE tasks SET status = 'FAILED',
            error_message = :errorMsg, completed_at = NOW(), updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status IN ('LEASED', 'RUNNING')
        """)
    int failTask(@Param("id") UUID id, @Param("leaseId") UUID leaseId, @Param("errorMsg") String errorMsg);

    @Modifying
    @Query("""
        UPDATE tasks SET lease_expires_at = :newExpiry, updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status IN ('LEASED', 'RUNNING')
        """)
    int extendLease(@Param("id") UUID id, @Param("leaseId") UUID leaseId, @Param("newExpiry") Instant newExpiry);

    @Query("""
        SELECT t.* FROM tasks t
        WHERE t.workflow_id = :workflowId
          AND t.status = 'PENDING'
          AND NOT EXISTS (
              SELECT 1 FROM task_dependencies td
              JOIN tasks dep ON td.depends_on_task_id = dep.id
              WHERE td.task_id = t.id
                AND dep.status != 'SUCCEEDED'
          )
        """)
    List<Task> findReadyTasks(@Param("workflowId") UUID workflowId);

    @Modifying
    @Query("UPDATE tasks SET status = 'QUEUED', queued_at = NOW(), updated_at = NOW() WHERE id IN (:taskIds) AND status = 'PENDING'")
    int enqueueTasks(@Param("taskIds") List<UUID> taskIds);

    @Query("SELECT status, COUNT(*) as cnt FROM tasks WHERE workflow_id = :workflowId GROUP BY status")
    List<Map<String, Object>> countByStatusForWorkflow(@Param("workflowId") UUID workflowId);

    @Query("SELECT COUNT(*) FROM tasks WHERE status = 'QUEUED'")
    int getQueueDepth();

    @Modifying
    @Query("""
        UPDATE tasks SET status = 'CANCELLED', updated_at = NOW()
        WHERE workflow_id = :workflowId
          AND status NOT IN ('SUCCEEDED', 'FAILED', 'TIMED_OUT', 'DEAD_LETTERED', 'CANCELLED')
        """)
    int cancelWorkflowTasks(@Param("workflowId") UUID workflowId);

    @Query("SELECT priority, COUNT(*) as cnt FROM tasks WHERE status = 'QUEUED' GROUP BY priority ORDER BY priority DESC")
    List<Map<String, Object>> getQueueDepthByPriority();

    @Query("SELECT type, COUNT(*) as cnt FROM tasks WHERE status = 'QUEUED' GROUP BY type")
    List<Map<String, Object>> getQueueDepthByType();

    @Query("SELECT COALESCE(EXTRACT(EPOCH FROM NOW() - MIN(queued_at)), 0) FROM tasks WHERE status = 'QUEUED'")
    double getOldestQueuedAge();
}
```

```java
// aegis-server/src/main/java/com/aegis/repository/TaskRepositoryCustom.java
package com.aegis.repository;

import com.aegis.model.Task;
import com.aegis.model.enums.TaskType;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TaskRepositoryCustom {

    /**
     * Atomically claims the next available QUEUED task for a worker.
     * Uses SELECT FOR UPDATE SKIP LOCKED.
     * Returns Optional.empty() if no task is available.
     */
    Optional<Task> claimTask(UUID workerId, List<TaskType> taskTypes);

    /**
     * Finds tasks with expired leases and resets them to QUEUED.
     * Returns the reclaimed tasks.
     */
    List<Task> reclaimExpiredLeases();

    /**
     * Batch-inserts tasks and their dependencies within a transaction.
     */
    void createBatchWithDependencies(List<Task> tasks, java.util.Map<UUID, List<UUID>> dependencies);

    /**
     * Returns dependency IDs for a task.
     */
    List<UUID> getDependencies(UUID taskId);

    /**
     * Returns dependent task IDs (tasks that depend on the given task).
     */
    List<UUID> getDependents(UUID taskId);
}
```

```java
// aegis-server/src/main/java/com/aegis/repository/TaskRepositoryCustomImpl.java
package com.aegis.repository;

import com.aegis.model.Task;
import com.aegis.model.enums.TaskType;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.*;

@Repository
@RequiredArgsConstructor
public class TaskRepositoryCustomImpl implements TaskRepositoryCustom {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    // Row mapper for Task entity (shared across methods)
    private final RowMapper<Task> taskRowMapper = (rs, rowNum) -> {
        Task t = new Task();
        t.setId(rs.getObject("id", UUID.class));
        t.setWorkflowId(rs.getObject("workflow_id", UUID.class));
        t.setName(rs.getString("name"));
        // ... map all fields
        return t;
    };

    @Override
    public Optional<Task> claimTask(UUID workerId, List<TaskType> taskTypes) {
        // THIS IS THE MOST CRITICAL METHOD — SKIP LOCKED
        String sql = """
            WITH claimable AS (
                SELECT id
                FROM tasks
                WHERE status = 'QUEUED'
                  AND queued_at <= NOW()
                  AND (? IS NULL OR type = ANY(?::text[]))
                ORDER BY priority DESC, queued_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE tasks
            SET status = 'LEASED',
                worker_id = ?,
                lease_id = gen_random_uuid(),
                lease_expires_at = NOW() + (heartbeat_timeout_seconds || ' seconds')::INTERVAL,
                lease_version = lease_version + 1,
                updated_at = NOW()
            FROM claimable
            WHERE tasks.id = claimable.id
            RETURNING tasks.*;
            """;

        String typesArray = taskTypes == null ? null :
            "{" + String.join(",", taskTypes.stream().map(Enum::name).toList()) + "}";

        List<Task> result = jdbcTemplate.query(sql, taskRowMapper,
            typesArray, typesArray, workerId);

        return result.isEmpty() ? Optional.empty() : Optional.of(result.get(0));
    }

    @Override
    public List<Task> reclaimExpiredLeases() {
        String sql = """
            UPDATE tasks
            SET status = 'QUEUED',
                worker_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                lease_version = lease_version + 1,
                retry_count = retry_count + 1,
                queued_at = NOW(),
                updated_at = NOW()
            WHERE status IN ('LEASED', 'RUNNING')
              AND lease_expires_at < NOW()
            RETURNING *;
            """;

        return jdbcTemplate.query(sql, taskRowMapper);
    }

    @Override
    public void createBatchWithDependencies(List<Task> tasks, Map<UUID, List<UUID>> dependencies) {
        // Use JdbcTemplate batchUpdate for tasks
        String taskSql = """
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, payload,
                max_retries, retry_count, timeout_seconds, heartbeat_timeout_seconds,
                rate_limit_key, rate_limit_per_second, idempotency_key,
                created_at, updated_at, lease_version)
            VALUES (?, ?, ?, ?, 'PENDING', ?, ?::jsonb, ?, 0, ?, ?, ?, ?, ?, NOW(), NOW(), 0)
            """;

        for (Task task : tasks) {
            String payloadJson = serializeJson(task.getPayload());
            jdbcTemplate.update(taskSql,
                task.getId(), task.getWorkflowId(), task.getName(),
                task.getType().name(), task.getPriority(), payloadJson,
                task.getMaxRetries(), task.getTimeoutSeconds(),
                task.getHeartbeatTimeoutSeconds(),
                task.getRateLimitKey(), task.getRateLimitPerSecond(),
                task.getIdempotencyKey());
        }

        // Insert dependencies
        if (dependencies != null && !dependencies.isEmpty()) {
            String depSql = "INSERT INTO task_dependencies (task_id, depends_on_task_id) VALUES (?, ?)";
            for (var entry : dependencies.entrySet()) {
                for (UUID depId : entry.getValue()) {
                    jdbcTemplate.update(depSql, entry.getKey(), depId);
                }
            }
        }
    }

    @Override
    public List<UUID> getDependencies(UUID taskId) {
        return jdbcTemplate.queryForList(
            "SELECT depends_on_task_id FROM task_dependencies WHERE task_id = ?",
            UUID.class, taskId);
    }

    @Override
    public List<UUID> getDependents(UUID taskId) {
        return jdbcTemplate.queryForList(
            "SELECT task_id FROM task_dependencies WHERE depends_on_task_id = ?",
            UUID.class, taskId);
    }

    private String serializeJson(Map<String, Object> map) {
        if (map == null) return null;
        try {
            return objectMapper.writeValueAsString(map);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize JSON", e);
        }
    }
}
```

**Implementation procedure**:

1. Create `TaskRepositoryCustom` interface with the methods that need `JdbcTemplate` (complex CTE queries).

2. Create `TaskRepositoryCustomImpl` with `JdbcTemplate` for:
   - `claimTask` — MUST use `FOR UPDATE SKIP LOCKED`
   - `reclaimExpiredLeases` — UPDATE with RETURNING
   - `createBatchWithDependencies` — batch INSERT
   - `getDependencies`, `getDependents` — simple SELECT

3. Create `TaskRepository` extending `CrudRepository<Task, UUID>` and `TaskRepositoryCustom` for the combined interface.

4. Define `@Query` methods for simpler operations (startTask, completeTask, failTask, extendLease, findReadyTasks, etc.)

5. Write comprehensive `RowMapper<Task>` for mapping `ResultSet` → `Task` in the custom implementation.

**Coding requirements**:
- `claimTask` MUST use `FOR UPDATE SKIP LOCKED` — this is the core concurrency mechanism
- All lease-verified operations MUST check `lease_id` in the WHERE clause
- All status transitions MUST check current status in the WHERE clause
- Custom queries use `JdbcTemplate` (not Spring Data `@Query`) when they need CTE or RETURNING
- Return types from `@Modifying` queries must be `int` (affected row count) for optimistic concurrency checks
- JSON serialization for JSONB columns must use Jackson `ObjectMapper`

**Error/failure cases**:
- `claimTask` with no available tasks → return `Optional.empty()` (not an error)
- `completeTask` with expired lease → returns 0 (caller checks and throws ConflictException)
- `failTask` with expired lease → returns 0
- `startTask` with expired lease → returns 0

**Concurrency/race considerations**:
- `claimTask`: `SKIP LOCKED` prevents double-claim. If two requests call simultaneously, they get different tasks.
- `completeTask`/`failTask`: `lease_id` check prevents stale completion. Only the current lease holder can complete.
- `reclaimExpiredLeases`: Safe for concurrent execution (UPDATE with WHERE clause)

**Transaction/consistency requirements**:
- `createBatchWithDependencies` must run within a `@Transactional` boundary (called from service)
- `claimTask` is a single atomic UPDATE with CTE
- `completeTask` / `failTask` are single atomic UPDATEs

**Observability requirements**: None (handled at service/engine layer)

**Security requirements**:
- Parameterized queries only (JdbcTemplate handles this)

**Tests required**:
- `aegis-server/src/test/java/com/aegis/repository/TaskRepositoryTest.java` using `@SpringBootTest` + Testcontainers:
  - Test createBatchWithDependencies
  - Test claimTask returns a task and sets LEASED status
  - Test claimTask returns Optional.empty() when no tasks available
  - Test claimTask with two concurrent threads → different tasks claimed
  - Test completeTask with valid lease → SUCCEEDED (returns 1)
  - Test completeTask with invalid lease → returns 0
  - Test failTask with valid lease → FAILED
  - Test extendLease with valid lease → returns 1
  - Test extendLease with invalid lease → returns 0
  - Test reclaimExpiredLeases finds expired tasks
  - Test findReadyTasks respects dependencies
  - Test enqueueTasks transitions PENDING → QUEUED
  - Test countByStatusForWorkflow returns correct counts
  - Test cancelWorkflowTasks cancels non-terminal tasks

**Verification**:
```bash
cd aegis-server && ./mvnw test -Dtest="TaskRepositoryTest" -pl .
```

**Acceptance criteria**:
1. `claimTask` uses `SELECT FOR UPDATE SKIP LOCKED` (verify by examining SQL)
2. Two concurrent `claimTask` calls never return the same task
3. `completeTask` with wrong `leaseId` returns 0
4. `reclaimExpiredLeases` correctly identifies and resets expired tasks
5. `findReadyTasks` only returns tasks whose ALL dependencies are SUCCEEDED
6. All tests pass

**Definition of done**: TaskRepository is fully implemented with Spring Data JDBC interface + JdbcTemplate custom implementation, SKIP LOCKED claiming works correctly, and all tests pass.

**Explicitly forbidden behavior**:
- Do not use `SELECT ... FOR UPDATE` without `SKIP LOCKED` in `claimTask`
- Do not allow status transitions that bypass lease verification for LEASED/RUNNING tasks
- Do not return `null` from `claimTask` when no task is available — return `Optional.empty()`
- Do not use JPA/Hibernate — use Spring Data JDBC + JdbcTemplate only

---

### TASK-008: Repository Layer — Worker, Attempt, and Dead-Letter Repositories

**Title**: Implement worker, attempt, and dead-letter repository operations with Spring Data JDBC

**Objective**: Create Spring Data JDBC repositories for worker registration/health, task attempt history, and dead-letter queue.

**Why**: Workers need registration and health tracking. Attempts provide audit history. Dead-letter provides failure management.

**Prerequisites**: TASK-004, TASK-005

**Scope**:
- `aegis-server/src/main/java/com/aegis/repository/WorkerRepository.java`
- `aegis-server/src/main/java/com/aegis/repository/TaskAttemptRepository.java`
- `aegis-server/src/main/java/com/aegis/repository/DeadLetterRepository.java`
- `aegis-server/src/main/java/com/aegis/repository/IdempotencyRepository.java`

**Files / modules affected**:
- `aegis-server/src/main/java/com/aegis/repository/WorkerRepository.java`
- `aegis-server/src/main/java/com/aegis/repository/TaskAttemptRepository.java`
- `aegis-server/src/main/java/com/aegis/repository/DeadLetterRepository.java`
- `aegis-server/src/main/java/com/aegis/repository/IdempotencyRepository.java`

**Interfaces / contracts**:

```java
// aegis-server/src/main/java/com/aegis/repository/WorkerRepository.java
package com.aegis.repository;

import com.aegis.model.Worker;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface WorkerRepository extends CrudRepository<Worker, UUID> {

    @Query("SELECT * FROM workers WHERE status = :status ORDER BY registered_at DESC")
    List<Worker> findByStatus(@Param("status") String status);

    @Query("SELECT * FROM workers ORDER BY registered_at DESC")
    List<Worker> findAllOrdered();

    @Modifying
    @Query("UPDATE workers SET last_heartbeat_at = NOW() WHERE id = :id")
    int heartbeat(@Param("id") UUID id);

    @Modifying
    @Query("UPDATE workers SET status = 'OFFLINE' WHERE status = 'ACTIVE' AND last_heartbeat_at < NOW() - (:thresholdMs || ' milliseconds')::INTERVAL")
    int markStaleOffline(@Param("thresholdMs") long thresholdMs);

    @Query("SELECT COUNT(*) FROM workers WHERE status = 'ACTIVE'")
    int countActive();

    @Modifying
    @Query("UPDATE workers SET status = :status WHERE id = :id")
    int updateStatus(@Param("id") UUID id, @Param("status") String status);

    @Modifying
    @Query("UPDATE workers SET current_tasks = current_tasks + :delta WHERE id = :id")
    int updateCurrentTasks(@Param("id") UUID id, @Param("delta") int delta);
}
```

```java
// aegis-server/src/main/java/com/aegis/repository/TaskAttemptRepository.java
package com.aegis.repository;

import com.aegis.model.TaskAttempt;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TaskAttemptRepository extends CrudRepository<TaskAttempt, UUID> {

    @Query("SELECT * FROM task_attempts WHERE task_id = :taskId ORDER BY attempt_number ASC")
    List<TaskAttempt> findByTaskIdOrderByAttemptNumber(@Param("taskId") UUID taskId);

    @Query("SELECT * FROM task_attempts WHERE task_id = :taskId ORDER BY attempt_number DESC LIMIT 1")
    Optional<TaskAttempt> findLatestByTaskId(@Param("taskId") UUID taskId);

    @Query("SELECT COALESCE(MAX(attempt_number), 0) FROM task_attempts WHERE task_id = :taskId")
    int getMaxAttemptNumber(@Param("taskId") UUID taskId);
}
```

```java
// aegis-server/src/main/java/com/aegis/repository/DeadLetterRepository.java
package com.aegis.repository;

import com.aegis.model.DeadLetterEntry;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface DeadLetterRepository extends CrudRepository<DeadLetterEntry, UUID> {

    @Query("SELECT * FROM dead_letter_queue WHERE (:workflowId IS NULL OR workflow_id = :workflowId) ORDER BY dead_lettered_at DESC LIMIT :limit OFFSET :offset")
    List<DeadLetterEntry> findFiltered(@Param("workflowId") UUID workflowId, @Param("limit") int limit, @Param("offset") int offset);

    @Query("SELECT COUNT(*) FROM dead_letter_queue WHERE (:workflowId IS NULL OR workflow_id = :workflowId)")
    long countFiltered(@Param("workflowId") UUID workflowId);

    @Query("SELECT COUNT(*) FROM dead_letter_queue")
    long countTotal();
}
```

```java
// aegis-server/src/main/java/com/aegis/repository/IdempotencyRepository.java
package com.aegis.repository;

import com.aegis.model.IdempotencyKey;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.util.Optional;
import java.util.UUID;

public interface IdempotencyRepository extends CrudRepository<IdempotencyKey, UUID> {

    @Query("SELECT * FROM idempotency_keys WHERE idempotency_key = :key")
    Optional<IdempotencyKey> findByKey(@Param("key") String key);

    @Modifying
    @Query("DELETE FROM idempotency_keys WHERE expires_at < NOW()")
    int deleteExpired();
}
```

**Implementation procedure**:

1. Create `WorkerRepository` interface extending `CrudRepository<Worker, UUID>`:
   - `heartbeat`: UPDATE `last_heartbeat_at = NOW()` WHERE id
   - `markStaleOffline`: UPDATE status to OFFLINE where heartbeat too old
   - `countActive`: count ACTIVE workers
   - `updateCurrentTasks`: increment/decrement current task count

2. Create `TaskAttemptRepository` interface:
   - `findByTaskIdOrderByAttemptNumber`: ordered attempt history
   - `findLatestByTaskId`: most recent attempt
   - `getMaxAttemptNumber`: for generating next attempt number

3. Create `DeadLetterRepository` interface:
   - `findFiltered`: paginated list with optional workflow filter
   - `countFiltered`: total count for pagination

4. Create `IdempotencyRepository` interface:
   - `findByKey`: lookup by idempotency key string
   - `deleteExpired`: cleanup expired keys

**Coding requirements**:
- Same patterns as TASK-006 and TASK-007
- Use `@Query` for all custom queries
- Return `int` from `@Modifying` queries to check affected row count
- Use `Optional` for single-record lookups that may not exist

**Error/failure cases**:
- `findById` not found → `Optional.empty()`
- `heartbeat` for non-existent worker → returns 0
- `deleteById` for non-existent record → no error (CrudRepository standard)

**Concurrency/race considerations**:
- `markStaleOffline` may race with a worker's heartbeat. This is acceptable — if the heartbeat just arrived, the next call won't affect it.
- `updateCurrentTasks` with `+` delta is atomic in PostgreSQL

**Transaction/consistency requirements**: Individual operations are auto-commit.

**Observability requirements**: None

**Security requirements**: Parameterized queries only (handled by Spring Data)

**Tests required**:
- Worker repository tests: `save()` → `findById()`, `findAllOrdered()`, `heartbeat`, `markStaleOffline`
- Attempt repository tests: `save()` → `findByTaskIdOrderByAttemptNumber` → `findLatestByTaskId`
- Dead-letter repository tests: `save()` → `findFiltered` → `deleteById`
- Idempotency repository tests: `save()` → `findByKey` → `deleteExpired`

**Verification**:
```bash
cd aegis-server && ./mvnw test -Dtest="WorkerRepositoryTest,TaskAttemptRepositoryTest,DeadLetterRepositoryTest,IdempotencyRepositoryTest" -pl .
```

**Acceptance criteria**:
1. Worker registration and retrieval works
2. `markStaleOffline` correctly marks workers as OFFLINE based on threshold
3. Attempt history is correctly ordered by attempt number
4. Dead-letter entries can be created, listed, and deleted
5. Idempotency keys can be stored, retrieved, and cleaned up
6. All tests pass

**Definition of done**: All four repository interfaces are complete with passing tests.

**Explicitly forbidden behavior**:
- Do not add business logic to the repository layer (e.g., retry decisions)
- Do not write manual implementation classes — Spring Data JDBC generates them
- Do not use soft deletes for worker deregistration (use hard DELETE via `deleteById`)

---

### TASK-009: Configuration Management

**Title**: Implement configuration for both Java server (Spring Boot) and Go worker (envconfig)

**Objective**: Create the configuration module for both components: Spring Boot's `application.yml` + `@ConfigurationProperties` for the server, and `envconfig` for the Go worker.

**Why**: All components need configuration. Spring Boot uses `application.yml` with profiles. Go workers use environment variables following 12-factor principles.

**Prerequisites**: TASK-001

**Scope**:
- `aegis-server/src/main/java/com/aegis/config/AegisProperties.java` — Custom configuration properties
- `aegis-worker/internal/config/config.go` — Go worker configuration

**Files / modules affected**:
- `aegis-server/src/main/java/com/aegis/config/AegisProperties.java`
- `aegis-server/src/main/resources/application.yml` (already created, verify completeness)
- `aegis-worker/internal/config/config.go`
- `aegis-worker/go.mod` (add envconfig dependency)

**Interfaces / contracts**:

```java
// aegis-server/src/main/java/com/aegis/config/AegisProperties.java
package com.aegis.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "aegis")
public record AegisProperties(
    SchedulerProperties scheduler,
    MonitorProperties monitor
) {
    public record SchedulerProperties(long interval) {}

    public record MonitorProperties(
        long interval,
        long workerOfflineThreshold
    ) {}
}
```

```go
// aegis-worker/internal/config/config.go
package config

import (
    "time"
    "github.com/kelseyhightower/envconfig"
)

type Config struct {
    ServerURL         string        `envconfig:"AEGIS_SERVER_URL" default:"http://localhost:8080"`
    WorkerName        string        `envconfig:"AEGIS_WORKER_NAME" default:"worker"`
    MaxConcurrency    int           `envconfig:"AEGIS_WORKER_MAX_CONCURRENCY" default:"5"`
    PollInterval      time.Duration `envconfig:"AEGIS_WORKER_POLL_INTERVAL" default:"1s"`
    HeartbeatInterval time.Duration `envconfig:"AEGIS_WORKER_HEARTBEAT_INTERVAL" default:"10s"`
    TaskTypes         string        `envconfig:"AEGIS_WORKER_TASK_TYPES" default:"STANDARD,AGENT,APPROVAL"`
    ShutdownTimeout   time.Duration `envconfig:"AEGIS_WORKER_SHUTDOWN_TIMEOUT" default:"30s"`
    LLMProvider       string        `envconfig:"AEGIS_LLM_PROVIDER" default:"mock"`
    LLMApiKey         string        `envconfig:"AEGIS_LLM_API_KEY" default:""`
    LLMModel          string        `envconfig:"AEGIS_LLM_MODEL" default:"gpt-4"`
    LogLevel          string        `envconfig:"AEGIS_LOG_LEVEL" default:"info"`
}

func Load() (*Config, error) {
    var cfg Config
    if err := envconfig.Process("", &cfg); err != nil {
        return nil, fmt.Errorf("loading config: %w", err)
    }
    return &cfg, nil
}
```

**Implementation procedure**:

1. Create `aegis-server/src/main/java/com/aegis/config/AegisProperties.java`:
   - Use `@ConfigurationProperties(prefix = "aegis")` for type-safe configuration
   - Use Java records for immutable nested properties
   - Add `@EnableConfigurationProperties(AegisProperties.class)` to main application class

2. Verify `application.yml` has all necessary properties:
   ```yaml
   aegis:
     scheduler:
       interval: 5000      # ms
     monitor:
       interval: 10000     # ms
       worker-offline-threshold: 60000  # ms
   ```

3. Add Go worker dependency:
   ```bash
   cd aegis-worker && go get github.com/kelseyhightower/envconfig
   ```

4. Create `aegis-worker/internal/config/config.go` with envconfig tags and defaults.

5. Create config tests for both languages.

**Coding requirements**:
- Java server uses `@ConfigurationProperties` with records (not `@Value` annotations)
- Go worker uses `github.com/kelseyhightower/envconfig`
- All fields must have sensible defaults
- Go worker must not log API keys or passwords

**Error/failure cases**:
- Missing required fields without defaults → error at startup
- Invalid duration format → error from envconfig / Spring Boot

**Concurrency/race considerations**: None (loaded once at startup)

**Transaction/consistency requirements**: None

**Observability requirements**:
- Spring Boot auto-logs loaded properties at startup
- Go worker must not expose API keys in logs

**Security requirements**:
- API keys must never be logged

**Tests required**:
- Java: `@SpringBootTest` with test properties → verify `AegisProperties` binds correctly
- Go: Test `Load()` with default values and custom env vars

**Verification**:
```bash
# Java
cd aegis-server && ./mvnw test -Dtest="AegisPropertiesTest" -pl .

# Go
cd aegis-worker && go test ./internal/config/... -v
```

**Acceptance criteria**:
1. `AegisProperties` binds correctly from `application.yml`
2. Go worker `Load()` returns config with correct defaults
3. Environment variable overrides work in both languages
4. API keys are not logged
5. All tests pass

**Definition of done**: Configuration is implemented for both Java server and Go worker with tests passing.

**Explicitly forbidden behavior**:
- Do not use YAML/TOML config files for the Go worker — environment variables only
- Do not use `@Value` annotations in Java — use `@ConfigurationProperties`
- Do not log raw database URLs or API keys

---

## Phase 2: API Server & Core Handlers

### Phase 2 Exit Gate

**Required completed tasks**: TASK-010 through TASK-016

**Integration check**:
- Server starts and serves HTTP on configured port
- `curl http://localhost:8080/actuator/health` returns 200
- `curl http://localhost:8080/api/v1/health` returns 200
- Workflow CRUD endpoints work via curl
- Task listing endpoint works
- Worker registration endpoint works
- Request validation returns proper error messages
- `cd aegis-server && ./mvnw test` passes

---

### TASK-010: Spring Boot Server Foundation

**Title**: Configure the Spring Boot server with middleware, error handling, and basic endpoints

**Objective**: Set up the complete Spring Boot server infrastructure: global exception handler, request ID filter, structured logging, CORS config, and health endpoint.

**Why**: All API endpoints depend on the server infrastructure. The global exception handler, request ID, and CORS are cross-cutting concerns.

**Prerequisites**: TASK-006, TASK-007, TASK-008, TASK-009

**Scope**:
- `aegis-server/src/main/java/com/aegis/config/WebConfig.java` — CORS and web configuration
- `aegis-server/src/main/java/com/aegis/config/SchedulingConfig.java` — Enable scheduling for engine
- `aegis-server/src/main/java/com/aegis/exception/GlobalExceptionHandler.java` — `@ControllerAdvice`
- `aegis-server/src/main/java/com/aegis/exception/NotFoundException.java`
- `aegis-server/src/main/java/com/aegis/exception/ConflictException.java`
- `aegis-server/src/main/java/com/aegis/exception/ValidationException.java`
- `aegis-server/src/main/java/com/aegis/exception/LeaseExpiredException.java`
- `aegis-server/src/main/java/com/aegis/dto/response/ErrorResponse.java`
- `aegis-server/src/main/java/com/aegis/controller/HealthController.java`
- Filter for request ID injection

**Files / modules affected**:
- All files listed in scope above
- `AegisServerApplication.java` (add `@EnableScheduling`, `@EnableConfigurationProperties`)

**Interfaces / contracts**:

```java
// aegis-server/src/main/java/com/aegis/dto/response/ErrorResponse.java
package com.aegis.dto.response;

public record ErrorResponse(
    String code,
    String message,
    Object details
) {}
```

```java
// aegis-server/src/main/java/com/aegis/exception/NotFoundException.java
package com.aegis.exception;

public class NotFoundException extends RuntimeException {
    public NotFoundException(String message) { super(message); }
}
```

```java
// aegis-server/src/main/java/com/aegis/exception/ConflictException.java
package com.aegis.exception;

public class ConflictException extends RuntimeException {
    private final String code;
    public ConflictException(String code, String message) {
        super(message);
        this.code = code;
    }
    public String getCode() { return code; }
}
```

```java
// aegis-server/src/main/java/com/aegis/exception/LeaseExpiredException.java
package com.aegis.exception;

public class LeaseExpiredException extends ConflictException {
    public LeaseExpiredException(String message) {
        super("LEASE_EXPIRED", message);
    }
}
```

```java
// aegis-server/src/main/java/com/aegis/exception/ValidationException.java
package com.aegis.exception;

import java.util.List;

public class ValidationException extends RuntimeException {
    private final List<String> errors;
    public ValidationException(String message, List<String> errors) {
        super(message);
        this.errors = errors;
    }
    public List<String> getErrors() { return errors; }
}
```

```java
// aegis-server/src/main/java/com/aegis/exception/GlobalExceptionHandler.java
package com.aegis.exception;

import com.aegis.dto.response.ErrorResponse;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(NotFoundException.class)
    public ResponseEntity<ErrorResponse> handleNotFound(NotFoundException e) {
        return ResponseEntity.status(404)
            .body(new ErrorResponse("NOT_FOUND", e.getMessage(), null));
    }

    @ExceptionHandler(ConflictException.class)
    public ResponseEntity<ErrorResponse> handleConflict(ConflictException e) {
        return ResponseEntity.status(409)
            .body(new ErrorResponse(e.getCode(), e.getMessage(), null));
    }

    @ExceptionHandler(ValidationException.class)
    public ResponseEntity<ErrorResponse> handleValidation(ValidationException e) {
        return ResponseEntity.status(400)
            .body(new ErrorResponse("VALIDATION_ERROR", e.getMessage(), e.getErrors()));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ErrorResponse> handleMethodArgNotValid(MethodArgumentNotValidException e) {
        List<String> errors = e.getBindingResult().getFieldErrors().stream()
            .map(f -> f.getField() + ": " + f.getDefaultMessage())
            .toList();
        return ResponseEntity.status(400)
            .body(new ErrorResponse("VALIDATION_ERROR", "Request validation failed", errors));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> handleGeneric(Exception e) {
        return ResponseEntity.status(500)
            .body(new ErrorResponse("INTERNAL_ERROR", "An internal error occurred", null));
    }
}
```

```java
// aegis-server/src/main/java/com/aegis/controller/HealthController.java
package com.aegis.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
public class HealthController {

    @GetMapping("/api/v1/health")
    public ResponseEntity<Map<String, Object>> health() {
        return ResponseEntity.ok(Map.of(
            "status", "healthy",
            "service", "aegis-server",
            "version", "1.0.0"
        ));
    }
}
```

**Implementation procedure**:

1. Create all exception classes in `com.aegis.exception` package.

2. Create `GlobalExceptionHandler` with `@RestControllerAdvice` handling all exception types.

3. Create `ErrorResponse` record in `com.aegis.dto.response` package.

4. Create `HealthController` with `/api/v1/health` endpoint.

5. Create `WebConfig` for CORS (allow all origins for development):
   ```java
   @Configuration
   public class WebConfig implements WebMvcConfigurer {
       @Override
       public void addCorsMappings(CorsRegistry registry) {
           registry.addMapping("/**")
               .allowedOrigins("*")
               .allowedMethods("GET", "POST", "PUT", "DELETE", "PATCH");
       }
   }
   ```

6. Create `SchedulingConfig`:
   ```java
   @Configuration
   @EnableScheduling
   public class SchedulingConfig {}
   ```

7. Create a `RequestIdFilter` (Servlet filter) that generates a UUID request ID and adds it to MDC for structured logging:
   ```java
   @Component
   @Order(1)
   public class RequestIdFilter extends OncePerRequestFilter {
       @Override
       protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain) {
           String requestId = UUID.randomUUID().toString();
           MDC.put("requestId", requestId);
           response.setHeader("X-Request-ID", requestId);
           try { chain.doFilter(request, response); }
           finally { MDC.clear(); }
       }
   }
   ```

8. Update `AegisServerApplication.java`:
   ```java
   @SpringBootApplication
   @EnableConfigurationProperties(AegisProperties.class)
   public class AegisServerApplication { ... }
   ```

**Coding requirements**:
- Use `@RestControllerAdvice` for global exception handling (not per-controller try/catch)
- Use MDC for request ID propagation in logs
- Health endpoint must return JSON with `status: "healthy"`
- Do not expose stack traces in error responses
- Use `@Order(1)` on the request ID filter to ensure it runs first

**Error/failure cases**:
- NotFoundException → 404 with `NOT_FOUND` code
- ConflictException → 409 with specific code (e.g., `LEASE_EXPIRED`)
- ValidationException → 400 with field-level errors list
- MethodArgumentNotValidException → 400 with Bean Validation errors
- Unhandled Exception → 500 with generic message (no stack trace)

**Concurrency/race considerations**: Spring MVC with Virtual Threads handles concurrency automatically

**Transaction/consistency requirements**: None (infrastructure setup)

**Observability requirements**:
- Request ID in every log line via MDC
- `X-Request-ID` header in every response
- Structured JSON logging via Logback

**Security requirements**:
- No stack traces in production error responses
- CORS configured for development (restrict in production)

**Tests required**:
- Test `HealthController` returns 200 with correct body
- Test `GlobalExceptionHandler` maps each exception to correct HTTP status
- Test request ID filter adds `X-Request-ID` header

**Verification**:
```bash
# Start server
cd aegis-server && ./mvnw spring-boot:run

# Test health
curl -i http://localhost:8080/api/v1/health
# Should return 200 with {"status":"healthy","service":"aegis-server","version":"1.0.0"}

# Test actuator health
curl http://localhost:8080/actuator/health
# Should return {"status":"UP"}

# Verify X-Request-ID header
curl -v http://localhost:8080/api/v1/health 2>&1 | grep X-Request-ID
```

**Acceptance criteria**:
1. Server starts on configured port (8080)
2. `/api/v1/health` returns 200 with JSON body
3. `/actuator/health` returns Spring Boot health status
4. Every response has `X-Request-ID` header
5. 404 errors return proper JSON error response
6. Unhandled exceptions return 500 without stack trace
7. Tests pass

**Definition of done**: Spring Boot server infrastructure is complete with exception handling, request ID, CORS, scheduling, and health endpoints.

**Explicitly forbidden behavior**:
- Do not use chi router — Spring Boot MVC provides the router
- Do not write custom HTTP server code — use Spring Boot auto-configuration
- Do not return stack traces in any error response
- Do not use `@Controller` — use `@RestController` for all controllers

---

### TASK-011: Workflow API Endpoints

**Title**: Implement workflow CRUD and lifecycle REST controllers

**Objective**: Create the workflow service layer and REST controller for workflow creation, listing, retrieval, start, and cancel operations.

**Why**: Workflows are the primary user-facing resource. All other operations depend on workflows existing.

**Prerequisites**: TASK-010

**Scope**:
- `aegis-server/src/main/java/com/aegis/service/WorkflowService.java` — Business logic
- `aegis-server/src/main/java/com/aegis/controller/WorkflowController.java` — REST endpoints
- `aegis-server/src/main/java/com/aegis/dto/request/CreateWorkflowRequest.java`
- `aegis-server/src/main/java/com/aegis/dto/request/CreateTaskRequest.java`
- `aegis-server/src/main/java/com/aegis/dto/response/WorkflowResponse.java`
- `aegis-server/src/main/java/com/aegis/dto/response/WorkflowDetailResponse.java`

**Files / modules affected**:
- All files listed in scope

**Interfaces / contracts**:

```java
// aegis-server/src/main/java/com/aegis/dto/request/CreateWorkflowRequest.java
package com.aegis.dto.request;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.util.List;
import java.util.Map;

public record CreateWorkflowRequest(
    @NotBlank @Size(max = 255) String name,
    String description,
    @Min(0) @Max(100) int priority,
    Map<String, Object> metadata,
    @NotEmpty @Valid List<CreateTaskRequest> tasks
) {}
```

```java
// aegis-server/src/main/java/com/aegis/dto/request/CreateTaskRequest.java
package com.aegis.dto.request;

import jakarta.validation.constraints.*;
import java.util.List;
import java.util.Map;

public record CreateTaskRequest(
    @NotBlank @Size(max = 255) String name,
    String type,                    // STANDARD, AGENT, APPROVAL — defaults to STANDARD
    Map<String, Object> payload,
    List<String> dependsOn,         // task names within this workflow
    @Min(0) int maxRetries,         // default 3
    @Min(1) int timeoutSeconds,     // default 300
    @Min(5) int heartbeatTimeoutSeconds,  // default 30
    String rateLimitKey,
    Integer rateLimitPerSecond,
    String idempotencyKey,
    Integer priority               // defaults to workflow priority
) {}
```

```java
// aegis-server/src/main/java/com/aegis/dto/response/WorkflowResponse.java
package com.aegis.dto.response;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record WorkflowResponse(
    UUID id, String name, String description, String status,
    int priority, Map<String, Object> metadata,
    Instant createdAt, Instant updatedAt, Instant startedAt, Instant completedAt,
    int totalTasks
) {}
```

```java
// aegis-server/src/main/java/com/aegis/dto/response/WorkflowDetailResponse.java
package com.aegis.dto.response;

import java.util.List;
import java.util.Map;

public record WorkflowDetailResponse(
    WorkflowResponse workflow,
    List<TaskResponse> tasks,
    Map<String, Integer> taskStatusCounts
) {}
```

```java
// aegis-server/src/main/java/com/aegis/service/WorkflowService.java
package com.aegis.service;

import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class WorkflowService {

    private final WorkflowRepository workflowRepository;
    private final TaskRepository taskRepository;

    @Transactional
    public WorkflowDetailResponse createWorkflow(CreateWorkflowRequest request) {
        // 1. Validate task names unique
        // 2. Validate dependsOn references exist
        // 3. Validate DAG (placeholder — full implementation in Phase 6)
        // 4. Create Workflow entity, save
        // 5. Create Task entities with generated UUIDs
        // 6. Create task_dependencies entries
        // 7. Return response
    }

    public WorkflowDetailResponse getWorkflow(UUID id) { ... }
    public Page<WorkflowResponse> listWorkflows(String status, int limit, int offset) { ... }

    @Transactional
    public WorkflowResponse startWorkflow(UUID id) { ... }

    @Transactional
    public WorkflowResponse cancelWorkflow(UUID id) { ... }
}
```

```java
// aegis-server/src/main/java/com/aegis/controller/WorkflowController.java
package com.aegis.controller;

@RestController
@RequestMapping("/api/v1/workflows")
@RequiredArgsConstructor
public class WorkflowController {

    @PostMapping
    public ResponseEntity<WorkflowDetailResponse> createWorkflow(
        @Valid @RequestBody CreateWorkflowRequest request) {
        return ResponseEntity.status(201).body(workflowService.createWorkflow(request));
    }

    @GetMapping
    public ResponseEntity<List<WorkflowResponse>> listWorkflows(
        @RequestParam(required = false) String status,
        @RequestParam(defaultValue = "20") int limit,
        @RequestParam(defaultValue = "0") int offset) { ... }

    @GetMapping("/{id}")
    public ResponseEntity<WorkflowDetailResponse> getWorkflow(@PathVariable UUID id) { ... }

    @PostMapping("/{id}/start")
    public ResponseEntity<WorkflowResponse> startWorkflow(@PathVariable UUID id) { ... }

    @PostMapping("/{id}/cancel")
    public ResponseEntity<WorkflowResponse> cancelWorkflow(@PathVariable UUID id) { ... }
}
```

**Implementation procedure**:

1. Create all DTO records in `com.aegis.dto.request` and `com.aegis.dto.response` packages.

2. Create `WorkflowService` with `@Service` annotation:
   - `createWorkflow`: `@Transactional` — validate, create workflow, create tasks, create dependencies
   - `getWorkflow`: fetch workflow + tasks + status counts
   - `listWorkflows`: paginated listing with status filter
   - `startWorkflow`: CREATED → RUNNING, enqueue root tasks (root task scheduling added in Phase 6)
   - `cancelWorkflow`: cancel all non-terminal tasks, set workflow to CANCELLED

3. Create `WorkflowController` with `@RestController`:
   - Use `@Valid @RequestBody` for input validation
   - Return `ResponseEntity` with appropriate status codes
   - Delegate all logic to `WorkflowService`

4. Validation in `createWorkflow`:
   - Task names must be unique within the workflow
   - `dependsOn` must reference existing task names within the workflow
   - Task type defaults to STANDARD if not specified
   - Task priority defaults to workflow priority if not specified
   - maxRetries defaults to 3, timeoutSeconds to 300, heartbeatTimeoutSeconds to 30

**Coding requirements**:
- Use `@Valid @RequestBody` for Bean Validation
- Use `@Transactional` on service methods that modify multiple tables
- Return 201 for creation, 200 for success
- Throw `NotFoundException` for missing workflows → global handler returns 404
- Throw `ConflictException` for invalid state transitions → global handler returns 409
- Use records for DTOs (immutable, auto-generated equals/hashCode/toString)

**Error/failure cases**:
- Duplicate task names → `ValidationException` → 400
- Invalid `dependsOn` reference → `ValidationException` → 400
- Workflow not found → `NotFoundException` → 404
- Start already-running workflow → `ConflictException` → 409
- Cancel already-completed workflow → `ConflictException` → 409

**Concurrency/race considerations**:
- `startWorkflow` uses `setStarted` which checks `status = 'CREATED'` — concurrent starts are safe
- `createWorkflow` is transactional — concurrent creates are isolated

**Transaction/consistency requirements**:
- `createWorkflow` MUST be `@Transactional` — atomically creates workflow + tasks + dependencies
- `startWorkflow` MUST be `@Transactional` — atomically sets RUNNING + enqueues root tasks
- `cancelWorkflow` MUST be `@Transactional` — atomically cancels tasks + sets workflow status

**Observability requirements**:
- Log workflow creation with ID and name
- Log workflow state transitions

**Security requirements**: None

**Tests required**:
- Test create workflow → 201 with valid response
- Test create workflow with invalid data → 400
- Test get workflow → 200
- Test get non-existent workflow → 404
- Test list workflows with status filter
- Test start workflow → status changes to RUNNING
- Test start already-running workflow → 409
- Test cancel workflow → all non-terminal tasks CANCELLED

**Verification**:
```bash
# Start server with DB
docker compose up -d postgres redis
cd aegis-server && ./mvnw spring-boot:run

# Create workflow
curl -X POST http://localhost:8080/api/v1/workflows \
  -H "Content-Type: application/json" \
  -d '{"name":"test","tasks":[{"name":"task-1"},{"name":"task-2","dependsOn":["task-1"]}]}'

# List workflows
curl http://localhost:8080/api/v1/workflows

# Get workflow
curl http://localhost:8080/api/v1/workflows/{id}

# Start workflow
curl -X POST http://localhost:8080/api/v1/workflows/{id}/start
```

**Acceptance criteria**:
1. `POST /api/v1/workflows` with valid body returns 201 with workflow + tasks
2. Duplicate task names → 400
3. Invalid dependency reference → 400
4. `GET /api/v1/workflows` returns paginated list
5. `POST /api/v1/workflows/{id}/start` sets status to RUNNING
6. Workflow creation is atomic (all-or-nothing)
7. Tests pass

**Definition of done**: Workflow CRUD and lifecycle endpoints are functional with validation and error handling.

**Explicitly forbidden behavior**:
- Do not put business logic in the controller — delegate to service
- Do not catch exceptions in the controller — let GlobalExceptionHandler handle them
- Do not use positional parameters in SQL — Spring Data handles named params

---

### TASK-012: Task State Machine Implementation

**Title**: Implement task state machine with transition validation

**Objective**: Create the state machine that enforces valid task status transitions.

**Why**: The state machine is the correctness backbone. Invalid transitions must be prevented at the service layer before any database updates.

**Prerequisites**: TASK-010

**Scope**:
- `aegis-server/src/main/java/com/aegis/engine/StateMachine.java`

**Files / modules affected**:
- `aegis-server/src/main/java/com/aegis/engine/StateMachine.java`

**Interfaces / contracts**:

```java
// aegis-server/src/main/java/com/aegis/engine/StateMachine.java
package com.aegis.engine;

import com.aegis.model.enums.TaskStatus;
import java.util.Map;
import java.util.Set;

public class StateMachine {

    private static final Map<TaskStatus, Set<TaskStatus>> VALID_TRANSITIONS = Map.of(
        TaskStatus.PENDING,       Set.of(TaskStatus.QUEUED, TaskStatus.CANCELLED),
        TaskStatus.QUEUED,        Set.of(TaskStatus.LEASED, TaskStatus.CANCELLED),
        TaskStatus.LEASED,        Set.of(TaskStatus.RUNNING, TaskStatus.QUEUED),  // QUEUED = lease expiry recovery
        TaskStatus.RUNNING,       Set.of(TaskStatus.SUCCEEDED, TaskStatus.FAILED, TaskStatus.TIMED_OUT, TaskStatus.QUEUED),
        TaskStatus.FAILED,        Set.of(TaskStatus.QUEUED, TaskStatus.DEAD_LETTERED),  // QUEUED = retry
        TaskStatus.TIMED_OUT,     Set.of(TaskStatus.QUEUED, TaskStatus.DEAD_LETTERED),
        TaskStatus.SUCCEEDED,     Set.of(),
        TaskStatus.DEAD_LETTERED, Set.of(),
        TaskStatus.CANCELLED,     Set.of()
    );

    public static boolean isValidTransition(TaskStatus from, TaskStatus to) {
        return VALID_TRANSITIONS.getOrDefault(from, Set.of()).contains(to);
    }

    public static void validateTransition(TaskStatus from, TaskStatus to) {
        if (!isValidTransition(from, to)) {
            throw new IllegalStateException(
                "Invalid task state transition: " + from + " → " + to);
        }
    }

    public static Set<TaskStatus> validTransitionsFrom(TaskStatus from) {
        return VALID_TRANSITIONS.getOrDefault(from, Set.of());
    }
}
```

**Implementation procedure**:

1. Create `StateMachine` class with the transition map as shown above.
2. `isValidTransition`: check if `to` is in the valid transitions set for `from`.
3. `validateTransition`: throw `IllegalStateException` if invalid.
4. `validTransitionsFrom`: return the set of valid next states.
5. Write comprehensive unit tests.

**Coding requirements**:
- `VALID_TRANSITIONS` must be an unmodifiable `Map<TaskStatus, Set<TaskStatus>>`
- Terminal states (SUCCEEDED, DEAD_LETTERED, CANCELLED) must have empty transition sets
- `LEASED → QUEUED` must be valid (lease expiry recovery)
- `RUNNING → QUEUED` must be valid (heartbeat timeout recovery)
- `FAILED → QUEUED` must be valid (retry)
- `QUEUED → SUCCEEDED` must be INVALID (must go through LEASED → RUNNING)

**Error/failure cases**:
- Invalid transition → `IllegalStateException` with descriptive message

**Tests required**:
- `aegis-server/src/test/java/com/aegis/engine/StateMachineTest.java`:
  - Test every valid transition returns true
  - Test `QUEUED → SUCCEEDED` is invalid (skips LEASED/RUNNING)
  - Test `SUCCEEDED → *` all invalid (terminal)
  - Test `DEAD_LETTERED → *` all invalid (terminal)
  - Test `CANCELLED → *` all invalid (terminal)
  - Test `RUNNING → QUEUED` is valid (recovery)
  - Test `FAILED → QUEUED` is valid (retry)

**Verification**:
```bash
cd aegis-server && ./mvnw test -Dtest="StateMachineTest" -pl .
```

**Acceptance criteria**:
1. Every valid transition from the blueprint returns `true`
2. `QUEUED → SUCCEEDED` is invalid
3. Terminal states have no valid outgoing transitions
4. `RUNNING → QUEUED` is valid (lease expiry recovery)
5. `FAILED → QUEUED` is valid (retry)
6. All tests pass

**Definition of done**: State machine is implemented and all transitions match the blueprint exactly.

**Explicitly forbidden behavior**:
- Do not add transitions not in the blueprint
- Do not make terminal states non-terminal
- Do not make the transition map mutable

---

### TASK-013: Task & Worker API Endpoints

**Title**: Implement task lifecycle and worker communication endpoints

**Objective**: Create the REST endpoints that workers call: claim, start, complete, fail, heartbeat, and worker registration.

**Why**: Workers need these endpoints to participate in the execution lifecycle.

**Prerequisites**: TASK-011

**Scope**:
- `aegis-server/src/main/java/com/aegis/service/TaskService.java`
- `aegis-server/src/main/java/com/aegis/service/WorkerRegistryService.java`
- `aegis-server/src/main/java/com/aegis/controller/TaskController.java`
- `aegis-server/src/main/java/com/aegis/controller/WorkerController.java`
- DTOs for all requests/responses

**Files / modules affected**:
- `aegis-server/src/main/java/com/aegis/service/TaskService.java`
- `aegis-server/src/main/java/com/aegis/service/WorkerRegistryService.java`
- `aegis-server/src/main/java/com/aegis/controller/TaskController.java`
- `aegis-server/src/main/java/com/aegis/controller/WorkerController.java`
- `aegis-server/src/main/java/com/aegis/dto/request/ClaimTaskRequest.java`
- `aegis-server/src/main/java/com/aegis/dto/request/StartTaskRequest.java`
- `aegis-server/src/main/java/com/aegis/dto/request/CompleteTaskRequest.java`
- `aegis-server/src/main/java/com/aegis/dto/request/FailTaskRequest.java`
- `aegis-server/src/main/java/com/aegis/dto/request/HeartbeatTaskRequest.java`
- `aegis-server/src/main/java/com/aegis/dto/request/RegisterWorkerRequest.java`
- `aegis-server/src/main/java/com/aegis/dto/response/TaskResponse.java`
- `aegis-server/src/main/java/com/aegis/dto/response/WorkerResponse.java`
- `aegis-server/src/main/java/com/aegis/dto/response/HeartbeatResponse.java`
- `aegis-server/src/main/java/com/aegis/dto/response/ClaimTaskResponse.java`

**Interfaces / contracts**:

```java
// TaskController endpoints
@RestController
@RequestMapping("/api/v1/tasks")
public class TaskController {
    @GetMapping("/{id}")                           // Get task details
    @GetMapping("/{id}/attempts")                  // Get attempt history
    @PostMapping("/claim")                         // Worker claims task  → 200 with task or 204
    @PostMapping("/{id}/start")                    // Worker starts task  → 200 or 409
    @PostMapping("/{id}/complete")                 // Worker completes    → 200 or 409
    @PostMapping("/{id}/fail")                     // Worker fails        → 200 or 409
    @PostMapping("/{id}/heartbeat")                // Worker heartbeats   → 200 or 409
    @PostMapping("/{id}/approve")                  // External approves   → 200
    @PostMapping("/{id}/reject")                   // External rejects    → 200
}
```

```java
// WorkerController endpoints
@RestController
@RequestMapping("/api/v1/workers")
public class WorkerController {
    @PostMapping("/register")                      // Register worker     → 201
    @PostMapping("/{id}/heartbeat")                // Worker heartbeat    → 200
    @DeleteMapping("/{id}")                        // Deregister worker   → 204
    @GetMapping                                    // List workers        → 200
}
```

```java
// Key DTOs
public record ClaimTaskRequest(@NotNull UUID workerId, List<String> taskTypes) {}
public record CompleteTaskRequest(@NotNull UUID leaseId, Map<String, Object> result) {}
public record FailTaskRequest(@NotNull UUID leaseId, @NotBlank String errorMessage) {}
public record HeartbeatTaskRequest(@NotNull UUID leaseId) {}
public record RegisterWorkerRequest(@NotBlank String name, List<String> capabilities, @Min(1) int maxConcurrency) {}
public record HeartbeatResponse(boolean cancelled) {}
```

**Implementation procedure**:

1. Create all request/response DTOs as records with Bean Validation annotations.

2. Create `TaskService`:
   - `claimTask(UUID workerId, List<TaskType> types)`: delegates to repository's `claimTask`
   - `startTask(UUID taskId, UUID leaseId)`: calls repository, creates attempt record
   - `completeTask(UUID taskId, UUID leaseId, Map result)`: calls repository, updates attempt
   - `failTask(UUID taskId, UUID leaseId, String error)`: calls repository, updates attempt
   - `heartbeatTask(UUID taskId, UUID leaseId)`: extends lease, returns `HeartbeatResponse`
   - All lease-failed operations throw `LeaseExpiredException`

3. Create `WorkerRegistryService`:
   - `register(RegisterWorkerRequest)`: create and save worker with ACTIVE status
   - `heartbeat(UUID id)`: update last_heartbeat_at
   - `deregister(UUID id)`: delete worker

4. Create `TaskController` and `WorkerController` delegating to services.

5. `claimTask` endpoint returns 200 with task body if claimed, or 204 (No Content) if no task available.

**Coding requirements**:
- Use `@Valid @RequestBody` for input validation
- `claimTask` returns 200 with task OR 204 with no body — not 404
- All lease operations check affected row count; if 0, throw `LeaseExpiredException`
- Attempt records MUST be created for start/complete/fail
- Worker ID is server-generated UUID (not client-provided)

**Error/failure cases**:
- Claim with no available tasks → 204 No Content
- Complete with wrong lease_id → 409 `LEASE_EXPIRED`
- Start with wrong lease_id → 409 `LEASE_EXPIRED`
- Heartbeat with wrong lease_id → 409 `LEASE_EXPIRED`
- Task not found → 404

**Concurrency/race considerations**:
- SKIP LOCKED in `claimTask` prevents double-claim
- Lease verification prevents stale completion

**Transaction/consistency requirements**:
- `startTask`: atomic (update task + create attempt)
- `completeTask`: atomic (update task + update attempt)
- Must be `@Transactional`

**Tests required**:
- TaskController: claim → 200/204, start → 200/409, complete → 200/409, fail → 200/409, heartbeat → 200/409
- WorkerController: register → 201, heartbeat → 200, deregister → 204, list → 200

**Verification**:
```bash
# Register worker
curl -X POST http://localhost:8080/api/v1/workers/register \
  -H "Content-Type: application/json" \
  -d '{"name":"worker-1","capabilities":["STANDARD"],"maxConcurrency":5}'

# Claim task
curl -X POST http://localhost:8080/api/v1/tasks/claim \
  -H "Content-Type: application/json" \
  -d '{"workerId":"<worker-uuid>","taskTypes":["STANDARD"]}'
```

**Acceptance criteria**:
1. `POST /api/v1/tasks/claim` returns 204 when no tasks available
2. `POST /api/v1/tasks/{id}/complete` with wrong leaseId returns 409
3. `POST /api/v1/tasks/{id}/heartbeat` extends lease expiry
4. Task attempt records are created on start/complete/fail
5. Worker registration returns 201 with generated UUID
6. All tests pass

**Definition of done**: Task lifecycle and worker communication endpoints are functional.

**Explicitly forbidden behavior**:
- Do not return 404 for empty claim — use 204
- Do not allow completion without lease verification
- Do not skip attempt record creation

---

### TASK-014: Dead-Letter API Endpoints

**Title**: Implement dead-letter queue listing and retry endpoints

**Objective**: Create REST endpoints for listing, viewing, and retrying dead-lettered tasks.

**Prerequisites**: TASK-011, TASK-012

**Scope**:
- `aegis-server/src/main/java/com/aegis/controller/DeadLetterController.java`

**Interfaces / contracts**:

```java
@RestController
@RequestMapping("/api/v1/dead-letter")
public class DeadLetterController {
    @GetMapping                    // List DLQ entries with optional workflow filter → 200
    @GetMapping("/{id}")           // Get single DLQ entry → 200
    @PostMapping("/{id}/retry")    // Retry: reset task to QUEUED, delete DLQ entry → 200
}
```

**Implementation procedure**:
1. `list`: paginated with optional `workflowId` filter
2. `get`: by DLQ entry ID
3. `retry`: `@Transactional` — reset task to QUEUED with retry_count=0, delete DLQ entry

**Acceptance criteria**:
1. List returns DLQ entries filtered by workflow
2. Retry resets task to QUEUED with retry_count=0
3. Retry deletes the DLQ entry atomically

**Definition of done**: Dead-letter queue management endpoints work correctly.

---

### TASK-015: Request Validation & Error Handling

**Title**: Comprehensive Bean Validation on all request DTOs

**Prerequisites**: TASK-013

**Scope**:
- Add `@Valid`, `@NotBlank`, `@NotNull`, `@Size`, `@Min` to all request DTOs
- Custom validator for workflow DAG (task name uniqueness, dependency resolution)
- Enhance `GlobalExceptionHandler` for comprehensive error reporting

**Implementation procedure**:
1. Add Bean Validation annotations to all DTOs (if not already present)
2. Create custom `@WorkflowValid` constraint annotation + validator for:
   - Duplicate task names
   - Invalid dependency references
   - Self-dependency
3. Configure `server.tomcat.max-http-form-content-size=1048576` in application.yml

**Acceptance criteria**:
1. Empty workflow name → 400 with field error
2. Multiple validation errors returned together
3. Custom workflow validation catches duplicate names and invalid deps
4. Request body > 1MB rejected

---

### TASK-016: API Integration Tests

**Title**: End-to-end API integration tests with Spring Boot Test and Testcontainers

**Prerequisites**: TASK-014, TASK-015

**Scope**:
- `aegis-server/src/test/java/com/aegis/integration/` — integration test classes

**Implementation procedure**:
1. Create abstract base test class:
   ```java
   @SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
   @Testcontainers
   abstract class BaseIntegrationTest {
       @Container
       static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");
       // Dynamic properties for Spring Boot
   }
   ```
2. Tests:
   - Create workflow → 201
   - Create workflow with invalid data → 400
   - Start workflow → tasks become QUEUED
   - Worker register → heartbeat → deregister
   - Cancel workflow → non-terminal tasks CANCELLED
   - Full lifecycle: create → start → claim → start → complete → verify SUCCEEDED

**Verification**:
```bash
cd aegis-server && ./mvnw test -Dtest="*IntegrationTest" -pl .
```

**Acceptance criteria**:
1. All integration tests pass with Testcontainers PostgreSQL
2. Full workflow lifecycle test passes end-to-end

---

## Phase 3: Task Queue & Dispatcher

### Phase 3 Exit Gate

**Required completed tasks**: TASK-017 through TASK-020

**Integration check**:
- SKIP LOCKED claiming works correctly under concurrency
- Priority ordering is verified
- Dispatcher service encapsulates task lifecycle
- Queue metrics queries return accurate data

---

### TASK-017: SKIP LOCKED Task Queue Implementation

**Title**: Create the task queue service wrapping the SKIP LOCKED mechanism

**Prerequisites**: TASK-007, TASK-010

**Scope**:
- `aegis-server/src/main/java/com/aegis/queue/SkipLockedTaskQueue.java`
- Concurrency verification tests

**Implementation procedure**:
1. Create `SkipLockedTaskQueue` wrapping `TaskRepositoryCustom.claimTask()`
2. Write concurrency test: 10 threads, 10 QUEUED tasks, each claims → all 10 unique
3. Write empty queue test: returns `Optional.empty()`

**Acceptance criteria**:
1. 10 concurrent claims → 10 unique tasks (no double-claim)
2. Empty queue returns `Optional.empty()`, not error

---

### TASK-018: Task Dispatcher Service

**Title**: Create dispatcher that wraps queue + creates attempt records

**Prerequisites**: TASK-017

**Scope**:
- `aegis-server/src/main/java/com/aegis/service/DispatcherService.java`

**Interfaces / contracts**:

```java
@Service
@RequiredArgsConstructor
public class DispatcherService {
    private final SkipLockedTaskQueue queue;
    private final TaskRepository taskRepository;
    private final TaskAttemptRepository attemptRepository;
    // Rate limiter added in Phase 8

    public Optional<Task> claimTask(UUID workerId, List<TaskType> types) { ... }

    @Transactional
    public void startTask(UUID taskId, UUID leaseId) { ... }

    @Transactional
    public void completeTask(UUID taskId, UUID leaseId, Map<String, Object> result) { ... }

    @Transactional
    public void failTask(UUID taskId, UUID leaseId, String errorMsg) { ... }
}
```

**Acceptance criteria**:
1. Dispatcher correctly delegates to queue and repository
2. Attempt records created for start, complete, fail
3. Tests pass

---

### TASK-019: Priority Queue Support

**Title**: Verify and test priority-based task ordering

**Prerequisites**: TASK-017

**Acceptance criteria**:
1. Tasks are claimed in descending priority order
2. Equal-priority tasks are claimed FIFO (by queued_at)
3. Task priority defaults to workflow priority when not set

---

### TASK-020: Queue Metrics & Monitoring Queries

**Title**: Implement queue depth and distribution queries for dashboard

**Prerequisites**: TASK-018, TASK-019

**Scope**: Queue depth by priority, by type, oldest queued age — all defined in TaskRepository (TASK-007).

**Acceptance criteria**:
1. Queue depth by priority is accurate
2. Queue depth by type is accurate
3. Oldest queued age returns correct duration

---

## Phase 4: Worker Framework & Leasing (Go)

### Phase 4 Exit Gate

**Required completed tasks**: TASK-021 through TASK-028

**Integration check**:
- Worker binary starts, registers with Java server, and polls for tasks
- Worker claims a task, executes it, and reports completion
- Worker sends heartbeats while executing
- Worker gracefully shuts down and drains active tasks
- `docker compose up` starts workers that connect to server

---

### TASK-021: Worker Binary Scaffold

**Title**: Create the Go worker binary entry point with configuration and signal handling

**Objective**: Build the worker main.go that loads configuration, creates the worker instance, and handles OS signals.

**Prerequisites**: TASK-010, TASK-012

**Scope**:
- `aegis-worker/cmd/worker/main.go` — Worker entry point
- `aegis-worker/internal/worker/worker.go` — Worker struct and lifecycle
- `aegis-worker/internal/client/server_client.go` — HTTP client for Java server communication

**Files / modules affected**:
- `aegis-worker/cmd/worker/main.go`
- `aegis-worker/internal/worker/worker.go`
- `aegis-worker/internal/client/server_client.go`

**Interfaces / contracts**:

```go
// aegis-worker/internal/client/server_client.go
package client

type ServerClient struct {
    baseURL    string
    httpClient *http.Client
    workerID   string
    logger     *slog.Logger
}

func NewServerClient(baseURL string, logger *slog.Logger) *ServerClient
func (c *ServerClient) Register(ctx context.Context, name string, capabilities []string, maxConcurrency int) (*model.Worker, error)
func (c *ServerClient) Deregister(ctx context.Context) error
func (c *ServerClient) ClaimTask(ctx context.Context, taskTypes string) (*model.Task, error)
func (c *ServerClient) StartTask(ctx context.Context, taskID, leaseID string) error
func (c *ServerClient) CompleteTask(ctx context.Context, taskID, leaseID string, result map[string]any) error
func (c *ServerClient) FailTask(ctx context.Context, taskID, leaseID string, errorMsg string) error
func (c *ServerClient) HeartbeatTask(ctx context.Context, taskID, leaseID string) (*HeartbeatResponse, error)
func (c *ServerClient) HeartbeatWorker(ctx context.Context) error
```

```go
// aegis-worker/internal/worker/worker.go
package worker

type Worker struct {
    cfg      *config.Config
    client   *client.ServerClient
    registry *executor.Registry
    logger   *slog.Logger
}

func NewWorker(cfg *config.Config) *Worker
func (w *Worker) Start(ctx context.Context) error   // Register + poll loop
func (w *Worker) Shutdown(ctx context.Context) error // Drain + deregister
```

**Implementation procedure**:

1. Create `aegis-worker/internal/client/server_client.go`:
   - All methods make HTTP requests to the Java server's REST API
   - Base URL from config (e.g., `http://server:8080`)
   - JSON request/response bodies
   - Handle HTTP status codes: 200=success, 204=no-task, 409=lease-expired, 404=not-found
   - Create typed errors: `ErrLeaseExpired`, `ErrNotFound`, `ErrNoTask`
   - HTTP client timeout: 30s

2. Create `aegis-worker/internal/worker/worker.go`:
   - `Start`: Register with server, start worker heartbeat goroutine, enter poll loop
   - Poll loop: claim task → if no task, adaptive backoff → if task, spawn goroutine to execute
   - `Shutdown`: stop poll loop, wait for active tasks, deregister

3. Update `aegis-worker/cmd/worker/main.go`:
   ```go
   func main() {
       cfg, err := config.Load()
       // ... error handling
       
       logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
       
       w := worker.NewWorker(cfg, logger)
       
       ctx, cancel := context.WithCancel(context.Background())
       defer cancel()
       
       // Signal handling
       go func() {
           quit := make(chan os.Signal, 1)
           signal.Notify(quit, syscall.SIGTERM, syscall.SIGINT)
           <-quit
           logger.Info("shutdown signal received")
           cancel()
       }()
       
       if err := w.Start(ctx); err != nil {
           logger.Error("worker failed", "error", err)
           os.Exit(1)
       }
   }
   ```

**Coding requirements**:
- Use `slog` for structured JSON logging (Go stdlib)
- Use `context.Context` for cancellation propagation
- HTTP client must have timeout
- Handle all non-2xx responses with descriptive errors
- Worker ID comes from server registration response (UUID)

**Error/failure cases**:
- Server unreachable at startup → retry with backoff, exit after 5 attempts
- 409 from server → `ErrLeaseExpired` (worker should drop the task)
- 204 from claim → `ErrNoTask` (increase poll backoff)

**Concurrency/race considerations**:
- `sync.WaitGroup` for tracking active goroutines
- Semaphore channel for max concurrency enforcement

**Tests required**:
- Client unit tests with httptest mock server
- Worker lifecycle test (start → claim → complete → shutdown)

**Verification**:
```bash
cd aegis-worker && go build ./cmd/worker && echo "Worker builds"
cd aegis-worker && go test ./... -v
```

**Acceptance criteria**:
1. Worker binary builds and starts
2. Worker registers with Java server on startup
3. Worker polls for tasks and logs activity
4. SIGTERM triggers graceful shutdown
5. Tests pass

**Definition of done**: Worker binary scaffold is complete with server client, polling, and signal handling.

---

### TASK-022: Task Lease Acquisition (Worker Side)

**Title**: Implement adaptive polling with backoff for task claiming

**Prerequisites**: TASK-021

**Scope**: Adaptive polling logic in the worker main loop.

**Implementation procedure**:
1. Base poll interval from config (default 1s)
2. On no task: double interval (max 10s)
3. On task claimed: reset to base interval
4. Use semaphore channel for max concurrency:
   ```go
   sem := make(chan struct{}, cfg.MaxConcurrency)
   ```
5. Claim loop: acquire semaphore → claim → if no task: release + backoff → if task: spawn goroutine

**Acceptance criteria**:
1. Poll interval increases when queue is empty
2. Poll interval resets when task is claimed
3. Concurrency limited to MaxConcurrency

---

### TASK-023: Heartbeat Client

**Title**: Per-task heartbeat goroutine that maintains leases

**Prerequisites**: TASK-022

**Scope**:
- `aegis-worker/internal/heartbeat/heartbeat.go`

**Interfaces / contracts**:
```go
type Manager struct {
    client   *client.ServerClient
    interval time.Duration
    logger   *slog.Logger
}

func NewManager(client *client.ServerClient, interval time.Duration, logger *slog.Logger) *Manager
func (m *Manager) Start(ctx context.Context, taskID, leaseID string) (cancel func(), leaseLost <-chan struct{})
```

**Implementation procedure**:
1. `Start` spawns a goroutine that ticks every `interval`
2. On each tick: call `client.HeartbeatTask(taskID, leaseID)`
3. On 409 (lease expired): close `leaseLost` channel → executor should abort
4. On network error: log warning, continue
5. On ctx cancel: stop goroutine

**Acceptance criteria**:
1. Heartbeat sent at configured interval
2. Lease loss detected and signaled via channel
3. No goroutine leaks (test with `-race`)

---

### TASK-024: Graceful Shutdown

**Title**: Worker drains active tasks on SIGTERM

**Prerequisites**: TASK-021

**Scope**:
- `aegis-worker/internal/worker/shutdown.go`

**Implementation procedure**:
1. Use `sync.WaitGroup` to track in-progress goroutines
2. On shutdown: stop poll loop, wait for WaitGroup with timeout
3. After drain (or timeout): deregister from server
4. If timeout: log warning (monitor will reclaim abandoned tasks)

**Acceptance criteria**:
1. Active tasks complete before worker exits
2. Shutdown timeout is enforced
3. Worker deregisters on clean shutdown

---

### TASK-025: Task Executor Framework

**Title**: Create executor interface, registry, and standard task executor

**Prerequisites**: TASK-023

**Scope**:
- `aegis-worker/internal/executor/executor.go` — Interface and registry
- `aegis-worker/internal/executor/standard.go` — Standard task executor

**Interfaces / contracts**:
```go
type TaskExecutor interface {
    Execute(ctx context.Context, payload map[string]any) (map[string]any, error)
    Type() model.TaskType
}

type Registry struct {
    executors map[model.TaskType]TaskExecutor
}

func NewRegistry() *Registry
func (r *Registry) Register(e TaskExecutor)
func (r *Registry) Get(t model.TaskType) (TaskExecutor, error)
```

**Implementation procedure**:
1. Create `Registry` with `Register` and `Get` methods
2. Create `StandardExecutor`:
   - Checks `payload["sleep_ms"]` → simulates work with `time.Sleep`
   - Checks `payload["fail"]` → returns error (for testing)
   - Checks `payload["result"]` → returns it
   - Default: returns `{"status": "completed", "executed_at": "..."}`
   - Respects context cancellation

3. Wire into worker flow: claim → start → heartbeat → execute → complete/fail
   ```go
   func (w *Worker) processTask(ctx context.Context, task *model.Task) {
       cancelHB, leaseLost := w.heartbeat.Start(ctx, task.ID, task.LeaseID)
       defer cancelHB()

       taskCtx, taskCancel := context.WithTimeout(ctx, time.Duration(task.TimeoutSeconds)*time.Second)
       defer taskCancel()

       // Watch for lease loss
       go func() {
           select {
           case <-leaseLost:
               taskCancel()
           case <-taskCtx.Done():
           }
       }()

       w.client.StartTask(ctx, task.ID, task.LeaseID)

       exec, err := w.registry.Get(task.Type)
       if err != nil {
           w.client.FailTask(ctx, task.ID, task.LeaseID, err.Error())
           return
       }

       result, err := exec.Execute(taskCtx, task.Payload)
       if err != nil {
           w.client.FailTask(ctx, task.ID, task.LeaseID, err.Error())
       } else {
           w.client.CompleteTask(ctx, task.ID, task.LeaseID, result)
       }
   }
   ```

**Acceptance criteria**:
1. Standard executor with `sleep_ms` pauses for that duration
2. `fail: true` causes task failure
3. Context cancellation stops execution
4. Full flow: claim → start → heartbeat → execute → complete

---

### TASK-026: Lease Renewal & Extension

**Title**: Verify lease renewal works with the heartbeat client

**Prerequisites**: TASK-025

**Acceptance criteria**:
1. Heartbeat extends lease on server side
2. Expired lease causes task cancellation on worker side
3. Worker drops task gracefully on lease loss

---

### TASK-027: Worker Registration & Discovery

**Title**: Worker registers on start, heartbeats periodically, deregisters on shutdown

**Prerequisites**: TASK-021

**Implementation procedure**:
1. On start: register with name, capabilities, maxConcurrency
2. Every 15s: send worker-level heartbeat
3. On shutdown: deregister

**Acceptance criteria**:
1. `GET /api/v1/workers` shows registered worker
2. Worker heartbeats visible in server logs
3. Deregistration removes worker from server

---

### TASK-028: Worker End-to-End Integration Test

**Title**: Full worker lifecycle test against real Java server

**Prerequisites**: TASK-023, TASK-025, TASK-027

**Implementation procedure**:
1. Start PostgreSQL + Redis (Docker)
2. Start Java server
3. Create workflow with 3 independent tasks (sleep_ms: 200)
4. Start workflow → enqueue root tasks
5. Start Go worker
6. Verify: all 3 tasks SUCCEEDED within timeout
7. Verify: attempt records created

**Verification**:
```bash
# Start infrastructure
docker compose up -d postgres redis
cd aegis-server && ./mvnw spring-boot:run &

# Create and start workflow
curl -X POST http://localhost:8080/api/v1/workflows -H "Content-Type: application/json" \
  -d '{"name":"test","tasks":[{"name":"t1","payload":{"sleep_ms":200}},{"name":"t2","payload":{"sleep_ms":200}},{"name":"t3","payload":{"sleep_ms":200}}]}'

# Start workflow
curl -X POST http://localhost:8080/api/v1/workflows/{id}/start

# Run worker
cd aegis-worker && go run ./cmd/worker
```

**Acceptance criteria**:
1. Worker claims, executes, and completes tasks
2. Multiple tasks processed concurrently
3. All tasks reach SUCCEEDED status

---

## Phase 5: Heartbeat Monitor & Lease Recovery

### Phase 5 Exit Gate

**Required completed tasks**: TASK-029 through TASK-033

**Integration check**:
- Monitor detects expired leases and reclaims tasks
- Stale workers marked OFFLINE
- Stale completions rejected (409)

---

### TASK-029: Heartbeat Monitor Service

**Title**: Create server-side monitor engine with `@Scheduled` for lease and worker health

**Prerequisites**: TASK-007, TASK-008, TASK-010

**Scope**:
- `aegis-server/src/main/java/com/aegis/engine/MonitorEngine.java`

**Interfaces / contracts**:
```java
@Component
@RequiredArgsConstructor
public class MonitorEngine {
    private final TaskRepository taskRepository;
    private final WorkerRepository workerRepository;
    private final AegisProperties properties;

    @Scheduled(fixedDelayString = "${aegis.monitor.interval}")
    public void tick() {
        reclaimExpiredLeases();
        markStaleWorkersOffline();
    }

    private void reclaimExpiredLeases() {
        List<Task> reclaimed = taskRepository.reclaimExpiredLeases();
        for (Task t : reclaimed) {
            log.info("Reclaimed expired lease: task={} workflow={} worker={}",
                t.getId(), t.getWorkflowId(), t.getWorkerId());
        }
    }

    private void markStaleWorkersOffline() {
        int count = workerRepository.markStaleOffline(properties.monitor().workerOfflineThreshold());
        if (count > 0) {
            log.info("Marked {} stale workers offline", count);
        }
    }
}
```

**Acceptance criteria**:
1. Expired leases detected and tasks re-queued
2. Stale workers marked OFFLINE
3. Monitor continues after DB errors (catches and logs exceptions)

---

### TASK-030: Lease Expiry Detection & Recovery

**Title**: Verify lease expiry detection and task recovery

**Prerequisites**: TASK-029

**Acceptance criteria**:
1. LEASED task with expired lease → re-queued
2. RUNNING task with expired lease → re-queued
3. Reclaimed tasks have incremented lease_version
4. Reclaimed tasks are claimable by new workers

---

### TASK-031: Stale Completion Rejection

**Title**: Verify stale completion rejection via lease_id check

**Prerequisites**: TASK-030

**Implementation procedure**:
1. Worker-1 claims task (lease_id = X)
2. Set lease_expires_at to past, monitor reclaims (new lease_version)
3. Worker-2 claims task (lease_id = Y)
4. Worker-1 tries to complete with lease_id = X → 409
5. Worker-2 completes with lease_id = Y → 200

**Acceptance criteria**:
1. Stale lease_id returns 409
2. Current lease holder can complete

---

### TASK-032: Worker Health Tracking

**Title**: Monitor tracks worker health based on heartbeat timestamps

**Prerequisites**: TASK-029

**Acceptance criteria**:
1. Worker missing heartbeat > threshold → OFFLINE
2. OFFLINE workers visible in dashboard/API
3. Active heartbeat prevents OFFLINE marking

---

### TASK-033: Monitor Integration Tests

**Title**: End-to-end tests for monitor recovery scenarios

**Prerequisites**: TASK-030, TASK-031, TASK-032

**Acceptance criteria**:
1. Full recovery scenario: worker crash → monitor reclaims → new worker completes
2. All tests pass

---

## Phase 6: DAG & Workflow Orchestration

### Phase 6 Exit Gate

**Required completed tasks**: TASK-034 through TASK-040

**Integration check**:
- DAGs with cycles are rejected
- Linear DAG executes in order
- Diamond DAG waits for all dependencies
- Workflows complete when all tasks succeed
- Workflows fail when any task is dead-lettered

---

### TASK-034: DAG Validation (Cycle Detection)

**Title**: Implement Kahn's algorithm for DAG validation with topological sort

**Prerequisites**: TASK-004

**Scope**:
- `aegis-server/src/main/java/com/aegis/engine/DagValidator.java`

**Interfaces / contracts**:
```java
public class DagValidator {
    public static void validate(List<String> taskNames, Map<String, List<String>> deps) throws ValidationException
    public static List<String> topologicalSort(List<String> taskNames, Map<String, List<String>> deps)
    public static List<String> findRootTasks(List<String> taskNames, Map<String, List<String>> deps)
}
```

**Acceptance criteria**:
1. Valid DAG passes validation
2. Cycle A→B→A detected and rejected with descriptive error
3. Self-dependency detected and rejected
4. Root tasks correctly identified (tasks with no dependencies)

---

### TASK-035: Dependency Resolution & Task Readiness

**Title**: Implement task readiness evaluation based on dependencies

**Prerequisites**: TASK-034, TASK-007

**Scope**: Wire `findReadyTasks` from TaskRepository into the scheduler.

**Acceptance criteria**:
1. PENDING tasks with all deps SUCCEEDED → eligible for scheduling
2. PENDING tasks with any dep not SUCCEEDED → not eligible
3. Root tasks (no deps) are always eligible when PENDING

---

### TASK-036: Scheduler Service

**Title**: Server-side scheduler engine that evaluates readiness and enqueues tasks

**Prerequisites**: TASK-035

**Scope**:
- `aegis-server/src/main/java/com/aegis/engine/SchedulerEngine.java`

**Interfaces / contracts**:
```java
@Component
@RequiredArgsConstructor
public class SchedulerEngine {
    @Scheduled(fixedDelayString = "${aegis.scheduler.interval}")
    public void tick() {
        List<Workflow> running = workflowRepository.findByStatus("RUNNING");
        for (Workflow w : running) {
            scheduleReadyTasks(w.getId());
            evaluateWorkflowCompletion(w.getId());
        }
    }
}
```

**Acceptance criteria**:
1. Ready tasks transition PENDING → QUEUED
2. Tasks with unmet deps stay PENDING
3. Scheduler runs on configured interval

---

### TASK-037: Workflow State Aggregation

**Title**: Evaluate workflow completion based on task states

**Prerequisites**: TASK-035

**Implementation procedure**:
1. `evaluateWorkflowCompletion(UUID workflowId)`:
   - Count tasks by status
   - If ALL tasks SUCCEEDED → workflow COMPLETED
   - If ANY task DEAD_LETTERED → workflow FAILED
   - Otherwise → workflow stays RUNNING

**Acceptance criteria**:
1. Workflow COMPLETED when all tasks SUCCEEDED
2. Workflow FAILED when any task DEAD_LETTERED

---

### TASK-038: Workflow Start & Root Task Scheduling

**Title**: When a workflow starts, immediately enqueue root tasks

**Prerequisites**: TASK-036, TASK-037

**Implementation procedure**:
1. In `WorkflowService.startWorkflow()`: after setting RUNNING, find root tasks (no deps), enqueue them.
2. Wire `DagValidator.findRootTasks()` for root task identification.

**Acceptance criteria**:
1. Start workflow → root tasks are QUEUED immediately
2. Non-root tasks remain PENDING

---

### TASK-039: Workflow Completion Detection

**Title**: Scheduler detects workflow completion and sets terminal status

**Prerequisites**: TASK-038

**Acceptance criteria**:
1. All tasks SUCCEEDED → workflow COMPLETED with completed_at timestamp
2. Any task DEAD_LETTERED → workflow FAILED
3. Mixed in-progress tasks → workflow stays RUNNING

---

### TASK-040: Workflow Cancellation

**Title**: Cancel a workflow and all its non-terminal tasks

**Prerequisites**: TASK-038, TASK-039

**Implementation procedure**:
1. `cancelWorkflow`: sets all non-terminal tasks to CANCELLED, sets workflow to CANCELLED
2. Already-terminal tasks are not modified

**Acceptance criteria**:
1. Cancel sets non-terminal tasks to CANCELLED
2. Already SUCCEEDED tasks not affected
3. Workflow status set to CANCELLED

---

## Phase 7: Reliability & Fault Tolerance

### Phase 7 Exit Gate

**Required completed tasks**: TASK-041 through TASK-047

**Integration check**:
- Failed tasks are retried with exponential backoff
- Tasks exceeding max_retries are dead-lettered
- Timed-out tasks are detected and retried
- Idempotency keys prevent duplicate execution
- DLQ entries have full debugging context

---

### TASK-041: Retry with Exponential Backoff & Jitter

**Title**: Auto-retry failed tasks with exponential backoff and jitter

**Prerequisites**: TASK-018, TASK-029

**Scope**:
- `aegis-server/src/main/java/com/aegis/engine/RetryPolicy.java`

**Interfaces / contracts**:
```java
public class RetryPolicy {
    public static Duration calculateBackoff(int attempt, int baseSeconds) {
        double backoff = baseSeconds * Math.pow(2, attempt);
        backoff = Math.min(backoff, 300.0);
        double jitter = ThreadLocalRandom.current().nextDouble();
        return Duration.ofMillis((long)((backoff + jitter) * 1000));
    }

    public static boolean shouldRetry(int retryCount, int maxRetries) {
        return retryCount < maxRetries;
    }
}
```

**Implementation procedure**:
1. Create `RetryPolicy` with backoff calculation.
2. In `DispatcherService.failTask()`:
   - If `shouldRetry` → set QUEUED with `queued_at = NOW() + backoff`
   - If not → set DEAD_LETTERED, create DLQ entry

**Acceptance criteria**:
1. Failed task retried after backoff delay
2. Task exceeding max_retries → DEAD_LETTERED
3. Backoff increases exponentially, capped at 300s
4. Jitter prevents thundering herd

---

### TASK-042: Task Timeout Enforcement

**Title**: Monitor detects tasks exceeding execution timeout

**Prerequisites**: TASK-029

**Implementation procedure**:
1. Add to MonitorEngine tick:
   ```sql
   UPDATE tasks SET status='TIMED_OUT', lease_version=lease_version+1, updated_at=NOW()
   WHERE status='RUNNING' AND started_at + (timeout_seconds || ' seconds')::INTERVAL < NOW()
   ```
2. Timed-out tasks follow retry logic.

**Acceptance criteria**:
1. Task exceeding timeout_seconds → TIMED_OUT
2. TIMED_OUT tasks are retried or dead-lettered

---

### TASK-043: Dead-Letter Queue Implementation

**Title**: DLQ entries with full context for debugging

**Prerequisites**: TASK-007

**Implementation procedure**:
1. When dead-lettering: create DLQ entry with task_id, workflow_id, task_name, reason, last_error, total_attempts, original payload.

**Acceptance criteria**:
1. DLQ entries have descriptive reasons (e.g., "retry exhaustion: 3/3")
2. Original payload preserved for retry

---

### TASK-044: Idempotency Key Framework

**Title**: Store and check idempotency keys to prevent duplicate execution

**Prerequisites**: TASK-043, TASK-041

**Implementation procedure**:
1. On task completion with idempotency_key: store result in `idempotency_keys` with 24h TTL
2. On task claim with idempotency_key: check if key exists → if yes, return cached result immediately
3. Add periodic cleanup to MonitorEngine

**Acceptance criteria**:
1. Duplicate task with same idempotency key returns cached result
2. Expired keys cleaned up periodically

---

### TASK-045: Duplicate Execution Prevention

**Title**: Prevent duplicate task execution via idempotency keys

**Prerequisites**: TASK-007

**Acceptance criteria**:
1. Task with existing idempotency key skips execution
2. Result from previous execution returned

---

### TASK-046: Reliability Integration Tests

**Title**: End-to-end tests for retry, timeout, dead-letter, idempotency

**Prerequisites**: TASK-041, TASK-042, TASK-044, TASK-045

**Implementation procedure**:
1. Task fails 2x, succeeds on 3rd → verify retries with backoff
2. Task fails 3x with max_retries=3 → verify DLQ entry created
3. Task times out → verify retry
4. DLQ retry via API → task succeeds

**Acceptance criteria**:
1. All reliability scenarios pass end-to-end

---

### TASK-047: Reliability System Verification

**Title**: System-level verification of all reliability guarantees

**Prerequisites**: TASK-046

**Acceptance criteria**:
1. At-least-once delivery verified (task always eventually completes or dead-letters)
2. Stale completion rejection works under concurrent worker scenarios
3. No data loss in any failure scenario

---

## Phase 8: Rate Limiting & Redis Integration

### Phase 8 Exit Gate

**Required completed tasks**: TASK-048 through TASK-052

**Integration check**:
- Redis rate limiter enforces limits
- Rate-limited dispatching works
- Redis failure → fail-open (no rate limiting)

---

### TASK-048: Redis Connection & Client

**Title**: Configure Spring Data Redis with Lettuce client

**Prerequisites**: TASK-009

**Scope**:
- `aegis-server/src/main/java/com/aegis/config/RedisConfig.java`

**Implementation procedure**:
1. Spring Boot auto-configures Redis with Lettuce (from spring-boot-starter-data-redis)
2. Create `RedisConfig` if custom configuration needed
3. Verify connection with health check

**Acceptance criteria**:
1. Redis connection established on startup
2. `RedisTemplate` bean available
3. Health check shows Redis status

---

### TASK-049: Token Bucket Rate Limiter

**Title**: Redis-based token bucket rate limiter using Lua script

**Prerequisites**: TASK-048

**Scope**:
- `aegis-server/src/main/java/com/aegis/ratelimit/RateLimiter.java` — Interface
- `aegis-server/src/main/java/com/aegis/ratelimit/RedisTokenBucketLimiter.java` — Redis implementation
- `aegis-server/src/main/java/com/aegis/ratelimit/NoopRateLimiter.java` — No-op fallback

**Interfaces / contracts**:
```java
public interface RateLimiter {
    boolean allow(String key, int maxPerSecond);
}
```

**Implementation procedure**:
1. Lua script for atomic token bucket: increment counter, set TTL
2. `RedisTokenBucketLimiter`: execute Lua script via `RedisTemplate`
3. `NoopRateLimiter`: always returns true (used when Redis is down)
4. Fail-open: catch Redis exceptions, fall back to NoopRateLimiter

**Acceptance criteria**:
1. Rate limit enforces N requests/second per key
2. Redis failure → all requests allowed (fail-open)

---

### TASK-050: Rate-Limited Dispatching

**Title**: Apply rate limiting during task claiming

**Prerequisites**: TASK-049, TASK-017

**Implementation procedure**:
1. In `DispatcherService.claimTask()`: after claiming, check rate limit if task has `rate_limit_key`
2. If rate exceeded: return task to QUEUED, return `Optional.empty()`

**Acceptance criteria**:
1. Rate-limited tasks delayed when over limit
2. Non-rate-limited tasks unaffected

---

### TASK-051: Fair Scheduling Across Workflows

**Title**: Ensure rate limiting is fair across different workflows

**Prerequisites**: TASK-050

**Acceptance criteria**:
1. Rate limits are per-key (different workflows with different keys have independent limits)
2. Tasks without rate_limit_key are unrestricted

---

### TASK-052: Rate Limiting Integration Tests

**Title**: End-to-end rate limiting tests

**Prerequisites**: TASK-050, TASK-051

**Acceptance criteria**:
1. Rate-limited tasks are throttled correctly
2. Redis failure → tasks proceed without rate limiting
3. Different rate limit keys are independent

---

## Phase 9: Observability & Dashboard

### Phase 9 Exit Gate

**Required completed tasks**: TASK-053 through TASK-059

**Integration check**:
- Prometheus metrics exposed at `/actuator/prometheus`
- Dashboard loads and shows real data
- Structured logging with request IDs

---

### TASK-053: Prometheus Metrics Instrumentation

**Title**: Add Micrometer metrics to all components

**Prerequisites**: TASK-010

**Scope**:
- Custom metrics via Micrometer (Spring Boot Actuator auto-configures `/actuator/prometheus`)

**Interfaces / contracts**:
```java
@Component
@RequiredArgsConstructor
public class AegisMetrics {
    private final MeterRegistry registry;

    private Counter tasksClaimed;
    private Counter tasksCompleted;
    private Counter tasksFailed;
    private Counter leaseExpirations;
    private Counter deadLetterTotal;
    private AtomicInteger queueDepth;
    private AtomicInteger activeWorkers;
    private Timer claimLatency;
    private Timer executionDuration;

    @PostConstruct
    public void init() {
        tasksClaimed = Counter.builder("aegis.tasks.claimed").register(registry);
        // ... register all metrics
    }
}
```

**Acceptance criteria**:
1. `GET /actuator/prometheus` returns Prometheus text format
2. Custom AEGIS metrics appear after operations

---

### TASK-054: Health Check Endpoints

**Title**: Spring Boot Actuator health checks for PostgreSQL and Redis

**Prerequisites**: TASK-053

**Implementation procedure**:
1. Spring Boot auto-configures health indicators for DataSource and Redis
2. Expose at `/actuator/health`
3. Return 503 if any dependency unhealthy

**Acceptance criteria**:
1. `/actuator/health` shows PostgreSQL and Redis status
2. Returns DOWN when dependency unreachable

---

### TASK-055: Dashboard Backend API

**Title**: Dashboard data endpoints for the web UI

**Prerequisites**: TASK-053

**Scope**:
- `aegis-server/src/main/java/com/aegis/controller/DashboardController.java`

**Interfaces / contracts**:
```java
@RestController
@RequestMapping("/api/v1/dashboard")
public class DashboardController {
    @GetMapping("/stats")      // workflow counts, task counts, queue depth, active workers
    @GetMapping("/workers")    // worker list with health status
    @GetMapping("/queue")      // depth by priority, by type
    @GetMapping("/timeline")   // last 50 task attempts
}
```

**Acceptance criteria**:
1. Dashboard APIs return correct aggregate data

---

### TASK-056: Dashboard Frontend

**Title**: Single-page web dashboard embedded in Spring Boot

**Prerequisites**: TASK-055

**Scope**:
- `aegis-server/src/main/resources/static/dashboard/index.html`
- `aegis-server/src/main/resources/static/dashboard/style.css`
- `aegis-server/src/main/resources/static/dashboard/app.js`

**Implementation procedure**:
1. Create static files served by Spring Boot (auto-serves from `static/` directory)
2. Dark theme, modern CSS design with CSS variables
3. Auto-refresh every 5s using `setInterval` + `fetch`
4. Charts via Chart.js CDN
5. Sections: overview cards, queue depth chart, task status pie, worker table, activity timeline

**Acceptance criteria**:
1. Dashboard loads at `http://localhost:8080/dashboard/`
2. Shows real data from APIs
3. Auto-refreshes every 5 seconds

---

### TASK-057: Structured Logging Enhancement

**Title**: Configure SLF4J + Logback for structured JSON logging

**Prerequisites**: TASK-053

**Implementation procedure**:
1. Create `logback-spring.xml` with JSON encoder for Docker profile
2. Text format for local development
3. Include requestId from MDC in every log line

**Acceptance criteria**:
1. Docker profile → JSON logs
2. Local profile → text logs
3. Request ID in every log line

---

### TASK-058: Observability Integration Tests

**Title**: Verify metrics, health, and dashboard work together

**Prerequisites**: TASK-054, TASK-056, TASK-057

**Acceptance criteria**:
1. Prometheus endpoint returns valid metrics
2. Health endpoint reflects real component status
3. Dashboard API returns correct data

---

### TASK-059: Observability System Verification

**Title**: Verify full observability stack

**Prerequisites**: TASK-058

**Acceptance criteria**:
1. All metrics accounted for after a full workflow lifecycle
2. Dashboard visually reflects system state
3. Logs are structured and searchable

---

## Phase 10: AI Agent Execution (Go Worker)

### Phase 10 Exit Gate

**Required completed tasks**: TASK-060 through TASK-066

**Integration check**:
- Agent tasks execute with mock LLM
- Tool calling works
- Guardrails enforce limits
- Approval tasks wait for human input
- Agent tasks have same reliability guarantees as standard tasks

---

### TASK-060: Agent Task Type & LLM Interface

**Title**: Define LLM client interface and mock implementation in Go

**Prerequisites**: TASK-004

**Scope**:
- `aegis-worker/internal/agent/llm.go` — LLM client interface
- `aegis-worker/internal/agent/mock_llm.go` — Mock implementation

**Interfaces / contracts**:
```go
// aegis-worker/internal/agent/llm.go
type LLMClient interface {
    Complete(ctx context.Context, req CompletionRequest) (CompletionResponse, error)
}

type Message struct {
    Role    string         `json:"role"`
    Content string         `json:"content"`
}

type ToolDef struct {
    Name        string `json:"name"`
    Description string `json:"description"`
    Parameters  any    `json:"parameters"`
}

type ToolCall struct {
    Name string         `json:"name"`
    Args map[string]any `json:"args"`
}

type CompletionRequest struct {
    Messages  []Message `json:"messages"`
    Tools     []ToolDef `json:"tools,omitempty"`
    MaxTokens int       `json:"max_tokens"`
}

type CompletionResponse struct {
    Content   string     `json:"content"`
    ToolCalls []ToolCall `json:"tool_calls,omitempty"`
}
```

**Implementation procedure**:
1. Create LLM interface with `Complete` method
2. Create `MockLLMClient` that returns pre-configured responses in sequence
3. Create `OpenAIClient` stub (actual implementation optional)

**Acceptance criteria**:
1. Mock LLM returns configured responses in order
2. Interface is mockable for tests

---

### TASK-061: Agent Executor with Tool Framework

**Title**: Agent execution loop with tool calling and registry

**Prerequisites**: TASK-060, TASK-025

**Scope**:
- `aegis-worker/internal/agent/tool.go` — Tool registry
- `aegis-worker/internal/agent/agent.go` — Agent execution loop
- `aegis-worker/internal/executor/agent.go` — Agent executor (implements TaskExecutor)

**Interfaces / contracts**:
```go
// Tool registry
type ToolRegistry struct {
    tools map[string]ToolFunc
}
type ToolFunc func(ctx context.Context, args map[string]any) (map[string]any, error)

func (r *ToolRegistry) Register(name string, fn ToolFunc)
func (r *ToolRegistry) Get(name string) (ToolFunc, bool)
func (r *ToolRegistry) ToolDefinitions() []ToolDef
```

**Implementation procedure**:
1. Built-in tools: `echo`, `calculate`, `sleep`
2. Agent loop: LLM call → if tool calls → execute tools → append results → loop
3. If final answer (no tool calls): return content
4. Max iterations limit (default 10)
5. Register `AgentExecutor` as a `TaskExecutor` in the worker registry

**Acceptance criteria**:
1. Agent executes tool calls and returns final answer
2. Iteration limit enforced
3. Context timeout stops execution

---

### TASK-062: Agent Execution Guardrails

**Title**: Safety limits on agent execution

**Prerequisites**: TASK-061

**Implementation procedure**:
1. Max iterations: configurable (default 10)
2. Max token budget: configurable
3. Tool execution timeout: 30s per tool call
4. Input validation: reject empty tool responses
5. Error recovery: tool failure → log and continue with error message to LLM

**Acceptance criteria**:
1. Max iterations enforced
2. Tool timeout enforced
3. Tool errors handled gracefully

---

### TASK-063: Human-in-the-Loop Approval Gate

**Title**: Approval task executor that waits for human decision

**Prerequisites**: TASK-061

**Scope**:
- `aegis-worker/internal/executor/approval.go`

**Implementation procedure**:
1. Approval executor claims task, then polls `GET /api/v1/tasks/{id}` every 5s
2. If task status changed to SUCCEEDED (approved via API): complete
3. If task status changed to FAILED (rejected via API): fail
4. Continue heartbeating during wait
5. Long heartbeat timeout (3600s for approval tasks)

**Acceptance criteria**:
1. Approval task suspends until approved/rejected
2. Heartbeats maintained during wait
3. Approval via API completes the task

---

### TASK-064: Agent Integration Tests

**Title**: End-to-end tests for agent execution

**Prerequisites**: TASK-062, TASK-063

**Implementation procedure**:
1. Test: Agent with mock LLM makes 3 tool calls → returns answer
2. Test: Agent exceeds max iterations → fails
3. Test: Agent with invalid tool response → continues gracefully
4. Test: Approval task approved → completes

**Acceptance criteria**:
1. Agent execution flow works end-to-end
2. Edge cases handled correctly

---

### TASK-065: Agent Demo Workflow

**Title**: Create a demo workflow demonstrating agent execution

**Prerequisites**: TASK-064

**Implementation procedure**:
1. Task 1: Standard task (extract data)
2. Task 2: Agent task (analyze data using mock LLM with tool calls)
3. Task 3: Approval task (human reviews analysis)
4. Task 4: Standard task (publish results)

**Acceptance criteria**: Demo workflow runs end-to-end with visible agent execution.

---

### TASK-066: Agent System Verification

**Title**: Verify agent system guarantees

**Prerequisites**: TASK-065

**Implementation procedure**:
1. Test: Agent task times out → retried
2. Test: Agent task worker crashes → recovered
3. Test: Agent task with invalid tool response → fails gracefully

**Acceptance criteria**: Agent tasks have the same reliability guarantees as standard tasks.

---

## Phase 11: Chaos Engineering, Benchmarks & Polish

### Phase 11 Exit Gate

**Required completed tasks**: TASK-067 through TASK-074

**Integration check**:
- Worker kill demo shows visible recovery
- Performance benchmarks run and produce results
- Demo workflows demonstrate all major features
- README provides clear setup and demo instructions
- All tests pass

---

### TASK-067: Fault Injection Framework

**Title**: Create fault injection test infrastructure

**Prerequisites**: TASK-028, TASK-033, TASK-040

**Scope**:
- `scripts/chaos.sh` — Fault injection scripts

**Implementation procedure**:
1. Worker kill script: `docker compose kill worker-1`
2. Network partition simulation: `docker network disconnect`
3. Verify recovery via API polling
4. Record timing for recovery metrics

**Acceptance criteria**:
1. Fault injection scripts execute without errors
2. Recovery timing is measurable

---

### TASK-068: Worker Kill & Recovery Demo

**Title**: Deliberately kill a worker and show recovery on dashboard

**Prerequisites**: TASK-067

**Scope**:
- `scripts/demo_recovery.sh`

**Implementation procedure**:
1. Submit workflow with 20 tasks (sleep_ms: 2000 each)
2. Wait 5s for workers to claim tasks
3. Kill worker-1: `docker compose kill worker-1`
4. Monitor dashboard: worker goes offline, tasks re-queue
5. Wait for monitor tick (10s): expired leases reclaimed
6. Remaining workers pick up recovered tasks
7. Restart worker-1: `docker compose start worker-1`
8. Verify: workflow completes successfully

**Acceptance criteria**:
1. Killed worker's tasks are recovered automatically
2. Workflow completes despite worker failure
3. Dashboard shows worker offline and task recovery
4. Total delay ≤ monitor interval + heartbeat timeout

---

### TASK-069: Network Partition Simulation

**Title**: Simulate network partition between worker and server

**Prerequisites**: TASK-067

**Implementation procedure**:
1. Worker claims tasks
2. Disconnect worker from Docker network
3. Leases expire, monitor reclaims
4. Reconnect worker
5. Old completions rejected (stale lease_id)

**Acceptance criteria**:
1. Network partition → lease expiry → recovery
2. Stale completions rejected after reconnection

---

### TASK-070: Demo Workflows

**Title**: Shell scripts that submit demo workflows

**Prerequisites**: TASK-040, TASK-047

**Scope**:
- `scripts/demo.sh`

**Implementation procedure**:
1. Demo 1: ETL pipeline (4 tasks, diamond DAG)
2. Demo 2: Retry demo (task that fails twice then succeeds)
3. Demo 3: Priority demo (two workflows with different priorities)
4. Demo 4: Agent demo (agent task with mock LLM)
5. Each demo: submit → start → poll until complete → print results

**Acceptance criteria**:
1. `make demo` submits and runs all demo workflows
2. Each demo produces visible output

---

### TASK-071: Performance Benchmark Suite

**Title**: Measure key performance metrics

**Prerequisites**: TASK-047, TASK-052, TASK-059, TASK-066

**Scope**:
- `scripts/benchmark.sh`

**Implementation procedure**:
1. Throughput: 100 workflows × 5 tasks, 3 workers, measure completion time
2. Claim latency: time from QUEUED to LEASED (query database)
3. Recovery time: worker kill to task re-queue (time from kill to next claim)
4. Print results as table

**Acceptance criteria**:
1. Benchmarks produce reproducible numbers
2. Results printed in a formatted table

---

### TASK-072: CLI Client

**Title**: Go CLI for interacting with AEGIS

**Prerequisites**: TASK-071

**Scope**:
- `aegis-cli/cmd/cli/main.go`

**Implementation procedure**:
1. Subcommands:
   - `aegis-cli workflow create -f workflow.json`
   - `aegis-cli workflow list`
   - `aegis-cli workflow get <id>`
   - `aegis-cli workflow start <id>`
   - `aegis-cli workflow cancel <id>`
   - `aegis-cli task list <workflow-id>`
   - `aegis-cli worker list`
   - `aegis-cli dlq list`
2. Table-formatted output
3. `--server` flag (defaults to http://localhost:8080)

**Acceptance criteria**:
1. CLI interacts with all major endpoints
2. Output is readable and formatted

---

### TASK-073: End-to-End System Tests

**Title**: Full system tests exercising all features

**Prerequisites**: TASK-072

**Implementation procedure**:
1. Full lifecycle: create → start → execute → complete
2. Failure + retry → success
3. Failure + dead-letter → DLQ entry → retry from DLQ
4. Worker kill → recovery → completion
5. DAG execution (diamond pattern)
6. Rate limiting enforcement
7. Agent task execution

**Acceptance criteria**:
1. All system tests pass with Docker Compose
2. Zero data loss in all scenarios

---

### TASK-074: README & Documentation

**Title**: Comprehensive README for portfolio presentation

**Prerequisites**: TASK-073

**Scope**:
- `README.md`

**Implementation procedure**:
1. Project title, one-line description
2. Architecture diagram (Mermaid or ASCII)
3. Technology stack table (Java 21 + Spring Boot 3, Go, PostgreSQL, Redis)
4. Quick start: `make run` → `make demo` → open dashboard
5. Dashboard screenshot (or description)
6. Key design decisions:
   - Polyglot (Java server + Go workers)
   - SKIP LOCKED as task queue
   - Lease-based ownership with heartbeats
   - DAG execution with Kahn's algorithm
7. API reference summary
8. Recovery demo instructions: `make chaos`
9. Test instructions: `make test`
10. Architecture sections: state machine, failure scenarios, consistency guarantees

**Acceptance criteria**:
1. New person can run the project with `make run && make demo`
2. Architecture is clearly explained
3. Polyglot decision is justified
4. Interview talking points are evident
5. README is portfolio-quality

---

## Task Dependency Index

| Task | Title | Phase | Prerequisites |
|---|---|---|---|
| TASK-001 | Project Scaffolding & Polyglot Monorepo | 1 | — |
| TASK-002 | Docker Compose Infrastructure | 1 | 001 |
| TASK-003 | Database Connection & Flyway | 1 | 002 |
| TASK-004 | Core Domain Models (Java + Go) | 1 | 001 |
| TASK-005 | Database Schema & Flyway Migrations | 1 | 003 |
| TASK-006 | Repository — Workflows | 1 | 004, 005 |
| TASK-007 | Repository — Tasks (SKIP LOCKED) | 1 | 004, 005 |
| TASK-008 | Repository — Workers, Attempts, DLQ | 1 | 004, 005 |
| TASK-009 | Configuration Management | 1 | 001 |
| TASK-010 | Spring Boot Server Foundation | 2 | 006, 007, 008, 009 |
| TASK-011 | Workflow API Endpoints | 2 | 010 |
| TASK-012 | Task State Machine | 2 | 010 |
| TASK-013 | Task & Worker API Endpoints | 2 | 011 |
| TASK-014 | Dead-Letter API Endpoints | 2 | 011, 012 |
| TASK-015 | Request Validation & Error Handling | 2 | 013 |
| TASK-016 | API Integration Tests | 2 | 014, 015 |
| TASK-017 | SKIP LOCKED Task Queue | 3 | 007, 010 |
| TASK-018 | Task Dispatcher Service | 3 | 017 |
| TASK-019 | Priority Queue Support | 3 | 017 |
| TASK-020 | Queue Metrics & Monitoring | 3 | 018, 019 |
| TASK-021 | Worker Binary Scaffold (Go) | 4 | 010, 012 |
| TASK-022 | Task Lease Acquisition | 4 | 021 |
| TASK-023 | Heartbeat Client | 4 | 022 |
| TASK-024 | Graceful Shutdown | 4 | 021 |
| TASK-025 | Task Executor Framework | 4 | 023 |
| TASK-026 | Lease Renewal & Extension | 4 | 025 |
| TASK-027 | Worker Registration & Discovery | 4 | 021 |
| TASK-028 | Worker E2E Integration Test | 4 | 023, 025, 027 |
| TASK-029 | Heartbeat Monitor Service | 5 | 007, 008, 010 |
| TASK-030 | Lease Expiry Detection & Recovery | 5 | 029 |
| TASK-031 | Stale Completion Rejection | 5 | 030 |
| TASK-032 | Worker Health Tracking | 5 | 029 |
| TASK-033 | Monitor Integration Tests | 5 | 030, 031, 032 |
| TASK-034 | DAG Validation (Kahn's Algorithm) | 6 | 004 |
| TASK-035 | Dependency Resolution & Readiness | 6 | 034, 007 |
| TASK-036 | Scheduler Service | 6 | 035 |
| TASK-037 | Workflow State Aggregation | 6 | 035 |
| TASK-038 | Workflow Start & Root Scheduling | 6 | 036, 037 |
| TASK-039 | Workflow Completion Detection | 6 | 038 |
| TASK-040 | Workflow Cancellation | 6 | 038, 039 |
| TASK-041 | Retry with Exponential Backoff | 7 | 018, 029 |
| TASK-042 | Task Timeout Enforcement | 7 | 029 |
| TASK-043 | Dead-Letter Queue Implementation | 7 | 007 |
| TASK-044 | Idempotency Key Framework | 7 | 043, 041 |
| TASK-045 | Duplicate Execution Prevention | 7 | 007 |
| TASK-046 | Reliability Integration Tests | 7 | 041, 042, 044, 045 |
| TASK-047 | Reliability System Verification | 7 | 046 |
| TASK-048 | Redis Connection & Client | 8 | 009 |
| TASK-049 | Token Bucket Rate Limiter | 8 | 048 |
| TASK-050 | Rate-Limited Dispatching | 8 | 049, 017 |
| TASK-051 | Fair Scheduling Across Workflows | 8 | 050 |
| TASK-052 | Rate Limiting Integration Tests | 8 | 050, 051 |
| TASK-053 | Prometheus Metrics (Micrometer) | 9 | 010 |
| TASK-054 | Health Check Endpoints | 9 | 053 |
| TASK-055 | Dashboard Backend API | 9 | 053 |
| TASK-056 | Dashboard Frontend | 9 | 055 |
| TASK-057 | Structured Logging | 9 | 053 |
| TASK-058 | Observability Integration Tests | 9 | 054, 056, 057 |
| TASK-059 | Observability System Verification | 9 | 058 |
| TASK-060 | Agent LLM Interface & Mock (Go) | 10 | 004 |
| TASK-061 | Agent Executor & Tool Framework (Go) | 10 | 060, 025 |
| TASK-062 | Agent Execution Guardrails (Go) | 10 | 061 |
| TASK-063 | Approval Gate (Go) | 10 | 061 |
| TASK-064 | Agent Integration Tests | 10 | 062, 063 |
| TASK-065 | Agent Demo Workflow | 10 | 064 |
| TASK-066 | Agent System Verification | 10 | 065 |
| TASK-067 | Fault Injection Framework | 11 | 028, 033, 040 |
| TASK-068 | Worker Kill & Recovery Demo | 11 | 067 |
| TASK-069 | Network Partition Simulation | 11 | 067 |
| TASK-070 | Demo Workflows | 11 | 040, 047 |
| TASK-071 | Performance Benchmark Suite | 11 | 047, 052, 059, 066 |
| TASK-072 | CLI Client (Go) | 11 | 071 |
| TASK-073 | End-to-End System Tests | 11 | 072 |
| TASK-074 | README & Documentation | 11 | 073 |

---

*End of AEGIS Implementation Task Plan — Polyglot Architecture (Java 21 + Spring Boot 3 Server | Go 1.22+ Workers)*
