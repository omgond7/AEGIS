# ADR-0002: Java control plane, Go workers, HTTP-only boundary

- **Status:** Accepted
- **Context area:** system decomposition

## Context

The system has two very different jobs:

1. **Deciding**: validating DAGs, enforcing the state machine, running transactional recovery and aggregating workflow state. It is correctness-critical, transaction-heavy and stateful.
2. **Doing**: running arbitrary task code, calling LLM APIs and waiting on humans. It is I/O-bound, failure-prone and needs to scale horizontally and cheaply.

Putting both in one process couples their failure modes and scaling. Letting workers write to the database directly would spread the invariants across every worker binary and multiply DB connections by the fleet size.

## Decision

- **Control plane in Java 21 / Spring Boot 3.** It gets mature transaction management, Bean Validation, Micrometer, Testcontainers support, and virtual threads for cheap blocking I/O ([ADR-0004](0004-virtual-threads-over-reactive.md)).
- **Workers in Go.** Small static binaries, millisecond start-up, a goroutine per task and simple `context` cancellation, which is ideal for "stop now, you lost the lease".
- **Hard boundary:** workers talk to the control plane **only over HTTP/JSON**, and they have no database or Redis credentials.

## Consequences

**Positive**
- Every invariant is enforced in one codebase, inside one transaction boundary.
- The DB connection count is set by the control plane's pool (25), not by the number of workers.
- Workers are disposable. Killing one is a normal event, which the chaos scripts do routinely.
- The schema can evolve without redeploying the fleet, as long as the HTTP contract holds.
- Each runtime is used where it is strongest.

**Negative**
- Two languages, two toolchains, two test stacks.
- The HTTP contract must be kept in sync by hand. A real example: the CLI originally decoded `camelCase` while the server emits `snake_case`, and that bug was found and fixed while documenting the project. Contract tests or a generated client (OpenAPI) would prevent the whole class of bug.
- An extra network hop per state change compared with in-process execution.

## Alternatives considered

| Option | Why not |
| :-- | :-- |
| Single Java service with in-process executors | Task failures and load share the control plane's fate; scaling execution means scaling the brain |
| Go everywhere | Possible, but Spring's transaction, validation and test ecosystem made the correctness-heavy side faster to build well |
| Workers with direct DB access | Invariants duplicated in every worker; connection explosion; schema coupling |
| gRPC instead of HTTP/JSON | Better typing and streaming, but harder to debug with `curl` and the dashboard; a reasonable later upgrade |
