# ADR-0004: Virtual threads (Project Loom) instead of reactive WebFlux

- **Status:** Accepted
- **Context area:** control-plane concurrency model

## Context

The control plane is I/O-bound. Almost every request does a JDBC round-trip to Postgres, and many hold short transactions. With a fleet polling and heartbeating, concurrent in-flight requests scale with `workers × max_concurrency`. On platform threads, each blocked request pins an OS thread (~1 MB stack), so the classic answer has been reactive programming (WebFlux, R2DBC).

Reactive code fragments stack traces, complicates transactions, and turns straightforward business logic into operator chains. For a correctness-critical state machine, readability and debuggability matter more than raw efficiency.

## Decision

Run Spring Boot 3 on **Java 21 virtual threads** (`spring.threads.virtual.enabled: true`) and keep a conventional blocking stack: Spring MVC, JDBC/HikariCP and `@Transactional`.

## Consequences

**Positive**
- Plain, imperative, debuggable code with full stack traces, ordinary `@Transactional` and ordinary JDBC.
- Thousands of concurrent blocked requests cost kilobytes each, not megabytes.
- The whole Spring/JDBC/Testcontainers ecosystem works unchanged.

**Negative / watch-outs**
- Requires Java 21+.
- Real concurrency is still capped by the DB pool (25 connections). Virtual threads make *waiting* cheap, not the database faster.
- Virtual threads can pin their carrier inside `synchronized` blocks during blocking I/O, so hot paths should avoid `synchronized` around I/O.

## Alternatives considered

| Option | Why not |
| :-- | :-- |
| WebFlux + R2DBC | Higher complexity, weaker transaction ergonomics, harder debugging, for a workload that is DB-bound anyway |
| Platform thread pool (classic MVC) | Works, but needs careful pool sizing and wastes memory under many idle connections |
| Kotlin coroutines | Similar benefits, but adds a language |
