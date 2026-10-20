# Architecture Decision Records

Short records of the decisions that shape AEGIS: the context, what was chosen, what it costs, and what was rejected.

| # | Decision | Status |
| :-- | :-- | :-- |
| [0001](0001-postgres-skip-locked-queue.md) | PostgreSQL `SKIP LOCKED` as the task queue | Accepted |
| [0002](0002-polyglot-java-control-plane-go-workers.md) | Java control plane, Go workers, HTTP-only boundary | Accepted |
| [0003](0003-lease-fencing-tokens.md) | Leases with fencing tokens for task ownership | Accepted |
| [0004](0004-virtual-threads-over-reactive.md) | Virtual threads instead of reactive WebFlux | Accepted |
