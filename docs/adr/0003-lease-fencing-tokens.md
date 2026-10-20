# ADR-0003: Leases with fencing tokens for task ownership

- **Status:** Accepted
- **Context area:** fault tolerance, correctness

## Context

Workers fail in ways the control plane can't tell apart: a crashed process, a long GC or CPU stall, and a network partition all look like "no heartbeats". The control plane must eventually give the task to someone else, or work stalls forever. But the original worker may still be alive. When it reconnects, it will try to commit a result for a task that has since been re-run: the **zombie worker** problem.

Timeouts alone don't solve this, because no timeout can distinguish "dead" from "slow".

## Decision

Ownership is a **lease** made of `lease_id` (UUID), `lease_version` (monotonic integer) and `lease_expires_at`.

- **Claim** issues a new `lease_id` and increments `lease_version`.
- **Heartbeats** extend `lease_expires_at`, but only for the current `lease_id`.
- **MonitorEngine** reclaims leases past expiry: it nulls `lease_id`, increments `lease_version` and re-queues the task (or dead-letters it if retries are exhausted).
- **Every worker write** (`start`, `heartbeat`, `complete`, `fail`) is conditional on the presented `lease_id`. A mismatch returns **`409 LEASE_EXPIRED`** and nothing is written.
- **Workers** cancel the task's `context` as soon as a heartbeat returns `409`, so zombies stop early instead of finishing pointless work.

This is the fencing-token pattern: the storage layer (Postgres, through the control plane) rejects writes from any owner older than the current one.

## Consequences

**Positive**
- At most one result is ever committed per task, regardless of timing. This is verified live by `make demo-fencing` and by `StaleCompletionIntegrationTest`.
- Recovery needs no coordination with the failed worker.
- `lease_version` makes ownership changes auditable.

**Negative / accepted trade-offs**
- **Execution is at-least-once.** A worker can perform an external side effect and then lose its lease before committing. AEGIS guarantees exactly-once *commit*, not exactly-once *effect*. Tasks with non-idempotent side effects must use `idempotency_key` (or make the downstream call idempotent).
- Failure detection latency is bounded below by the heartbeat timeout: `heartbeat_timeout_seconds` plus one monitor tick (≤ 10 s). Shorter timeouts recover faster but risk reclaiming slow-but-healthy work.

## Alternatives considered

| Option | Why not |
| :-- | :-- |
| Timeout + re-queue, no fencing | Zombie writes silently overwrite or duplicate results |
| Distributed locks (Redis / ZooKeeper) | Locks without fencing tokens have the same zombie problem, plus another system to run |
| Exactly-once via 2PC with every side-effect target | Impractical for arbitrary external APIs and LLM calls |
