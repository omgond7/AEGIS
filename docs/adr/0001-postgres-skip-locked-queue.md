# ADR-0001: PostgreSQL `SKIP LOCKED` as the task queue

- **Status:** Accepted
- **Context area:** dispatch, consistency

## Context

AEGIS has to hand each runnable task to exactly one worker, survive crashes on either side, and keep task state (`QUEUED`, `LEASED`, `RUNNING` and so on) consistent with what is actually dispatched.

The usual design pairs a database (state) with a broker such as Kafka, RabbitMQ or SQS (dispatch). That creates a **dual-write problem**: "mark task queued" and "publish message" are two systems, and any crash between them yields either a queued task nobody will receive or a message for a task whose state was never committed. The standard fixes, transactional outbox and CDC, add more infrastructure.

## Decision

Use the `tasks` table itself as the queue. Workers claim through the control plane with a single statement:

```sql
WITH claimable AS (
  SELECT id FROM tasks
  WHERE status = 'QUEUED' AND (queued_at IS NULL OR queued_at <= NOW())
  ORDER BY priority DESC, queued_at ASC
  LIMIT 1
  FOR UPDATE SKIP LOCKED
)
UPDATE tasks SET status = 'LEASED', lease_id = gen_random_uuid(), lease_version = lease_version + 1, …
FROM claimable WHERE tasks.id = claimable.id
RETURNING tasks.*;
```

The claim is supported by a partial index `ON tasks(priority DESC, queued_at) WHERE status = 'QUEUED'`.

## Consequences

**Positive**
- State change and dispatch are **one ACID transaction**, so the dual-write problem disappears.
- `SKIP LOCKED` lets any number of concurrent claimers proceed without blocking each other or double-claiming. In measurement this gave a 0.61 ms mean claim and ≤ 3 ms p99 with 15 concurrent slots.
- Priorities, delayed retries (future `queued_at`), capability routing (`type = ANY(…)`) and cancellation are just `WHERE` clauses, with no broker features to configure.
- One stateful dependency to operate, back up and reason about.

**Negative**
- Throughput is bounded by a single Postgres primary. That suits workloads of thousands to tens of thousands of tasks per second, not millions.
- Workers poll (with backoff) rather than receive pushes, which adds wake-up latency when idle.
- Churn on `tasks` creates dead tuples, so autovacuum tuning matters at high volume.

**Mitigations / future work**
- `LISTEN/NOTIFY` to wake idle workers.
- Partition `tasks` by hash of `workflow_id`, or shard queues across primaries, if a single primary becomes the bottleneck.

## Alternatives considered

| Option | Why not |
| :-- | :-- |
| Kafka | Partition-bound consumer parallelism, no per-message priority or delay, dual-write with the state DB |
| RabbitMQ / SQS | Dual-write again; visibility timeouts duplicate the lease logic AEGIS needs anyway |
| Redis lists / streams | Not durable enough to be the source of truth; still a dual write |
| `SELECT … FOR UPDATE` without `SKIP LOCKED` | Every claimer serialises behind the first locked row |
