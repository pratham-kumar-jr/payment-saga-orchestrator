# ADR-0007: Inbox table for consumer idempotency, not Kafka EOS

**Status:** Accepted
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

Kafka consumption is at-least-once by construction. The consumer processes a
message, then commits the offset. A crash in between means the message is
delivered again after restart. Committing the offset first would instead lose
messages. There is no ordering of those two operations that gives
exactly-once, because they are in different systems.

So every consumer will see duplicates. I need something that stops a duplicate
`CapturePayment` from charging the customer twice.

## Decision

An **inbox table** in each consuming service's own database:

```sql
CREATE TABLE processed_messages (
  consumer_group TEXT NOT NULL,
  message_id     TEXT NOT NULL,
  processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, message_id)
);
```

The dedupe insert, the business writes, and any outbox insert happen in **one
database transaction**. The Kafka offset is committed only after that
transaction commits.

## Options considered

### Option A: Kafka exactly-once semantics (transactions)

**Pros:** built in; `sendOffsetsToTransaction` makes consume-transform-produce
atomic.

**Cons:** the atomicity covers Kafka only. The moment a handler writes to
Postgres, that write is outside the Kafka transaction, so a crash can commit
the DB write and abort the Kafka transaction, or the reverse. EOS solves
Kafka→Kafka, which I do not have, and leaves Kafka→Postgres, which I do. It
also costs throughput and adds `read_committed` semantics to reason about.

### Option B: Inbox table (chosen)

**Pros:** the guard lives in the same transaction as the side effect, so there
is no window where "handled" is recorded without the work being done, or vice
versa. Works with any database. Explicit and inspectable – I can query which
messages a service has seen.

**Cons:** a write per message even when the message is a duplicate; the table
grows and needs pruning; it does not protect side effects that live outside
the database (an email already sent stays sent).

### Option C: Natural idempotency only

Make every handler naturally idempotent (`INSERT ... ON CONFLICT`, `UPDATE ...
WHERE state = 'X'`) and skip the table.

**Pros:** no bookkeeping, no growth.
**Cons:** works for some handlers and not others, so it is a per-handler
correctness argument rather than a platform guarantee. One handler that
appends to a ledger breaks it. I use it as a *second* layer.

## Trade-off analysis

Idempotency has to be enforced at the same transaction boundary as the side
effect. Anything else – an in-memory set, a Redis `SETNX`, a check-then-act
against a separate store – leaves a window where the process can die between
recording "seen" and doing the work.

There are three separate problems here, and the inbox only solves the middle
one:

| Problem | Solution |
|---|---|
| Producer retries after a lost ack | `enable.idempotence=true` on the producer |
| Consumer reprocesses after a crash | inbox table |
| External gateway charged twice | business idempotency key `sagaId:step` sent to the gateway |

## Consequences

- Easier: every handler is safe to retry; the outbox can freely publish
  duplicates; a re-sent command is harmless.
- Harder: one extra write per message; the table must be pruned (7 days,
  longer than any redelivery window); handlers must be disciplined about
  keeping all side effects inside the transaction.
- The orchestrator gets a second, independent layer for free: its transition
  table treats an unexpected message as a no-op, so a duplicate that somehow
  bypassed the inbox still cannot corrupt saga state. This failure mode
  corrupts silently, so a second layer is worth the cost.

## Action items

1. [ ] `withIdempotency(tx, group, messageId, fn)` helper in
   `packages/messaging` – handlers cannot forget it if it is the only way to
   get a transaction.
2. [ ] Nightly prune job, 7-day window.
3. [ ] Integration test: deliver the same message three times, assert exactly
   one charge and one outbox row.
4. [ ] Metric: duplicate-suppressed count. A sudden spike is an early warning
   that a consumer is crash-looping before committing offsets.
