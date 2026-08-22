# ADR-0006: Transactional outbox with a polling relay (not CDC)

**Status:** Accepted
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

The Order Service must persist an order *and* publish `OrderCreated`. Those are
two systems with no shared transaction. This is the dual-write problem. There is
no clean solution, only workarounds that move the failure to a place where it is
recoverable.

The two naive orderings:

- **DB commit, then publish.** Crash in between and the order exists while
  nothing downstream knows. The row sits there forever. Silent data loss.
- **Publish, then DB commit.** Crash in between and the whole saga runs for an
  order that does not exist, producing real side effects for phantom data.

Retry logic does not fix either one, because the process can die at any
instruction.

## Decision

**Transactional outbox.** The handler only ever writes to its own database: the
business rows and an `outbox` row in one transaction. A separate relay reads
the outbox and publishes to Kafka.

The relay is a **polling publisher** using `SELECT ... FOR UPDATE SKIP LOCKED`.
Every service that publishes gets one: Order, Orchestrator, Payment and
Inventory. Notification publishes nothing and is excluded.

## Options considered

### Option A: Polling relay (chosen)

| Dimension | Assessment |
|---|---|
| Complexity | Low – ~80 lines, no new infra |
| Latency | Poll interval (200ms) + publish |
| DB load | Constant small query; mitigated by a partial index |
| Legibility | High – a reader can follow the whole mechanism |

**Pros:** self-contained and testable without a broker. The mechanism is
application code I can step through, not connector configuration.

**Cons:** polls even when idle; adds latency proportional to the interval;
needs care to publish in id order.

### Option B: CDC with Debezium

| Dimension | Assessment |
|---|---|
| Complexity | High – Kafka Connect cluster, connector config, WAL slots |
| Latency | Near-zero |
| DB load | Minimal – reads the WAL, no polling |
| Legibility | Low – the mechanism is a JSON connector config |

**Pros:** the correct production answer at scale. No polling load, lowest
latency, and it cannot miss a row because it reads the write-ahead log itself.

**Cons:** two more containers, and replication slots that fill the disk if a
connector stalls. The interesting logic moves into a config file I cannot
unit-test.

### Option C: Publish from an `AFTER COMMIT` hook

**Cons:** there is no reliable after-commit hook across a process crash. This is
"DB then publish" with extra steps.

## Trade-off analysis

Both options implement the same pattern. They differ in who reads the outbox.
I chose the polling relay because it adds no infrastructure and I can test the
whole path with a fake producer. Debezium's advantages, latency and DB load,
only matter at a throughput this project does not target.

The README should say that Debezium is the production answer and roughly where
the polling relay stops being adequate.

## Implementation notes

- Partial index `WHERE published_at IS NULL` keeps the poll cheap regardless of
  table size.
- Publish strictly in `id` order and await each ack before marking published,
  so per-key ordering survives.
- `SKIP LOCKED` lets multiple relay instances run without double-publishing,
  though ordering then only holds per batch. That is acceptable here, because
  the orchestrator serialises per order anyway.
- Crash after publish, before mark → duplicate publish. That is expected and
  is why the inbox exists ([ADR-0007](./0007-inbox-idempotency.md)).
  The outbox guarantees **at-least-once, never zero**; the inbox turns that
  into effectively-once.
- Prune published rows nightly.

## Consequences

- Easier: no lost or phantom events, ever; the relay is unit-testable with a
  fake producer.
- Harder: a small constant DB load; publish latency bounded by the poll
  interval; a stalled relay is invisible without a metric, so expose outbox
  lag (`now() - min(created_at) WHERE published_at IS NULL`) and alert on it.

## Action items

1. [ ] `packages/outbox` – table DDL, `enqueue(tx, message)`, relay loop.
2. [ ] Outbox-lag gauge exposed and shown on the dashboard.
3. [ ] Integration test: kill the relay mid-batch, restart, assert every
   message arrives at least once and the DB is consistent.
