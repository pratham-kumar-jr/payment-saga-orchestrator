# ADR-0008: Non-blocking retry via tiered delay topics, plus a replayable DLQ

**Status:** Accepted for the DLQ. Delay tiers are not used on command or reply topics
**Date:** 2026-08-09
**Deciders:** Pratham

> **Scope.** Retry belongs to one component, and for every saga step that is the
> orchestrator: it alone knows the attempt count, the deadline, and what giving
> up costs. Participants report an outcome and never schedule their own retry,
> so command and reply topics have no delay tiers (DESIGN.md §8.1). The tier
> design below stands unchanged for any consumer no saga drives, and would be
> built as described if one is added. The DLQ half of this ADR is unaffected and
> is what poison messages still use.
>
> The layered version failed for a reason worth keeping: a tier retry
> republishes the same `messageId`, so the inbox skips it whenever the original
> handler succeeded. Tiers therefore cannot recover a lost reply, which is the
> case the saga's deadline exists for. Running both meant two mechanisms
> retrying one failure, three messages in flight per order, and stragglers
> landing after the saga had finished.

## Context

Some failures are transient – a database connection reset, a gateway 503 – and
should be retried. The obvious implementation, `await sleep(backoff)` inside
the message handler, is wrong in Kafka for two reasons:

1. **Head-of-line blocking.** The consumer owns its partitions. Sleeping on
   one message stalls every other message on those partitions, including
   messages for completely unrelated orders.
2. **Rebalance.** Exceed `max.poll.interval.ms` and the broker concludes the
   consumer is dead, kicks it from the group, and triggers a rebalance, which
   stops *all* consumers in the group briefly. A backoff of a few minutes
   turns into a cluster-wide stutter.

## Decision

Non-blocking retry with **tiered delay topics**: `5s → 30s → 5m → DLQ`.

A failed message is republished to `<topic>.retry.5s` with headers `x-attempt`
and `x-not-before`, and the original is acknowledged immediately. A dedicated
retry consumer per tier forwards messages back to the main topic once due, or
promotes them to the next tier on repeated failure.

## Options considered

### Option A: In-handler sleep

**Pros:** trivial, preserves ordering.
**Cons:** the two problems above. Acceptable only for very short backoffs
(<1s) as a first-attempt optimisation, which I do allow: one immediate retry
inside the handler before falling back to tiers.

### Option B: Tiered delay topics (chosen)

**Pros:** the main partition is never blocked; delay is bounded and
observable; each tier's lag is a visible metric; the DLQ boundary is explicit.

**Cons:** more topics; a retried message can arrive after a newer one, so
per-key ordering is broken; the delay consumer needs careful pause/heartbeat
handling.

### Option C: A single delay topic with per-message delays

**Cons:** messages become due out of order, so the consumer must reorder or
repeatedly seek. That is a scheduler, and writing a scheduler on top of a log
is a project of its own.

### Option D: External scheduler (a `delayed_messages` table + a poller)

**Pros:** arbitrary delays, easy to inspect.
**Cons:** duplicates the outbox machinery for a second purpose and puts retry
load on the database. Reasonable alternative; rejected for keeping the retry
path inside Kafka where its lag is visible alongside everything else.

## Trade-off analysis

**Uniform delay per tier.** Every message in `retry.30s` was scheduled with the
same 30-second delay, so the topic is already ordered by due time. The retry
consumer only has to look at the head of the partition: if the head is not due,
nothing behind it is due either, so it can pause without missing work. Mixing
delays destroys that property and turns a simple loop into priority-queue
logic.

**Broken ordering is acceptable here.** Losing per-key ordering is normally a
serious cost. In this system it is not, because the saga serialises: the
orchestrator does not emit step N+1 until step N replies. Per-order in-flight
command count is exactly 1, so a retried message has no newer message to
overtake. That safety comes from the saga design, not from Kafka, and it stops
holding the moment a service starts emitting concurrent commands for one order.
I'll state that condition in a comment next to the retry code.

**What must never be retried.** A poison message – malformed JSON, Zod
validation failure, unknown `messageType` – will fail identically on every
attempt. Retrying it burns three tiers of latency to reach the same DLQ. Poison
goes straight to `.dlq`, skipping all tiers. A **business failure** (card
declined, out of stock) is a valid outcome: it gets published as a `*Failed`
reply and drives compensation. It must never touch a retry topic or a DLQ.

## DLQ design

`<topic>.dlq`, 1 partition, 30-day retention.

The original message body is preserved **byte-for-byte**. All diagnosis goes in
headers: `x-error-class`, `x-error-message`, `x-stack`, `x-original-topic`,
`x-original-partition`, `x-original-offset`, `x-attempts`, `x-failed-at`.

Preserving the body is what makes replay possible, so the project ships a
`dlq-replay` CLI: inspect, filter, and republish selected messages back to the
original topic with the attempt counter reset.

## Consequences

- Easier: transient failures self-heal; the main topic never stalls; retry lag
  and DLQ depth are first-class dashboard numbers.
- Harder: 3 extra topics per consumed topic; the pause/heartbeat code is the
  fiddliest part of the codebase and needs a comment block explaining why it
  looks the way it does.
- Alert on any non-zero DLQ depth. Every entry there is a bug and needs a
  human to look at it.

## Action items

1. [ ] `packages/messaging` exposes `consumeWithRetry({topic, tiers, handler,
   classify})` so no service hand-rolls this.
2. [ ] `classify(error)` returns `business | transient | poison | unknown` and
   is unit-tested against every error the services can throw.
3. [ ] `dlq-replay` CLI.
4. [ ] E2E test: publish a malformed message, assert it lands in the DLQ
   within one poll.
