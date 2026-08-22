# ADR-0009: Circuit breaker parks work; deadlines drive the escalation

**Status:** Accepted
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

Two failure modes need answers, and they are easy to conflate:

1. **A downstream dependency is down.** The payment gateway returns 503 for
   everyone. Retrying immediately makes it worse and burns local capacity
   waiting on timeouts.
2. **A reply never arrives.** The orchestrator sent `CapturePayment` and heard
   nothing. It cannot distinguish "Payment crashed before starting" from
   "Payment captured the money and then crashed before replying".

## Decision

- A **circuit breaker** around the payment gateway client only. Rolling window
  of 20 calls, opens at 50% failure, open for 30s, then 3 half-open probes.
- When the breaker is open, the handler **does not reply**. It acknowledges the
  command and drops it, so the saga waits on its deadline and re-sends.
- A **deadline** on every non-terminal saga row, swept every 5s. Expiry feeds
  a synthetic `SagaTimeout` into the same transition table.
- The deadline, never the breaker, decides when a saga escalates.

## Options considered – what to do while the breaker is open

### Option A: Fail the step, publish `CaptureFailed`, compensate

**Pros:** simple, saga always terminates quickly.
**Cons:** actively harmful. A 30-second gateway blip becomes hundreds of
permanently cancelled orders that would all have succeeded. The compensations
for them hit the same dead gateway and fail too, so a transient outage turns
into a pile of `NEEDS_INTERVENTION` sagas.

### Option B: Park the work, let the deadline decide (chosen)

**Pros:** a transient outage costs latency instead of orders. The escalation
path is the saga's own deadline, which is where the "how long is too long"
decision belongs, because that is a business question about the order.
**Cons:** sagas sit in `AWAITING_CAPTURE` during an outage, so a dashboard
watcher sees a growing pile of pending orders.

### Option C: No breaker, rely on the saga's own retries alone

**Pros:** less code.
**Cons:** every request still pays the full gateway timeout before failing, so
handler threads and connections are consumed waiting on something known to be
down. The breaker's value is failing fast to protect local resources.

## Trade-off analysis

The breaker and the deadline answer different questions:

- The **breaker** answers "is it worth making this call right now?" It is a
  local resource-protection decision, and it should be invisible to the saga.
- The **deadline** answers "has this order waited too long to be worth
  completing?" That is a business decision, and it belongs to the
  orchestrator, which owns the saga.

Letting the breaker trigger compensation collapses those two questions into one.

## The unknown-outcome problem

A timeout in `AWAITING_CAPTURE` means I do not know whether money moved. The
reply may have been lost after a successful capture. Nothing inside the saga
can tell the two apart.

The answer is idempotency, not compensation. The orchestrator re-sends the same
`CapturePayment` with the same `idempotencyKey`. Payment Service checks its own
`captures` table first and replies with the existing capture if it has one.
Otherwise it calls the gateway with that same key, and a gateway that already
processed the key returns the original capture instead of charging twice.

That covers both halves of the window. A crash after the gateway call but
before the local write is caught by the gateway's key. A lost reply is caught
by the local table. See [ADR-0013](./0013-step-ordering-by-reversibility.md)
for why the alternative, refunding on an unknown outcome, is the wrong move.

After 3 attempts the saga moves to `NEEDS_INTERVENTION`. That state means I
cannot determine whether the capture landed. Money is not stuck.
The authorization either captured, in which case a human rolls the order
forward, or it expires by itself in about 7 days.

## Compensation runs only before the pivot

Capture is the saga's pivot. Steps before it are compensatable, and the only
compensation in the system is `VoidAuthorization`. Steps after it are
retriable: `ConfirmOrder` targets my own Order Service and is re-emitted until
it succeeds, never compensated.

That leaves no compensation that can fail without a way out. A failed void
self-heals, because an uncaptured authorization expires on its own. After 3
attempts the saga ends at `CANCELLED` with a warning.

## Consequences

- Easier: transient outages degrade to latency; the escalation path is
  explicit and testable.
- Harder: sagas can sit pending for a while during an outage, so "oldest
  non-terminal saga age" needs to be on the dashboard; the deadline value
  becomes a tuning knob that must be documented.
- Revisit if: a step is ever added after the pivot that can genuinely fail in a
  way retry cannot fix. Then either the ordering changes so it runs before the
  capture, or it stops being part of this saga.

## Action items

1. [ ] Breaker in `packages/messaging`, wrapping only the gateway client.
2. [ ] Breaker state (`closed`/`open`/`half-open`) exposed on `/health` and on
   the dashboard.
3. [ ] `deadline_at` column + 5s sweeper using `FOR UPDATE SKIP LOCKED`.
4. [ ] E2E test: set `DROP_REPLY_RATE=1` for Payment, assert the capture is
   re-sent with the same key, the gateway stub records exactly one charge, and
   the order reaches `CONFIRMED`.
5. [ ] E2E test: `GATEWAY_DOWN=true`, assert sagas stay pending and no order
   is cancelled before the deadline.
