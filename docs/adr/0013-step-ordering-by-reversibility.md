# ADR-0013: Order saga steps by reversibility, irreversible last

**Status:** Accepted. Reservation lifetime is owned by [ADR-0014](./0014-reservation-lease.md)
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

Once payment is split into an authorization taken before the order exists and a
capture run inside the saga (ADR-0012), the order of the saga's steps stops
being arbitrary. It decides what compensation costs.

The two compensations available on the payment side are not comparable:

| Compensation | Undoes | Cost | Customer sees |
|---|---|---|---|
| **Void** | An uncaptured authorization | Free, instant | Nothing |
| **Refund** | A completed capture | Gateway fees on both legs, days to settle | A charge, then a refund |

A refund also generates support contacts from people asking why they were
billed for a cancelled order. The step ordering decides which of the two the
common failure path uses.

## Decision

Order the saga so that cheap, reversible, customer-invisible steps run first,
and the irreversible customer-visible step runs last:

```mermaid
flowchart LR
    A["authorize<br/>(frontend, pre-saga)"] --> R["reserve<br/>inventory"]
    R --> C["capture<br/>payment"]
    C --> F["confirm<br/>order"]

    R -.->|"failure: void"| A
    C -.->|"failure: release"| R

    classDef irrev fill:#5c1a1a,stroke:#300d0d,color:#fff
    class C irrev
```

Inventory failure therefore compensates with a **void**, so the customer never
sees a charge for an order that could not be fulfilled. Capture is the **pivot
transaction**: every step before it is compensatable, every step after it is
retriable, and the only compensation on the payment side is the void. The one
saga issues no refund on its own, because the reservation is still held when the
capture completes and cannot be lost to a clock (ADR-0014). An operator can, from
a parked saga, which is the only edge into `REFUNDING`.

## Options considered

### Option A: Capture first, then reserve inventory

| Dimension | Assessment |
|---|---|
| Common failure (out of stock) | Capture already done – requires a refund |
| Customer impact of that failure | Charge and refund on the statement |
| Money exposure | None – funds captured before stock is committed |
| Compensation that can fail | Refund, which has no further compensation |

**Pros:** money is secured before any stock is committed, and a failed capture
leaves nothing reserved to release.

**Cons:** out of stock is the most common failure in an e-commerce flow, so this
ordering makes the common case the expensive one, with gateway fees and a
support contact on every occurrence. A failed refund has no third direction
available (ADR-0009), and a refund would run on the everyday case rather than
never.

### Option B: Reserve inventory first, then capture (chosen)

| Dimension | Assessment |
|---|---|
| Common failure (out of stock) | Nothing captured – void the authorization |
| Customer impact of that failure | None |
| Money exposure | A held authorization, expires on its own |
| Compensation that can fail | Void, which self-heals on expiry |

**Pros:** when the void itself fails the remaining exposure is a hold that
expires in about seven days, a temporary reduction in available credit rather
than a wrong balance. Capture runs only after the one step that can fail for
business reasons has succeeded, so a capture failure is a payment problem.

**Cons:** stock is briefly reserved for an order that might not be billable, so
a burst of failing captures can hold inventory other customers could have
bought. That makes the reservation's lifetime a design question in its own right
rather than an implementation detail, which is what ADR-0014 settles.

### Option C: Reserve inventory and capture concurrently

**Pros:** one round trip saved, and the saga finishes marginally faster.

**Cons:** the two steps succeed and fail independently, so a run can end with a
capture and no stock, and recovering from that needs a refund. It also removes
the sequencing the rest of the design relies on: the orchestrator has one command
outstanding per order per topic, and that argument stops holding once two steps
are in flight against the same saga.

## Trade-off analysis

**The general rule.** Put the step whose compensation is cheapest and least
visible first and the irreversible step last. Steps are usually reorderable in a
way the compensations are not, so the ordering follows the rollback path.

**Post-pivot failures roll forward.** The compensatable steps are the
authorization and the reservation, and their only compensation is
`VoidAuthorization`. After the pivot nothing undoes the capture. `ConfirmOrder`
targets my own Order Service and `CommitInventory` targets my own Inventory
Service, and both are re-emitted until they succeed. The reservation is still
held when the commit runs, because nothing expires it, so the commit cannot fail
for lack of stock (ADR-0014).

**The asymmetry that makes it concrete.** A failed void self-heals: an unused
authorization expires by itself in about seven days and the money returns to the
customer's balance with no human involved. That is what makes the void a safe
compensation and the capture a genuine pivot.

**Idempotency resolves the unknown outcome.** Capture can time out with no
reply, and the orchestrator cannot tell whether money moved. On timeout it
re-emits `CapturePayment` with the same `idempotencyKey`, and a gateway that
already processed that key returns the original capture instead of charging
twice (ADR-0007). After 3 failed re-emissions the saga moves to
`NEEDS_INTERVENTION`, which on this path means the capture outcome is unknown
rather than that money is stuck.

**The saga issues no refund on its own.** The only edge into `REFUNDING` is the
`AdminRefund` action, used when the gateway has been unreachable long enough that
nothing automated can establish whether a capture landed. Customer-initiated
refunds, cancellation
after confirmation, returns and goodwill, are a separate flow with their own
lifecycle and are out of scope for this ADR.

**The fallback if the gateway lacked idempotency keys is already built.** The
retries rest on the gateway honouring a repeated key, and every major one does.
Establishing what happened does not: a captured authorization cannot be voided,
so `VoidAuthorization` returning `ALREADY_CAPTURED` reports the capture as
reliably as a status query would, with no key involved. DESIGN.md §5.5 uses it
for exactly that. Without keys the retry path would be unsafe and the escalation
path would still work.

## Consequences

- Easier: the common failure path costs nothing and is invisible to the
  customer, and the payment side carries one compensation instead of two.
- Harder: stock is held from before the capture until the order is confirmed or
  cancelled, so the reservation needs an explicit end on every path. ADR-0014
  owns how that works.
- Harder: correctness after the pivot depends on the gateway honouring a
  repeated `idempotencyKey`, an assumption the saga cannot verify. It belongs
  in the runbook.
- `VoidFailed` after 3 attempts can end the saga as `CANCELLED` with a warning
  rather than `NEEDS_INTERVENTION`, because the authorization expires on its
  own. The warning exists so the case is visible, not so anyone acts on it.
- The refund contracts exist but no automated transition emits them. Only the
  `AdminRefund` action does, so the saga never decides on its own to undo a
  capture.
- `NEEDS_INTERVENTION` from the payment side is reached one way: a capture whose
  outcome stays unknown after 3 re-emissions. The operator checks the gateway and
  rolls the order forward, or cancels and settles out of band.
- Revisit if: a step is added whose compensation is impossible rather than
  merely expensive, such as sending an email. It would have to run after the
  pivot, and the rule in this ADR would place it last.

## Action items

1. [ ] Order the transition table so `AWAITING_INVENTORY` precedes
   `AWAITING_CAPTURE`, matching the state diagram in `DESIGN.md`.
2. [ ] Add `VoidAuthorization` as a command with `AuthorizationVoided` and
   `VoidFailed` as replies in `packages/contracts`, plus the refund contracts
   used solely by `AdminRefund`.
3. [ ] Carry `idempotencyKey` on `CapturePayment` and re-emit the same key on
   timeout; Payment Service checks its capture table before calling the gateway
   and passes the key through to the gateway call.
4. [ ] Unit tests for the terminal paths: `VoidFailed` at attempt 3 reaches
   `CANCELLED`; a capture with no reply after 3 re-emissions reaches
   `NEEDS_INTERVENTION`.
5. [ ] Unit test: no transition anywhere in the table emits a refund. Assert it
   over the transition table rather than over one run.
7. [ ] Unit test: a capture reply lost after a successful charge, followed by a
   re-emission with the same key, results in exactly one charge on the gateway
   stub.
8. [ ] E2E test: force an inventory failure and assert the gateway stub
   recorded a void and no capture.
