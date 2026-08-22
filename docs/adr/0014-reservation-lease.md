# ADR-0014: Reservations end by command, not by clock

**Status:** Accepted
**Date:** 2026-08-16
**Deciders:** Pratham

## Context

The saga runs authorize (in the browser, before the order exists – ADR-0012),
reserve inventory, capture payment, confirm order. ADR-0013 left the reservation
lifetime as an action item: `ReserveInventory` places a hold, and something has
to decide when that hold ends.

Two mechanisms can end it. A clock owned by the Inventory Service, or a command
from the orchestrator. The design originally used both: a TTL for safety, plus
`CommitInventory` and `ReleaseInventory` on the explicit paths. That combination
is what this ADR revisits.

**The problem with the clock is that it can fire under a live saga.** A hold
whose TTL expires mid-saga is returned to the pool and can be taken by another
order. If that happens after the capture, `CommitInventory` lands with nothing
to commit: money taken, goods not deliverable. The saga did nothing wrong, and
neither did Inventory. A timer nobody was watching moved underneath both.

Everything that followed was an attempt to contain that. A boot-time assertion
that the TTL exceeds the whole pre-pivot retry budget. Pinning the hold at the
pivot by setting `expires_at = NULL`, so post-pivot steps could retry without
racing it. A `REACQUIRING_INVENTORY` state to buy the stock back. An
`oversell_grace_period` to bound the attempt. A `REFUNDING` state, and the only
refund transition in the system, to end honestly when it failed.

Six mechanisms, one cause.

## Decision

**A reservation has no expiry. It ends only when the orchestrator says so.**

- `ReserveInventory` creates a hold. The row records `held_since` and carries no
  expiry column.
- `CommitInventory` converts the hold into a sale. The units left availability
  when the hold was created, so this drops `on_hand` without moving availability
  again.
- `ReleaseInventory` returns it to the pool.
- Every failure path in DESIGN.md §5.1 emits one of the two. A hold that is
  neither committed nor released belongs to a saga that is still running.

What this removes, in full:

| Removed | Because |
|---|---|
| `expires_at` and the expiry sweeper | Nothing expires |
| The boot-time TTL assertion | No TTL to compare deadlines against |
| Pinning (`expires_at = NULL`) | Meaningless when non-null never meant expiry |
| `REACQUIRING_INVENTORY` | A hold cannot go missing on its own |
| `oversell_grace_period` | Nothing to wait for |
| The automated route to `REFUNDING` | The only path that reached it is gone. The state survives, reachable solely from the `AdminRefund` action (DESIGN.md §5.5) |

The saga now issues no refund on its own. `CommitInventory` can still fail, but only
for transient reasons: Inventory down, its database unreachable, the broker
unavailable. `COMMITTING_INVENTORY` retries until it succeeds, which is the correct
handling for a retriable step and is what ADR-0013 assumed post-pivot steps
would be.

**Orphaned holds are an operational problem, not an automated one.** A saga that
dies without releasing leaves stock held indefinitely. Inventory lists holds by
`held_since`, anything older than the maximum saga lifetime has no live saga
behind it, and an operator releases it by hand.

## Options considered

### Option A: Explicit release only, no clock (chosen)

| Dimension | Assessment |
|---|---|
| States in the machine | Fewest – no re-acquire, no refund |
| Config surface | None |
| Clock firing under a live saga | Impossible |
| Orphaned hold | Held until a human acts |

**Pros:** the failure it removes is the expensive one. A hold cannot be lost
while a saga still needs it, so the post-pivot oversell state becomes
unreachable and everything built to recover from it becomes unnecessary. That is
six mechanisms and one config knob deleted, along with the only transition in
the system that moved money backwards. Post-pivot steps get to retry forever
against a hold that is genuinely still there, which is what ADR-0013 assumed and
the TTL quietly made untrue.

**Cons:** nothing self-heals. A hold is held for exactly as long as its saga
takes, so a saga stalled on a broken downstream service holds stock for as long
as the outage lasts, where the TTL would have cleared it in ten minutes.
It also creates a new hazard, because a manual release is a human deciding a
hold is dead, and a human can be wrong. Releasing one that belongs to a live
post-pivot saga leaves that saga with a reservation no retry can recreate. That
is treated as a terminal business outcome rather than a transient fault, so the
saga escalates to `NEEDS_INTERVENTION` and cancels itself if nobody acts. The
order still ends paid and unfulfilled. DESIGN.md §15 carries this under the
state machine: every terminal path ends by telling Inventory which way the saga
went, and retries until it is told the message landed.

### Option B: Fixed TTL, pinned at the pivot (previously chosen, now rejected)

| Dimension | Assessment |
|---|---|
| States in the machine | Adds re-acquire and refund |
| Config surface | TTL plus grace period, related by a boot assertion |
| Clock firing under a live saga | Possible before the pivot |
| Orphaned hold | Cleared automatically after the TTL |

**Pros:** stock never leaks. A stalled saga returns its hold without anyone
noticing, which matters most in exactly the situation where nobody is watching.
The boot assertion cannot drift, so a misconfigured deadline fails loudly at
startup rather than quietly under load.

**Cons:** the clock is only safe if the TTL is longer than every retry budget
that runs under it, and those budgets are tuned independently by someone who is
not thinking about inventory. When the relationship breaks the symptom is an
oversell weeks later. Containing it needs the whole ladder in §5.6, which exists
solely to recover from a timer, and terminates in a refund that the customer
experiences as a charge followed by a reversal.

### Option C: Renewable lease

The orchestrator sends `ExtendReservation` before each capture retry to push the
expiry forward.

**Pros:** a short TTL, around 60 seconds, so a stalled saga frees its stock
quickly and availability stops depending on the worst-case saga.

**Cons:** a new command and reply on the hot path, and a heartbeat's failure
modes with it. A delayed or lost extend expires the reservation under a live saga
and reopens the original race inside a tighter window. It makes the clock more
accurate rather than removing it, so the recovery ladder still has to exist.

## Trade-off analysis

**The clock was solving a problem the saga already solves.** Every healthy path
already ended the hold explicitly, so the TTL only ever fired for sagas that had
died. It was a garbage collector. The cost of keeping it was not the collection,
it was that a garbage collector running against live data has to be proven never
to touch it, and that proof was a config invariant plus five states of recovery
for when the proof failed.

**Deleting a state machine branch is worth more than the branch.** The refund
path was the rarest transition in the system, which made it the least exercised
and the most likely to be broken when it finally ran. It needed its own E2E test
to stay alive. Removing its cause removes the branch, the test, the contracts,
and the risk entry about it rotting.

**What is genuinely worse.** Availability now depends on somebody watching a
report. The TTL was a bad mechanism with a good property: it needed no operator.
A shop that leaks holds and does not notice has stock it cannot sell and no
error anywhere. The mitigation is a dashboard number and an alert, and both are
weaker than a timer that just worked.

**The new hazard is sharper than the one removed.** A TTL firing under a live
saga was bounded and recoverable, and the ladder recovered it silently most of
the time. A manual release under a live post-pivot saga is unrecoverable: the
stock is gone and nothing re-acquires it. The saga at least ends honestly, in
`CANCELLED` only after a successful void, rather than retrying an
impossible commit. That is still a real regression in the worst case, accepted
because the case requires an operator to release a hold whose saga is live and
which the report should therefore never have offered.

## Consequences

- Easier: no boot assertion relating a TTL to deadline config, so tuning a
  deadline can no longer break inventory correctness at a distance.
- Easier: five states and four message types leave the design. No
  `REACQUIRING_INVENTORY` and no automated route to `REFUNDING`, which survives
  only as the target of the `AdminRefund` action, and no `oversell_grace_period`.
- Easier: post-pivot steps retry forever against a hold that is still there,
  which is what ADR-0013 assumed.
- Harder: a stalled saga holds its stock for the length of the outage rather
  than the length of a TTL. Held-stock age is a monitored metric, and the stall
  alert on the retry-forever states is what surfaces it.
- Harder: releasing a hold by hand is now an action that can strand a paid saga.
  The procedure has to check for a live saga first, and DESIGN.md §15 records
  the residual risk.
- `AdminCancel` on an unknown-capture saga sends a void and lets the result
  decide, so it cancels only when no charge exists. An operator who finds a
  charge uses `AdminRefund` instead.
- Revisit if: stalled sagas hold stock long enough to hurt availability. The answer would be Option C rather than Option B, because a
  renewable lease at least fails while the saga is alive to notice.

## Action items

1. [ ] Drop `expires_at` from `reservations` and add `held_since`. State stays
   `held | committed | released`.
2. [ ] Delete the expiry sweeper. No background job touches `reservations`.
3. [ ] Remove `REACQUIRING_INVENTORY` from the transition table and
   `oversell_grace_period` from config. `REFUNDING` stays, reachable only from
   `AdminRefund`.
4. [ ] Keep `RefundPayment`, `PaymentRefunded` and `RefundFailed` in
   `packages/contracts`, and assert that no transition emits them except the
   `AdminRefund` action.
5. [ ] Remove the boot assertion added for the TTL invariant.
6. [ ] `InventoryCommitFailed` after a successful capture stays a first-class
   alert, now because the state machine has no recovery for it rather than
   because it is rare.
7. [ ] Held-stock-by-age query, on the dashboard, alerting past the maximum
   pre-pivot saga lifetime.
8. [ ] Operator release action that refuses to release a hold whose saga is
   still non-terminal, and records who released it.
9. [ ] Unit test over the transition table: no transition emits a refund except
   `AdminRefund`, and every failure path emits `CommitInventory` or
   `ReleaseInventory`.
10. [ ] Integration test: a hold is still `held` after the full pre-pivot retry
    budget elapses.
