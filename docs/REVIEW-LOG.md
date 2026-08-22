# Design review log

Every entry below is a point where the design was challenged during review and
turned out to be wrong, incomplete, or asserted without reasoning. Kept so the
reasoning behind the current version is recoverable.

Ordered by when it came up. **Architecture** entries changed how the system
works. **Reasoning** entries changed why, not what.

There have been two rounds. The first ran against the design document before
anything was built and produced most of the ADRs. The second read the transition
table against its own claims, and reversed five decisions from the first. Where
that happened the entry opens with what the current architecture does, then
keeps the original reasoning underneath, because an entry that was right at the
time and wrong later is the most useful kind to keep.

---

# Round one: the design document

## 1. Orchestration was asserted, not argued

**Architecture: no. Reasoning: yes.**

§1 claimed orchestration over choreography and linked to the ADR instead of
giving a reason.

Writing it out properly produced five, three of which had not been articulated
anywhere: choreography has no owner for timeouts, no queryable saga state, and
no way to test the workflow without running every service. Also added the costs
– message volume roughly doubles, and the orchestrator is on the critical path.

---

## 2. The frontend could never have collected payment details

**Architecture: yes. Significant.**

> If everything is async, when does the frontend collect payment information?

The saga returned `201` before payment ran, so the implied answer was "the saga
collects it", which is impossible. A Kafka consumer cannot run an OTP challenge
against a user who has closed the tab, and RBI rules forbid storing card details
server-side at all.

The fix reshaped the entry point: the browser authorises with the gateway
*before* `POST /orders`, which carries an `authorizationId`, and the saga's
payment step became a **capture** – which needs no user interaction.
[ADR-0012](./adr/0012-authorize-before-order.md).

---

## 3. Capturing before reserving stock guaranteed refunds

**Architecture: yes. Significant.**

> Payment confirm should be after inventory block, it should save us unwanted
> refunds.

The original order was payment then inventory, so every out-of-stock order
produced a customer-visible charge followed by a refund, with gateway fees on
both legs.

Reversing it means the common failure compensates with a **void**: instant,
free, invisible. The general rule is to run the step whose compensation is
cheapest first and the irreversible one last.
[ADR-0013](./adr/0013-step-ordering-by-reversibility.md).

---

## 4. The refund path should not have existed at all

**Architecture: yes. Significant.**

> **Refined in round two (entry 23).** The instinct was right and the mechanism
> was incomplete. Idempotency resolves the unknown outcome only if the gateway
> is reachable, and when it is not, the void resolves it instead. A refund now
> exists again for exactly the case this entry described as user-initiated: an
> operator invokes it, and no automated transition can.

> Why is there still a refund? There is no chance we charged wrongly, so no
> refund unless a user initiates it.

A refund had been kept for the unknown-outcome case: capture sent, no reply,
cannot tell whether money moved. That was wrong. Once inventory is held and the
capture succeeds, the order should be *fulfilled* – refunding destroys value for
everyone.

Two things came out of it. The unknown outcome is resolved by **idempotency, not
compensation**: re-send `CapturePayment` with the same key and the gateway
returns the original capture. And the design gained the vocabulary it had been
missing – **compensatable steps, a pivot, then retriable steps**. Capture is the
pivot, and compensation stops there.

---

## 5. Reservation TTL raced the capture retry window

**Architecture: yes. Significant.**

> **Superseded in round two (entry 19).** The race was real and the fix was
> containment. The TTL was removed instead, which deleted the boot assertion,
> the pinning, and everything entry 6 built. The commit step this entry found
> stayed.

> What if we have a TTL on the inventory? We can't block it forever.

Two mechanisms had been added independently and never checked against each
other: a reservation TTL to stop stalled sagas holding stock, and a capture
retry loop of up to five attempts. If the retries outlive the TTL, stock is
released while a capture is in flight, someone else takes it, and the capture
then succeeds.

Working the fix also showed the first invariant was **unsatisfiable**:
`max saga lifetime < reservation TTL` cannot hold when post-pivot steps retry
forever. The resolution was to change what the TTL has to cover – pin the
reservation at the pivot, so the TTL only bounds the compensatable prefix.
It also exposed a missing step: nothing ever *committed* the reservation.
[ADR-0014](./adr/0014-reservation-lease.md).

---

## 6. The oversell case had a state but no way out

**Architecture: yes. Significant.**

> **Superseded in round two (entry 19).** The ladder was a correct recovery from
> a state the TTL created. Removing the clock removed the state, so
> `REACQUIRING_INVENTORY`, the grace period and the automated refund all went
> with it.

> Payment succeeded but the order service failed and the TTL released the
> inventory. Either block inventory again and confirm, or if none is left,
> refund and cancel.

The residual oversell state was documented and then escalated straight to a
human, which gives up a step too early.

It is a ladder now: re-acquire the stock and roll forward, retry for a grace
period because stock does come back, refund and cancel only when it provably
cannot be delivered, and a human only if the refund itself fails.

This also refined the claim from entry 4. There *is* one refund transition, it
sits past the pivot, and no pre-pivot failure can reach it – asserted by a unit
test.

---

## 7. Polling was rejected for the wrong reason

**Architecture: yes. Reasoning: yes.**

> **Corrected in round two.** The gauge-versus-log distinction holds
> and the conclusion stands. "Nothing is skipped at any interval" does not: the
> interval is safe, the cursor is not, because `BIGSERIAL` hands out numbers at
> transaction start and rows become visible at commit.

> We are not doing SSE, polling is fine.

The original ADR rejected polling because "a saga completes in under two
seconds, so a 1s poll shows the start and the end and misses the middle".

That is true when **sampling a gauge** and false when **reading a log**. The
dashboard reads `saga_steps` with a cursor, so every poll returns every step
since the last one. Nothing is skipped at any interval; a slower poll just means
larger batches. With that gone, SSE's only remaining advantage was latency a
human cannot perceive, against long-lived connections in the service that owns
every order. [ADR-0011](./adr/0011-dashboard-polling.md).

---

## 8. A volume assumption was being treated as a requirement

**Reasoning.**

> This is a demo, I just took an assumption.

An illustrative "1M orders/month" had hardened into a design target, including
in the non-goals. Rewritten as a worked example, with the section stating up
front that the project runs one broker and three partitions and needs no sizing
at all.

---

## 9. 4ms was asserted without a budget

**Reasoning.**

> I didn't get that calculation.

The figure had no derivation. Broken out: round trips ~1.2ms, WAL fsync
0.5–2ms, planning and index maintenance ~0.5ms, JS ~0.3ms.

The same pass caught a second error – 250/s is per **partition-consumer**, not
per process, because messages within a partition are handled serially. A single
process consuming several partitions concurrently is faster than that.

---

## 10. Capacity was multiplied linearly across a shared database

**Reasoning. Significant.**

> If we increase partitions, aren't they all writing into the same DB?

The capacity table read `N × 250/s` all the way to 3000/s. That treats a
**latency** figure as a per-worker quota and ignores that every worker hits one
Postgres. It also contradicted a claim two sections later that more partitions
eventually make things *slower*.

Corrected to `min(N × 250, database ceiling)`, with the curve described honestly
– close to linear at first, since group commit amortises fsync, then flattening,
then bending down under contention.

---

## 11. Draining a backlog faster is how you take the database down

**Architecture: yes.**

> If we increase partitions and accepted requests increase, then without careful
> design it would take the DB down.

Correct, and it inverted a rule I had written. "Pool size = partitions assigned"
is wrong: partition count is the parallelism *available*, the pool is the
concurrency *allowed*, and setting the pool deliberately below the partition
count is a feature. Extra partitions then wait, lag grows, and the database is
never asked for more than it can take.

Added the cascade this prevents – saturation, latency climbing, connections
held, pool exhausted, and because all five services share one Postgres
container, four of them fail with the fifth.

---

## 12. Partitions had been treated as workers throughout

**Reasoning. Significant.**

> Consumers are workers, not partitions. There can be X partitions and all of
> them assigned to a single consumer.

This was wrong in most of §9. The correct relationship:

```
workers = min( partitions, instances × partitionsConsumedConcurrently )
```

Consequences: the demo has **one** worker on three partitions, not three, so its
ceiling is 250/s and not 750/s. And it resolved a standing contradiction – over-
provisioning partitions is safe, because they are inert until consumed. It is
over-*consuming* that removes backpressure.

---

## 13. Kafka is a buffer, so peak-based sizing was wrong

**Reasoning. Significant.**

> But Kafka is there to absorb throughput.

Capacity had been sized against the design peak. If Kafka absorbs bursts, it
does not need to be. Capacity only has to beat the **sustained average**, or lag
grows without bound; how far above average it sits determines recovery time, not
survival.

Restated as `recovery = burst ÷ (drain rate – arrival rate)`. One worker clears
a ten-minute 50x flash sale in about three minutes, which is the number worth
holding a target against.

---

## 14. Three partitions were never derived from anything

**Reasoning.**

> One order has 10 messages, so how did we get 3 partitions for some and 1 for
> others?

Every topic would work with one partition, and three becomes necessary only
above ~150 sustained orders/s – roughly 390x this project's assumed volume.

Three is a **legibility** choice: one partition cannot demonstrate key-based
routing and never rebalances. The DLQ's 1 is the only count with a positive
reason – replay comes back in original order only from a single partition.

---

## 15. Payment is 50x slower than every other consumer

**Architecture: yes. Significant.**

> **Corrected in round two.** The 50x observation was right and the
> fix contradicted entry 12's own formula. `partitionsConsumedConcurrently`
> raises how many *partitions* one consumer works on, so `min(3, 10)` is 3 and
> Payment caps at 15/s. Reaching 150/s needs ~32 partitions; concurrency cuts
> instance count instead. That also retired a risk about in-partition ordering:
> a partition is drained serially and every topic is keyed by `orderId`, so
> per-order ordering is structural rather than assumed.

Surfaced while checking whether one partition was enough for the low-traffic
topics.

All sizing had used `c = 250/s`, the orchestrator's database-bound rate. Payment
calls an external gateway, and a card capture is ~200ms – so its rate is **~5/s**.
At 150 sustained orders/s the orchestrator needs 3 workers and Payment needs 31.

The fix is concurrency rather than partitions: `partitionsConsumedConcurrently:
10` takes Payment from 15/s to ~147/s on the same three partitions, and it is
safe because the saga never has more than one command in flight per order.

---

# Round two: the transition table

A transition table can contradict the prose around it without either looking
wrong on its own, which is where the remaining defects were. The pattern that
repeats: a risk recorded as needing an operational mitigation turned out to be a
missing property of the table. A report, a sweeper, a shorter retry ladder and a
manual procedure were all replaced by rows a unit test can check.

---

## 16. Payment and Inventory replied without an outbox

**Architecture: yes. Significant.**

Both services wrote a business row and then published a reply as two separate
steps. That is the dual-write problem §6 solves everywhere else. The recorded
argument was that a lost reply is recovered by the orchestrator's retry.

The argument held for Payment, because `AWAITING_CAPTURE` re-sends
`CapturePayment`. It did not hold for Inventory: `AWAITING_INVENTORY` went
straight to `VOIDING`, so an `InventoryReserved` lost after the hold was written
cancelled an order that had succeeded, and voided the authorization behind it. It
also contradicted §5.2's own rule that a missing reply is not a failed step.

Every service that publishes gets an outbox. The deeper problem was that the
argument was **non-local**: whether Payment could safely publish without one was
decided by the orchestrator's transition table, in another service, and nothing
in Payment recorded the dependency. `AWAITING_INVENTORY` also gained a retry
before it gives up.

---

## 17. `FINALIZING(confirm)` waited on two replies and joined neither

**Architecture: yes. Significant.**

The pivot emitted `CommitInventory` and `ConfirmOrder` together, and one row
required `InventoryCommitted` **and** `OrderFinalized` to reach `CONFIRMED`.

Those replies come from two services on independent paths, so they arrive
separately, always. Neither alone matched a row, so both fell through to
"unexpected message, log and ignore" and were discarded. The timeout re-emitted
both commands and the replies were discarded again. **The happy path never
completed.** It also falsified §8.1's claim that the saga has one command in
flight per order.

Sequencing them fixed it: `PaymentCaptured` sends only `ConfirmOrder`, and on
`OrderFinalized` the saga enters `COMMITTING_INVENTORY`. One reply per state,
nothing to join.

---

## 18. Two retry mechanisms were layered on the same failure

**Architecture: yes. Significant.**

A handler that threw republished the message to a delay tier (`5s → 30s → 5m`),
while the orchestrator's deadline independently re-sent a fresh command 30s
later. Neither knew about the other.

One failing step put three messages in flight against one order, each with its
own ladder, running out to t=395 against a saga that gave up at t=90. A tier
retry also republishes the same `messageId`, so the inbox skips it whenever the
original succeeded, which makes tiers **structurally incapable** of recovering a
lost reply. Worst of all, a `ReserveInventory` that recovered on the 5m tier took
a hold for a saga that had cancelled four minutes earlier, and nothing would ever
release it.

Retry belongs to the orchestrator alone. A participant either succeeds, or
replies `*Failed` with a `reasonCode` saying business or transient, or is poison
and goes to the DLQ. Command and reply topics have no delay tiers, so nothing is
ever parked and nothing can outlive the saga that sent it.

Removed 15 topics and the pause/heartbeat handling that ADR-0008 called the one
genuinely fiddly part of the implementation.

---

## 19. The reservation TTL created the states that recovered from it

**Architecture: yes. Significant.**

Revisits entries 5 and 6.

Holds had an expiry, so a hold that expired mid-saga could be taken by another
order and `CommitInventory` could land with nothing to commit against a payment
already captured. Containing that needed six mechanisms: the boot-time assertion,
pinning at the pivot, `REACQUIRING_INVENTORY`, an `oversell_grace_period`,
`REFUNDING`, and the only refund transition in the system.

All of it existed to recover from a timer nobody was watching. Reservations now
have no expiry: a hold ends only by `CommitInventory` or `ReleaseInventory`, and
every terminal path emits one. That deleted all six.

The cost is that nothing self-heals, so a saga stalled on a broken downstream
service holds stock for the length of the outage. That is why the retry-forever
states alert past `stall_threshold`.

---

## 20. Releasing the hold was fire-and-forget

**Architecture: yes. Significant.**

`FINALIZING(cancel)` emitted `ReleaseInventory` alongside `CancelOrder` and
completed on `OrderFinalized` alone.

A release that failed transiently replied into a state with no row for it, was
ignored as unexpected, and the hold stayed. With no TTL, nothing would ever free
it, and the saga reported `CANCELLED` while holding stock. This was the only
remaining way a hold could leak, and it was silent.

`RELEASING_INVENTORY` fixed it, mirroring `COMMITTING_INVENTORY`. Both terminal
paths now end by telling Inventory what happened and retrying until told it
landed.

That also removed a planned held-stock reconciliation report, which would have
needed a read across `inventorydb` and `sagadb` that ADR-0003 forbids. The report
existed to find holds this defect created.

---

## 21. A post-pivot saga could be cancelled

**Architecture: yes. Significant.**

`InventoryCommitFailed` with a missing reservation routed to
`NEEDS_INTERVENTION`, where `AdminCancel` or the 30 minute timer could end the
saga `CANCELLED` with a flag saying a human owed the customer money.

§5.2 states that past the pivot the saga rolls forward and never compensates.
Cancelling a captured order is exactly what that forbids, and it is worse for the
customer than the alternative: they paid, see a cancelled order, and wait for a
human. Retrying instead was no better, because a released reservation cannot be
recreated, so the retry was provably futile.

`RESERVATION_NOT_HELD` now confirms the order and flags `stock_discrepancy`. The
stock has to be found, which fulfilment handles by restocking or backordering.

---

## 22. Nothing bounded how long a retry-forever state could run

**Architecture: yes.**

`FINALIZING`, `COMMITTING_INVENTORY` and `RELEASING_INVENTORY` have no give-up
edge, which is correct past the pivot. They also had no escalation, so a saga
re-emitting the same command for an hour looked identical to one working
normally.

Each now alerts once its attempt counter passes `stall_threshold` and keeps
retrying. The alert changes who knows, not what the saga does. It reuses the
existing attempt counter rather than adding state.

---

## 23. `AdminCancel` asserted what it could not know

**Architecture: yes. Significant.**

Revisits entry 4.

From an unknown-capture saga, `AdminCancel` sent `CancelOrder` and raised
`manual_settlement_required`, betting that no money had moved. The saga reached
that state precisely because it could not tell. An operator who believed no
charge existed and was wrong cancelled a paid order, and the only record was a
flag nothing obliged anyone to act on. The 30 minute timer made the same bet
unattended.

`AdminCancel` now sends `VoidAuthorization` and the result decides. A captured
authorization cannot be voided, so `AuthorizationVoided` proves no money moved
and the saga cancels, while `VoidFailed` with `ALREADY_CAPTURED` proves it did
and the saga rolls forward to `CONFIRMED`. Neither the operator nor the timer has
to be right.

This also settled something entry 4 left open. ADR-0013 described an
authorization-status query as the fallback if a gateway lacked idempotency keys.
**The void is that query**, already in the design. So establishing a capture's
outcome does not depend on idempotency keys; only avoiding duplicate charges on
retry does.

`AdminRefund` was added for the one case nothing automated can resolve: the
gateway unreachable for both the capture and the void. It is operator-invoked,
which is the shape entry 4 asked for.

---

## 24. Two smaller corrections

**Reasoning.**

§15 said a test should assert stock decrements at `CommitInventory`. It does not:
units leave availability when the hold is created, and the commit converts a
claim into a sale, dropping `on_hand` while availability stays put. Decrementing
at both would double-count every order.

§3 said `sagaId` equals `orderId` while §5 and the settled questions said it is
its own uuid v7. §3 was stale, and the difference matters because the reply topic
keys on `sagaId` and order topics key on `orderId`, so they do not co-locate.

---

## What the pattern says

Sixteen of twenty-four changed the architecture, and in round one every one of
those came from a question about a **failure path**, never about the happy path.
In order: how the frontend pays, what happens when stock runs out, what happens
when a reply is lost, what happens when a lease expires mid-flight, and what
happens when the recovery itself fails.

Round one's reasoning corrections were mostly one of two things: a number stated
without its derivation, or two numbers with different units sitting close enough
together to look comparable.

Round two found a different class. Every defect in it was a **claim the document
made about itself** that the transition table did not support: one command in
flight per order, no reply lost without recovery, nothing past the pivot
cancelled, every hold released. The prose was written from intent and the table
from cases, and they were never checked against each other. Five of round one's
answers were reversed, and in every case the original diagnosis was right while
the fix had added a mechanism where removing one would have done.
