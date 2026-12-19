# Kafka Saga Orchestrator

> **Status: in progress – Slice 0 (skeleton) done, Slices 1–5 to come.** The design, ADRs and build plan are complete; the Order Service and an orchestrator that consumes `order.events` are in place. The saga state machine, the remaining services and failure handling come in Slices 1–3 (see [Build plan](#build-plan)).
>
> Built with AI assistance (Claude Code); the design decisions, trade-offs and reviews are mine.

An e-commerce order flow designed as an orchestrated **Saga** over Kafka: five
Node/TypeScript services, no direct HTTP between them, each with its own
database.

The interesting part is not the happy path. It is what happens when a step
fails, a reply is lost, or a retry lands after the saga that sent it gave up.

```
authorize (browser, before the order)
   -> reserve inventory     compensatable
   -> capture payment       the pivot, point of no return
   -> confirm order         retriable, never compensated
```

This repository holds the design. [`docs/DESIGN.md`](docs/DESIGN.md) is the
technical contract, and [`docs/adr/`](docs/adr) is why each decision was made.

---

## The problem

"Place an order" spans three services that do not share a database. No
distributed transaction is available. Two-phase commit is off the table, because
it needs a coordinator holding locks across service boundaries, which is exactly
the coupling microservices exist to avoid, and it turns any participant outage
into a global stall.

So the transaction splits into a sequence of local transactions, each committed
on its own and each paired with an action that semantically undoes it. That is a
Saga. There is no rollback, only forward-and-then-undo. A refund is a second
payment in the opposite direction and the customer sees both legs on their
statement, so the design avoids ever needing one.

## The decisions that shape everything else

**Orchestration over choreography.** One service owns the workflow and tells
participants what to do. Compensation is global knowledge, timeouts need an
owner, and "where is this order" needs a queryable answer. Choreography has
nowhere to put any of the three
([ADR-0001](docs/adr/0001-orchestration-over-choreography.md)).

**Steps are ordered by reversibility.** Stock is reserved before money is
captured, because stock is cheap to give back and money is not. Out of stock is
the common failure, and it costs a void: free, instant, invisible to the
customer ([ADR-0013](docs/adr/0013-step-ordering-by-reversibility.md)).

**The pivot decides how a failure is handled.** Capture is the point of no
return. Before it, failures compensate. At or after it, failures roll forward
and retry until they succeed. **No automated transition issues a refund**, which
is possible because a reservation has no clock and cannot be lost while a saga
still needs it ([ADR-0014](docs/adr/0014-reservation-lease.md)). An operator can,
through one admin action, for the single case the gateway leaves genuinely
ambiguous.

**`CANCELLED` means the customer is not out of pocket.** Every route to it either
voided the authorization successfully, proving nothing was captured, or refunded
first. A cancelled order never leaves money sitting with the gateway.

**Authorization happens in the browser, before the order exists.** A Kafka
consumer cannot run an OTP challenge against a closed tab, so the card details
go straight to the gateway and what comes back is a reference. The saga only
ever captures, which needs no user present. No card data enters Kafka
([ADR-0012](docs/adr/0012-authorize-before-order.md)).

**Every service that publishes has an outbox.** A handler writes its business
rows and an outbox row in one transaction, and a relay publishes from there.
Consumers deduplicate through an inbox table keyed on the message id. This is
the version of exactly-once that survives a relational database being involved,
which Kafka's own EOS does not
([ADR-0006](docs/adr/0006-outbox-polling-relay.md),
[ADR-0007](docs/adr/0007-inbox-idempotency.md)).

**Retry belongs to the orchestrator, not the participant.** A service that fails
a command replies saying so and never schedules its own retry, because only the
saga knows the attempt count, the deadline, and what giving up costs. Running
both, a delay tier in the consumer and a deadline in the saga, put three
messages in flight per order and let stragglers land after the saga had finished
([ADR-0008](docs/adr/0008-retry-topics-and-dlq.md)).

**Out of stock is not an error.** It is a successful step with a negative
outcome. It is never retried, never reaches a DLQ, and never pages anyone. Only
transient failures come back as a `*Failed` reply carrying a transient reason
code, and the orchestrator decides whether to re-send. Malformed messages go
straight to the DLQ, because retrying them is guaranteed to fail identically
([ADR-0008](docs/adr/0008-retry-topics-and-dlq.md)).

## Where to start reading

| If you want | Read |
|---|---|
| The whole design, top to bottom | [`docs/DESIGN.md`](docs/DESIGN.md) |
| The state machine | DESIGN.md §5, and the transition table in §5.1 |
| Why a lost reply is not a failed step | DESIGN.md §5.2 |
| Why nothing after the pivot compensates | DESIGN.md §5.6, [ADR-0014](docs/adr/0014-reservation-lease.md) |
| Why participants never retry themselves | DESIGN.md §8.1 |
| How the dual-write problem is solved | DESIGN.md §6 and §7 |
| What is expected to break | DESIGN.md §15 |
| The index of decisions | [`docs/adr/README.md`](docs/adr/README.md) |
| Where the state machine was wrong | [`docs/REVIEW-LOG.md`](docs/REVIEW-LOG.md) |

§5.1 is the densest page. The transition table is the orchestrator, and every
row in it, including the illegal ones, is meant to be a unit test with no I/O
and no broker.

## Services

| Service | Owns | Consumes | Produces |
|---|---|---|---|
| Order | `orders`, the customer-facing REST API | `order.commands` | `order.events` |
| Orchestrator | `sagas`, the workflow state machine | `order.events`, `saga.replies` | `order.commands`, `payment.commands`, `inventory.commands` |
| Payment | `captures`, talks to the stub gateway | `payment.commands` | `saga.replies` |
| Inventory | `products`, `reservations` | `inventory.commands` | `saga.replies` |
| Notification | `processed_messages` only | `order.events` | – |

Everything is keyed by `orderId`, because Kafka guarantees ordering inside a
partition and nowhere else. One reply topic rather than one per participant, so
the orchestrator sees a single ordered stream per saga
([ADR-0004](docs/adr/0004-topic-topology.md)).

## Build plan

Vertical slices. Every slice ends at a working `docker compose up`, because
having slice 2 running beats having slices 1 to 5 half-written.

| Slice | | |
|---|---|---|
| 0 | Skeleton: compose, contracts, outbox, one message end to end | |
| 1 | Happy path through all five services | |
| 2 | Inbox dedupe, full transition table, timeout sweeper | |
| 3 | Failure classifier, DLQ, circuit breaker | |
| 4 | Dashboard, fault injection | |
| 5 | CI, polish | |

Slices 1 and 3 carry the project. If time runs short, 4 and 5 shrink instead.

## Caveats worth stating up front

The design targets a single broker, so `replication.factor=1` and
`min.insync.replicas=1` are forced and would be wrong in production, where they
are 3 and 2. The three partitions on the main topics are a legibility choice
rather than a capacity one: at the volume this design assumes, one partition
would do, and three only become necessary north of ~150 sustained orders/s.
DESIGN.md §9.1 has the sizing and the production figures.

The payment gateway is a stub. The unknown-capture recovery assumes a gateway
honours a repeated idempotency key, which every major one does; what matters
here is that the stub implements it deliberately, or the test asserting exactly
one charge passes without proving anything (§15).

One High risk is open: with no clock on reservations, finding a hold whose saga
died needs a read across two service databases that the data model does not
allow yet (§15).
