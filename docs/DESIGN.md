# Kafka Saga Orchestrator – Design Document

**Status:** Draft for sign-off
**Date:** 2026-08-09
**Author:** Pratham Kumar

This document is the technical contract for the project. It defines the topic
topology, the message contracts, the orchestrator state machine, the
idempotency strategy, and the failure taxonomy. Nothing gets built until this
is agreed, because every one of these choices is expensive to change once five
services are speaking to each other.

Individual decisions with real alternatives are recorded as ADRs in
[`docs/adr/`](./adr). This document is the "how it fits together", the ADRs are
the "why I picked that", and [REVIEW-LOG.md](./REVIEW-LOG.md) is where the state
machine was wrong and what changed as a result.

---

## 1. What I am building

A single business transaction – "place an order" – that spans three services
that do not share a database. Payment and Inventory each have their own
storage, so there is no distributed transaction available. Two-phase commit is
off the table: it needs a coordinator that can hold locks across
service boundaries, which is exactly the coupling microservices exist to
avoid, and it turns any participant outage into a global stall.

So I split the transaction into a sequence of local transactions, each
individually committed, and pair each one with a compensating action that
semantically undoes it. That is a **Saga**. There is no rollback, only
forward-and-then-undo. A refund is a second payment in the opposite direction
and the customer sees both legs on their statement, so the right design avoids
ever needing one (§2.2).

Not every step is compensatable. A saga has three kinds of step:

- **Compensatable** – can be semantically undone. Reserving stock.
- **Pivot** – the point of no return. Once it succeeds the saga is committed.
- **Retriable** – runs after the pivot. It must not be compensated; it must be
  retried until it succeeds.

In this system the pivot is **capturing the payment**. That gives a three-part
rule the whole design follows:

- **Before the pivot**, failures compensate. The only compensation is voiding
  an authorization, which is free and invisible to the customer.
- **At or after the pivot**, failures roll forward. Retry until it works,
  including re-acquiring stock that was lost along the way.
- **If rolling forward is provably impossible**, the saga still has to end
  honestly. Refund and cancel. That is not compensating the pivot, it is
  resolving a post-pivot state that cannot be completed (§5.6).

I chose **orchestration** over choreography. One service owns the workflow and
tells participants what to do, instead of each participant reacting to the
previous one's events.

### 1.1 Why orchestration and not choreography

In choreography there is no coordinator. Inventory listens for `OrderCreated`,
Payment listens for `InventoryReserved`, and the flow emerges from who
subscribes to what. It is appealing: no extra service, no single point of
failure, every service independently deployable. It is still wrong for this
system, for five reasons that share one root – **choreography has nowhere to
put a statement about the whole flow**.

**1. Compensation is inherently global knowledge.** When the capture fails,
some component has to know that the inventory reservation must be released and
the authorization voided. In choreography that component is Payment itself – so
Payment now imports inventory concepts, knows Inventory ran before it, and
knows what undoing it means. The coupling I was trying to avoid comes straight
back, implicit and undocumented. In orchestration it is one more row in a
transition table, in the service whose job is knowing the flow.

**2. Sequencing has to be readable somewhere.** "Reserve stock before capturing
money" is a business rule, and §2.2 explains why it is that way round.
Choreography encodes it in subscription topology, so the only way to read the
flow is to grep five repositories for topic names and rebuild the graph by
hand. Inserting a fraud check between the two means editing two services that
had no prior reason to know about each other, and nothing records that the
order changed. Orchestration puts
the flow in one file that can be read top to bottom.

**3. Timeouts have no owner in choreography.** "This order has waited too long"
is a statement about the order, not about any one step. Payment does not know
it is step 1 of 3, does not know the order's total deadline, and has no reason
to track elapsed time for something it already finished. So there is no
component that can run the sweeper in §5.3 – and without timeouts, a lost reply
means the order is stuck forever with no path out. Orchestration gives the
deadline an obvious owner.

**4. There is no source of truth for "where is this order".** In choreography
the state of a saga is implicit in which messages have been consumed, which is
not a queryable thing. "Why did order 123 cancel?" becomes log archaeology
across five streams. The dashboard in §10 has no data source, and neither does
an ops team. Orchestration produces a `sagas` row and an append-only
`saga_steps` log as a natural by-product of doing the work.

**5. The workflow becomes untestable in isolation.** An orchestrator's
transition table is a pure function: every (state, message) pair, including
every illegal one, is a unit test with no I/O and no broker. In choreography
the workflow only exists when all five services are running, so the only way to
test it is end to end – slow, flaky, and hard to drive into the failure
branches I most need to exercise.

**What it costs me.**

- The orchestrator is on the critical path for every order. It needs its own
  availability story, its own outbox (§6), and its own idempotency (§7).
- **Message volume roughly doubles.** Choreography is one hop per step,
  orchestration is two – command out, reply back. Irrelevant at this scale, but
  real.
- Risk of a god object. Contained by one rule, applied without exception: the
  orchestrator holds *sequencing* logic only. It never knows what a valid card
  looks like or how stock is allocated. If a decision needs domain data to
  evaluate, it belongs in a participant, and the participant reports the
  outcome.

**When choreography would have been right:** two or three steps, no
compensation, no deadline, and genuinely independent participants – "order
placed, now update the analytics warehouse and warm a cache". Once coordinated
rollback or a deadline is in scope, a coordinator is required.

Full trade-off table in [ADR-0001](./adr/0001-orchestration-over-choreography.md).

### 1.2 Non-goals

- Not building a real payment integration. The gateway is a stub, but it models
  the operations that matter – authorize, capture, void – and I can make each
  fail on demand. Refund exists on the stub but no saga path calls it.
- Not building multi-tenant, multi-region, or auth. They add code without
  adding a distributed-systems decision I have to think about.
- Not chasing throughput. The target is correctness under partial failure.
- Not solving durability. Backups, replication and restore are the database's
  problem, and every guarantee here assumes committed rows stay committed. The
  subject is what the state machine does when messages are lost, duplicated,
  delayed or reordered, which is a different failure domain.

---

## 2. Service topology

```mermaid
%%{init: {'flowchart': {'nodeSpacing': 45, 'rankSpacing': 75}}}%%
flowchart LR
    C["Client<br/>checkout page"]
    PSP[["Payment gateway<br/>hosted fields, 3DS"]]

    C -.->|"1 card details + OTP"| PSP
    PSP -.->|"2 authorizationId"| C
    C -->|"3 POST /orders"| OS["Order Service"]
    OS -.->|"4 poll GET /orders/:id"| C

    OS ==>|order.events| ORCH["Saga<br/>Orchestrator"]
    OS ==>|order.events| NS["Notification<br/>Service"]
    ORCH ==>|inventory.commands| IS["Inventory<br/>Service"]
    ORCH ==>|payment.commands| PS["Payment<br/>Service"]
    ORCH ==>|order.commands| OS
    IS ==>|saga.replies| ORCH
    PS ==>|saga.replies| ORCH
    OS ==>|saga.replies| ORCH
    PS -->|capture / void| PSP
    DASH["Dashboard"] -.->|poll /api/steps| ORCH

    classDef hub fill:#1a3a5c,stroke:#0d1f30,color:#fff
    class ORCH hub
```

Every thick arrow is a Kafka topic, labelled with its name – there is no direct
HTTP between services. The topics themselves are specified in §3.

Steps 1 and 2 are dotted because they never touch my backend. The card details
go straight from the browser to the gateway, and what comes back is an
authorization reference.

| Service | Owns | Consumes | Produces |
|---|---|---|---|
| **Order Service** | `orders` table, the customer-facing REST API | `order.commands` | `order.events` (via outbox) |
| **Saga Orchestrator** | `sagas` table – the workflow state machine | `order.events`, `saga.replies` | `order.commands`, `payment.commands`, `inventory.commands` (via its own outbox) |
| **Payment Service** | `captures` table, talks to the stub gateway | `payment.commands` | `saga.replies` (via outbox) |
| **Inventory Service** | `inventory`, `reservations` tables | `inventory.commands` | `saga.replies` (via outbox) |
| **Notification Service** | `processed_messages` only | `order.events` | – |

### 2.1 Why the Order Service consumes commands instead of the orchestrator writing order state

The orchestrator owns saga state. It does not own order state. If the
orchestrator wrote to the `orders` table there would be two writers on one
aggregate, which is a shared database with extra steps.

So the terminal step of the saga is a command – `ConfirmOrder` or
`CancelOrder` – sent to the Order Service, which applies it to its own row and
emits `OrderConfirmed` / `OrderCancelled` through its outbox. Notification
listens to that. One writer per aggregate, and the outbox gets reused instead
of duplicated.

### 2.2 Where payment actually happens

The saga is asynchronous, so a Kafka consumer cannot run an OTP challenge
against a user who has closed the tab. Payment authentication has to be
finished before the order exists.

Card payments split naturally into two operations, and that split is what
makes an async saga workable:

| | Authorization | Capture |
|---|---|---|
| What it does | Bank reserves the funds, holds them ~7 days | Money actually moves |
| Synchronous? | Yes | No |
| Needs the user? | Yes – 3DS / OTP | No |
| Undone by | **Void** – instant, free, invisible to the customer | Nothing. Capture is the saga's pivot |
| Visible to the customer | Yes, as a hold reducing available credit from the moment 3DS completes | Yes, as a charge |
| If undoing fails | Self-heals; the hold expires on its own | N/A – the saga never undoes a capture |

So the checkout contract is:

1. The browser posts card details straight to the gateway's hosted fields and
   completes 3DS. My backend never sees them.
2. The gateway returns an `authorizationId`.
3. The client calls `POST /orders` with `{items, authorizationId}`.
4. `POST /orders` returns `201` with an `orderId`. The client polls
   `GET /orders/:id` until the order reaches a terminal state.

The saga's payment step is a **capture**, which needs no user interaction
([ADR-0012](./adr/0012-authorize-before-order.md)).

**Hard rule: no card data ever enters Kafka.** Topics are retained for days,
replicated across brokers, land in DLQs, get written to logs, and get rendered
on the dashboard. A PAN in a message puts every broker disk and every log
aggregator into PCI scope. Messages carry an authorization reference and an
amount, nothing else.

`201` means the order was durably accepted, not that it succeeded. That is the
same thing every real checkout does – "order placed", then "confirmed" a
moment later.

### 2.3 Happy path

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant PSP as Gateway
    participant OS as Order Service
    participant ORCH as Orchestrator
    participant IS as Inventory
    participant PS as Payment
    participant NS as Notification

    C->>PSP: card details + 3DS/OTP
    PSP-->>C: authorizationId
    C->>OS: POST /orders {items, authorizationId}
    Note over OS: one TX: insert order + insert outbox row
    OS-->>C: 201, status = PENDING
    OS->>ORCH: OrderCreated on order.events

    Note over ORCH: one TX: saga = AWAITING_INVENTORY + outbox
    ORCH->>IS: ReserveInventory on inventory.commands
    IS->>ORCH: InventoryReserved on saga.replies

    Note over ORCH: one TX: saga = AWAITING_CAPTURE + outbox
    ORCH->>PS: CapturePayment on payment.commands
    PS->>PSP: capture(authorizationId)
    PS->>ORCH: PaymentCaptured on saga.replies

    Note over ORCH: one TX: saga = FINALIZING confirm + outbox
    ORCH->>OS: ConfirmOrder on order.commands
    Note over OS: one TX: order = CONFIRMED + outbox
    OS->>ORCH: OrderFinalized on saga.replies
    OS->>NS: OrderConfirmed on order.events

    Note over ORCH: one TX: saga = COMMITTING_INVENTORY + outbox
    ORCH->>IS: CommitInventory on inventory.commands
    Note over IS: hold becomes a sale. availability unchanged,<br/>the units already left at reserve
    IS->>ORCH: InventoryCommitted on saga.replies
    C->>OS: GET /orders/:id -> CONFIRMED
```

Inventory is reserved before the capture on purpose. Stock is cheap to give
back and money is not ([ADR-0013](./adr/0013-step-ordering-by-reversibility.md)).

### 2.4 Failure path, with compensation

Out of stock is the common failure. Because nothing has been captured yet, the
compensation is a void and the customer never sees a charge.

```mermaid
sequenceDiagram
    autonumber
    participant ORCH as Orchestrator
    participant IS as Inventory
    participant PS as Payment
    participant PSP as Gateway
    participant OS as Order Service
    participant NS as Notification

    ORCH->>IS: ReserveInventory
    Note over IS: out of stock. business outcome, not an error.<br/>no retry, no DLQ.
    IS->>ORCH: InventoryFailed
    Note over ORCH: saga = VOIDING
    rect rgb(230, 245, 235)
    ORCH->>PS: VoidAuthorization
    PS->>PSP: void(authorizationId)
    Note over PS,PSP: idempotent. no-op if already voided or expired.
    PS->>ORCH: AuthorizationVoided
    end
    Note over ORCH: saga = FINALIZING cancel
    ORCH->>OS: CancelOrder
    OS->>ORCH: OrderFinalized
    OS->>NS: OrderCancelled on order.events
```

The shaded block is the compensating transaction. It is a *forward* action –
telling the bank to drop a hold – rather than a rollback. Nothing appears on
the customer's statement.

**No failure anywhere produces a refund.** Before the pivot nothing has been
captured, so there is nothing to give back. After it, the reservation is still
held and cannot be lost to a clock, so the saga always has stock to commit
against the payment it took (§5.6).

Customer-initiated refunds – cancellation after confirmation, returns, goodwill
– are a separate flow with their own lifecycle and are out of scope here.

---

## 3. Topic topology

[ADR-0004](./adr/0004-topic-topology.md) has the full reasoning. The summary:

| Topic | Kind | Key | Partitions (dev) | Retention |
|---|---|---|---|---|
| `order.events` | event (fact, broadcast) | `orderId` | 3 | 7d |
| `order.commands` | command (addressed) | `orderId` | 3 | 7d |
| `payment.commands` | command | `orderId` | 3 | 7d |
| `inventory.commands` | command | `orderId` | 3 | 7d |
| `saga.replies` | reply | `sagaId` | 3 | 7d |
| `<topic>.dlq` | poison | inherited | 1 | 30d |

Partition counts are demo values and are not derived from load – §9.1 has the
sizing, the production figures, and why 3 was chosen anyway.

Three principles drive this:

**Key order topics by `orderId` and the reply topic by `sagaId`.** The two are
different values: `sagaId` is its own uuid v7, and a unique index on
`sagas.order_id` is what enforces one saga per order (§5). So the two keys do
not hash to the same partition, and messages about one order are ordered within
each topic rather than across them. The orchestrator is the only consumer that
reads both, and §9.3 covers what that costs.

Kafka guarantees ordering inside a partition and nowhere else. Every message
about one order must therefore land on one partition. Keying by order id gives
per-order ordering while still allowing `partitions` consumer instances.

**Commands and events are different things and get different topics.** A
command is addressed to exactly one recipient and expects a reply
(`CapturePayment`). An event is a fact that already happened, broadcast to
whoever cares, expecting nothing (`OrderConfirmed`). Mixing them in one topic
means every consumer filters out most of what it reads, and it hides who is
allowed to publish what. Command topics have exactly one consumer group.

**One reply topic, not one per participant.** The orchestrator is a state
machine – for a given saga it must see replies in the order they happened. If
Payment replied to `payment.replies` and Inventory to `inventory.replies`, the
orchestrator would be merging two independently ordered streams with no way to
establish a happens-before between them. A single `saga.replies` topic keyed by
`sagaId` puts every reply for one saga on one partition, consumed by one
thread, in order.

---

## 4. Message contract

One envelope for everything. Contracts live in `packages/contracts`, defined
once as Zod schemas and exported as TypeScript types
([ADR-0005](./adr/0005-json-zod-contracts.md)).

```ts
type Envelope<T> = {
  messageId: string;      // uuid v7 - the idempotency key, unique per message
  messageType: string;    // "CapturePayment" | "PaymentCaptured" | ...
  schemaVersion: number;  // starts at 1
  sagaId: string;         // partition key for replies
  orderId: string;        // partition key for order topics
  correlationId: string;  // constant for the whole saga - the log join key
  causationId: string;    // messageId of the message that caused this one
  occurredAt: string;     // ISO-8601, producer clock, for humans not for logic
  source: string;         // "payment-service"
  payload: T;
};
```

`messageId`, `messageType`, `sagaId`, `correlationId` and `schemaVersion` are
**also written as Kafka headers**. That lets the retry consumer, the DLQ
router, and the dashboard route and deduplicate without deserialising or even
understanding the payload.

`causationId` turns a flat log of messages into a causal tree per order, which
is what the dashboard renders.

### 4.1 Message catalogue

| Message | Topic | From → To | Payload |
|---|---|---|---|
| `OrderCreated` | `order.events` | Order → Orchestrator, Notification | `customerId, items[], totalAmount, currency, authorizationId` |
| `ReserveInventory` | `inventory.commands` | Orchestrator → Inventory | `orderId, items[], idempotencyKey` |
| `InventoryReserved` | `saga.replies` | Inventory → Orchestrator | `reservationId, items[], expiresAt` |
| `InventoryFailed` | `saga.replies` | Inventory → Orchestrator | `reason, reasonCode, unavailableSkus[]` |
| `CapturePayment` | `payment.commands` | Orchestrator → Payment | `orderId, authorizationId, amount, currency, idempotencyKey` |
| `PaymentCaptured` | `saga.replies` | Payment → Orchestrator | `captureId, amount, capturedAt` |
| `CaptureFailed` | `saga.replies` | Payment → Orchestrator | `reason, reasonCode` |
| `VoidAuthorization` | `payment.commands` | Orchestrator → Payment | `orderId, authorizationId` |
| `AuthorizationVoided` | `saga.replies` | Payment → Orchestrator | `authorizationId, voidedAt` |
| `VoidFailed` | `saga.replies` | Payment → Orchestrator | `reason, reasonCode` (`ALREADY_CAPTURED` means the capture landed) |
| `CommitInventory` | `inventory.commands` | Orchestrator → Inventory | `orderId, reservationId, idempotencyKey` |
| `InventoryCommitted` | `saga.replies` | Inventory → Orchestrator | `reservationId, committedAt` |
| `InventoryCommitFailed` | `saga.replies` | Inventory → Orchestrator | `reason, reasonCode` (`RESERVATION_NOT_HELD` is terminal, everything else is transient) |
| `RefundPayment` | `payment.commands` | Orchestrator → Payment | `orderId, captureId, amount, idempotencyKey` |
| `PaymentRefunded` | `saga.replies` | Payment → Orchestrator | `refundId, amount` |
| `RefundFailed` | `saga.replies` | Payment → Orchestrator | `reason, reasonCode` |
| `ReleaseInventory` | `inventory.commands` | Orchestrator → Inventory | `orderId, reservationId?` |
| `InventoryReleased` | `saga.replies` | Inventory → Orchestrator | `reservationId` |
| `InventoryReleaseFailed` | `saga.replies` | Inventory → Orchestrator | `reason, reasonCode` |
| `ConfirmOrder` | `order.commands` | Orchestrator → Order | `orderId, idempotencyKey` |
| `CancelOrder` | `order.commands` | Orchestrator → Order | `orderId, reason, idempotencyKey` |
| `OrderFinalized` | `saga.replies` | Order → Orchestrator | `orderId, finalState` |
| `OrderConfirmed` | `order.events` | Order → Notification | `orderId, customerId` |
| `OrderCancelled` | `order.events` | Order → Notification | `orderId, customerId, reason` |

Payment has four operations: the authorize that already happened in the browser,
plus capture, void and refund. **No automated transition issues a refund.**
`RefundPayment` is reachable from exactly one place, the `AdminRefund` action on
a parked saga, and an operator invokes it after checking the gateway (§5.5). The
saga never decides on its own to undo a capture, which is what §5.6 is about.

`idempotencyKey` on `CapturePayment` makes a re-sent capture safe, which is how
an unknown capture outcome is handled (§5.2). It is on `ConfirmOrder` and
`CancelOrder` for the same reason: `FINALIZING` re-emits forever, and each
re-emission is a fresh `messageId`, so the inbox in §7 cannot deduplicate them.
The Order Service also treats a command for an order already in the requested
terminal state as a no-op and replies `OrderFinalized`, which makes the key a
second guard rather than the only one.

`ReserveInventory` takes a *hold*, and that hold never expires. `CommitInventory`
converts it into a sale and `ReleaseInventory` returns the units to the pool.
Availability changes at reserve and at release, never at commit (§12). One of the two always runs, on every path
([ADR-0014](./adr/0014-reservation-lease.md)).

`ReleaseInventory` exists even though the happy path never needs it, because
stock is held before the capture and a pre-pivot failure – or a timeout – has to
give it back. It is awaited rather than fired and forgotten: the saga stays in
`RELEASING_INVENTORY` until Inventory confirms, so a failed release cannot end
as a silently held hold (§5.1).

`AdminRetry`, `AdminCancel` and `AdminRefund` are not in this table because they
never touch a topic. They are synthetic messages the orchestrator constructs from
its own HTTP endpoints and feeds into the transition table (§5.5).

No message anywhere in this table carries card data. `authorizationId` is an
opaque reference issued by the gateway.

### 4.2 Versioning rule

Additive changes only within a `schemaVersion`. New optional field is fine; a
renamed or removed field is a new version. Consumers validate with Zod at the
edge and reject unknown *required* fields rather than crashing mid-handler –
a schema violation is a poison message and goes straight to the DLQ (§8).

---

## 5. The saga state machine

State lives in the orchestrator's `sagas` table. This table is the single
source of truth for "where is this order", and it is what the dashboard reads.

`sagaId` is its **own uuid v7**, generated by the orchestrator when it creates
the row. It is not the `orderId`. Reusing the order id would be marginally
easier to eyeball in logs, but it makes "one order, one saga" an assumption
baked into the identifier rather than a constraint the schema enforces, and it
leaves no way to represent a second saga over the same order – an operator
re-running a failed workflow, or a separate cancellation saga later.

The constraint is a unique index on `sagas.order_id` instead. That also earns
its keep as a second idempotency guard: a duplicate `OrderCreated` that somehow
gets past the inbox fails the insert rather than starting a parallel saga.

The cost is that debugging needs a join. It is small in practice, because every
log line carries `correlationId` and the saga row holds both ids.

```mermaid
%%{init: {'flowchart': {'nodeSpacing': 45, 'rankSpacing': 58}}}%%
flowchart TD
    START(( )) -->|OrderCreated| AI["AWAITING_INVENTORY<br/>timeout: re-send reserve<br/>same key, 3 attempts total"]
    AI -->|InventoryReserved| AC["AWAITING_CAPTURE<br/>timeout: re-send capture<br/>same key, 3 attempts total"]

    AC ==>|"PaymentCaptured – PIVOT"| FIN["FINALIZING confirm<br/>ConfirmOrder"]
    FIN -->|OrderFinalized| CI["COMMITTING_INVENTORY<br/>CommitInventory<br/>retried forever"]
    CI -->|"InventoryCommitted<br/>or RESERVATION_NOT_HELD"| CONF(["CONFIRMED"])

    AI -->|"InventoryFailed<br/>or timeout, 3rd attempt"| VOID["VOIDING<br/>VoidFailed: 3 attempts total"]
    AC -->|CaptureFailed| VOID
    AC -->|"timeout, 3rd attempt"| NI(["NEEDS_INTERVENTION"])
    VOID -->|"AuthorizationVoided<br/>or VoidFailed, 3rd attempt"| FNO["FINALIZING cancel<br/>CancelOrder"]
    VOID -.->|"VoidFailed ALREADY_CAPTURED<br/>the capture landed"| FIN
    FNO -->|OrderFinalized| RI["RELEASING_INVENTORY<br/>ReleaseInventory<br/>retried forever"]
    RI -->|InventoryReleased| CANC(["CANCELLED"])

    NI -->|"AdminRetry"| AC
    NI -->|"AdminCancel or 30 min<br/>the void decides"| VOID
    NI -->|"AdminRefund"| REF["REFUNDING<br/>RefundPayment<br/>retried forever"]
    REF -->|PaymentRefunded| FNO

    classDef good fill:#1b5e20,stroke:#0d3311,color:#fff
    classDef bad fill:#7f4a00,stroke:#4d2c00,color:#fff
    classDef alarm fill:#8b1a1a,stroke:#4d0f0f,color:#fff
    classDef comp fill:#e8f2ea,stroke:#5c8a6a,color:#1f2d24
    class CONF good
    class CANC bad
    classDef rec fill:#fdf1dd,stroke:#b58230,color:#3d2c10
    class NI alarm
    class VOID comp
    class REF rec
```

Green is the pre-pivot compensation branch, and it is free: void the
authorization, release the hold, cancel the order, and the customer sees
nothing. There is no equivalent branch after the pivot. Once the capture
succeeds the only edges left lead forward to `CONFIRMED`, retrying for as long
as it takes, because nothing undoes a capture (§5.6).

### 5.1 Transition table

This table *is* the orchestrator. The implementation should be a literal
lookup, not a pile of `if` statements, so that "what happens when X arrives in
state Y" is answerable by reading one file.

| Current state | Message | Next state | Command emitted |
|---|---|---|---|
| *(none)* | `OrderCreated` | `AWAITING_INVENTORY` | `ReserveInventory` |
| `AWAITING_INVENTORY` | `InventoryReserved` | `AWAITING_CAPTURE` | `CapturePayment` |
| `AWAITING_INVENTORY` | `InventoryFailed` (business) | `VOIDING` | `VoidAuthorization` |
| `AWAITING_INVENTORY` | `InventoryFailed` (transient) or *timeout*, attempt < 3 | `AWAITING_INVENTORY` | `ReserveInventory`, same `idempotencyKey` |
| `AWAITING_INVENTORY` | `InventoryFailed` (transient) or *timeout*, attempt = 3 | `VOIDING` | `VoidAuthorization` |
| `AWAITING_CAPTURE` | `PaymentCaptured` **(pivot)** | `FINALIZING(confirm)` | `ConfirmOrder` |
| `AWAITING_CAPTURE` | `CaptureFailed` (business) | `VOIDING` | `VoidAuthorization` |
| `AWAITING_CAPTURE` | `CaptureFailed` (transient) or *timeout*, attempt < 3 | `AWAITING_CAPTURE` | `CapturePayment`, same `idempotencyKey` |
| `AWAITING_CAPTURE` | `CaptureFailed` (transient) or *timeout*, attempt = 3 | `NEEDS_INTERVENTION` | alert only |
| `VOIDING` | `AuthorizationVoided` | `FINALIZING(cancel)` | `CancelOrder` |
| `VOIDING` | `VoidFailed` (`ALREADY_CAPTURED`) | `FINALIZING(confirm)` | `ConfirmOrder` – the capture landed, so roll forward |
| `VOIDING` | `VoidFailed` (transient, attempt < 3) | `VOIDING` | `VoidAuthorization` (delayed) |
| `VOIDING` | `VoidFailed` (transient, attempt = 3), capture known failed | `FINALIZING(cancel)` | `CancelOrder`, log a warning |
| `VOIDING` | `VoidFailed` (transient, attempt = 3), capture outcome unknown | `NEEDS_INTERVENTION` | alert |
| `FINALIZING(confirm)` | `OrderFinalized` | `COMMITTING_INVENTORY` | `CommitInventory` |
| `COMMITTING_INVENTORY` | `InventoryCommitted` | `CONFIRMED` | – |
| `COMMITTING_INVENTORY` | `InventoryCommitFailed` (transient) | `COMMITTING_INVENTORY` | `CommitInventory` (delayed), forever; alert past `stall_threshold` |
| `COMMITTING_INVENTORY` | `InventoryCommitFailed` (`RESERVATION_NOT_HELD`) | `CONFIRMED` | flag `stock_discrepancy`, alert |
| `FINALIZING(cancel)` | `OrderFinalized` | `RELEASING_INVENTORY` | `ReleaseInventory` |
| `RELEASING_INVENTORY` | `InventoryReleased` | `CANCELLED` | – |
| `RELEASING_INVENTORY` | `InventoryReleaseFailed` (transient) | `RELEASING_INVENTORY` | `ReleaseInventory` (delayed), forever; alert past `stall_threshold` |
| `FINALIZING` | *timeout* | `FINALIZING` | re-emit, forever; alert past `stall_threshold` |
| `NEEDS_INTERVENTION` | `AdminRetry` | `AWAITING_CAPTURE` | `CapturePayment`, same `idempotencyKey`, attempt counter reset |
| `NEEDS_INTERVENTION` | `AdminCancel` | `VOIDING` | `VoidAuthorization` – the void decides which way the saga ends |
| `NEEDS_INTERVENTION` | `AdminRefund` | `REFUNDING` | `RefundPayment` (idempotent) |
| `REFUNDING` | `PaymentRefunded` | `FINALIZING(cancel)` | `CancelOrder` |
| `REFUNDING` | `RefundFailed` (transient) | `REFUNDING` | `RefundPayment` (delayed), forever; alert past `stall_threshold` |
| `NEEDS_INTERVENTION` | *timeout* (30 min, no operator action) | `VOIDING` | as `AdminCancel`, operator recorded as `system` |
| *any terminal* | *anything* | unchanged | – (duplicate delivery, log at debug) |
| *any* | *unexpected message* | unchanged | – (log at warn, do not DLQ) |

`AdminRetry` always returns to `AWAITING_CAPTURE`, whichever way the saga
arrived. Both entry paths mean the same thing, that the capture outcome is
unknown, so the three actions divide by intent rather than by history:
`AdminRetry` tries to complete the order, `AdminCancel` voids and lets the
gateway decide, `AdminRefund` returns money the operator has confirmed was
taken. Returning to the state it failed from would re-emit a void on one path
and a capture on the other, which makes the same button mean opposite things.

The five rows covering `NEEDS_INTERVENTION` and `REFUNDING` are provisional.
§5.5 records what still needs deciding about them, and it is operator-facing
rather than structural.

The inventory timeout retries before it gives up, because a missing reply does
not tell me the step failed (§5.2). `InventoryReserved` can be lost after the
hold was written, and voiding on that would cancel an order that succeeded and
leave the stock held with no saga to release it. Re-sending the same
`ReserveInventory` resolves the ambiguity the same way the capture path does.
`ReserveInventory` already carries an `idempotencyKey`, so Inventory returns the
existing hold instead of taking a second one.

**Every retry budget in the table is 3 attempts**, counting the original
dispatch: reserve, capture and void all try three times and then move on. A
transient `*Failed` reply and a timeout increment the same counter, because they
mean the same thing to the orchestrator: the step did not complete and nobody
else is going to retry it (§8). One
number rather than a per-step judgement. The alternative was to tune each step
against what its failure costs, which is defensible but produces four constants
that drift apart and a reader who has to hold all of them at once. Three
attempts at a 30s deadline is 90s per step, long enough to ride out a restart
and short enough that a stuck order is visible while somebody is still looking
at it.

**Retrying forever is not the same as failing silently.** `FINALIZING`,
`COMMITTING_INVENTORY` and `RELEASING_INVENTORY` have no give-up edge, because
past the pivot there is nothing to give up to: the money moved and the order has
to be completed. But a saga that has been re-emitting the same command for an
hour is a fault, not patience. Each of these states raises an alert once its
attempt counter passes `stall_threshold`, 5 minutes in dev, and keeps retrying.
The alert changes who knows, not what the saga does.

That is the split the design draws everywhere: a cause that can clear retries
and alerts, a cause that cannot ends the saga. `RESERVATION_NOT_HELD` confirms
with a flag because no retry can succeed against a reservation that has left
`held`, while Inventory being unreachable stays in `COMMITTING_INVENTORY`
because it will succeed the moment Inventory returns. Stalled sagas are listed
on the dashboard (§10) so the fix is to the service, which is the only fix there
is.

**No automated transition past the pivot reaches `CANCELLED`.** Every such edge leads to
`CONFIRMED`, which is what §5.2 asserts and is now true of the table rather than
just of its intent.

**Releasing the hold is a step, not a side effect.** Every route to `CANCELLED`
passes through `RELEASING_INVENTORY`, which retries `ReleaseInventory` until
Inventory confirms it. That mirrors `COMMITTING_INVENTORY` on the confirm side,
and the symmetry is the point: both terminal paths end by telling Inventory what
happened, and both keep retrying until they are told it landed.

An earlier version emitted `ReleaseInventory` alongside `CancelOrder` and
finished on `OrderFinalized` alone. That freed the stock a round trip sooner and
lost the guarantee: a release that failed transiently replied into a state with
no row for it, was ignored as an unexpected message, and the hold stayed with
nothing recording that it had. Since reservations no longer expire (§5.4),
nothing else would ever free it.

`ReleaseInventory` is idempotent, so releasing twice, or releasing when no hold
was taken, is a no-op. The rule is checkable as one property: no path reaches
`CANCELLED` without an `InventoryReleased`.

**The pivot emits one command, not two.** `PaymentCaptured` sends `ConfirmOrder`
and nothing else. Only when `OrderFinalized` comes back does the saga move to
`COMMITTING_INVENTORY` and send `CommitInventory`. Firing both at the pivot
would leave one state waiting on two replies from two services, and those
replies arrive separately, so the state would have to join them. A joined state
is a second thing to get right for no gain, and §8.1 relies on the orchestrator
having one command outstanding per order per topic at a time.

Ordering confirm before commit is deliberate. The customer-visible outcome
lands first, and the stock is already held so nothing can take it while the
commit is pending. The commit is bookkeeping that converts a hold into a sale,
and it is allowed to lag.

### 5.2 Five details that are easy to get wrong

**Past the pivot, roll forward. Never compensate.** Capture is the pivot. Once
it succeeds, the steps left are `ConfirmOrder` against my own Order Service and
`CommitInventory` against my own Inventory Service, and both can be retried
until they work. Nothing downstream can fail in a way
that makes the capture wrong. Refunding a successful capture would mean the
customer wanted the item, the stock was held, the money moved – and I threw all
three away.

This is why `FINALIZING` and `COMMITTING_INVENTORY` retry forever instead of
having a failure edge.

**"No reply" is not "it failed", and the fix is idempotency, not
compensation.** If `CapturePayment` times out, the orchestrator cannot tell
whether the money moved – the reply may have been lost after a successful
capture. The answer is to re-send the same `CapturePayment` with the same
`idempotencyKey`:

- Payment Service checks its own `captures` table first. If a row exists it
  replies `PaymentCaptured` with the existing `captureId` and calls nothing.
- If no row exists, it calls the gateway with that same idempotency key. A
  gateway that already processed the key returns the original capture instead
  of charging again.

That closes the window on both sides. A crash after the gateway call but before
the local write is covered by the gateway's key, and a lost reply is covered by
the local table. It is the same discipline as §7, extended one hop outward to
the external system.

**The design already carries the fallback, and it is the void.** An
authorization that has been captured cannot be voided, so the reply to
`VoidAuthorization` answers the question a status query would:
`AuthorizationVoided` proves no capture happened, `VoidFailed` with
`ALREADY_CAPTURED` proves one did. That is what `AdminCancel` and the 30 minute
timer use to resolve a saga whose capture outcome is unknown (§5.5), and it needs
no idempotency key at all.

So the key is not load-bearing for correctness. It keeps the three capture
attempts from charging three times, which matters, but determining what actually
happened rests on the void instead. A gateway that ignored idempotency keys
would make the retries unsafe and leave the escalation path working.

**A failed void self-heals.** An authorization that is never captured expires
on its own in about 7 days, so a void that keeps failing is not dangerous. The
worst outcome is a card hold that clears itself. After 3 attempts the saga ends
at `CANCELLED` with a warning rather than escalating. This is the only
compensation in the system.

**An unexpected message is not an error.** Receiving `InventoryReserved` while
in `AWAITING_CAPTURE` almost always means at-least-once redelivery of a
message that was already handled. Logging a warning and moving on is correct.
Sending it to the DLQ would fill the DLQ with normal operation.

`NEEDS_INTERVENTION` still exists, but it now means one specific thing: after 3
attempts I still cannot determine whether the capture landed. Money is not
stuck. The authorization either captured, in which case a human rolls the order
forward, or it expires by itself. It pages someone, shows red on the dashboard,
and is counted as a metric.

### 5.3 Timeouts

Every non-terminal saga row carries `deadline_at`. A sweeper in the
orchestrator runs every 5s:

```sql
SELECT * FROM sagas
WHERE state NOT IN ('CONFIRMED','CANCELLED')
  AND deadline_at < now()
ORDER BY deadline_at
FOR UPDATE SKIP LOCKED
LIMIT 100;
```

`NEEDS_INTERVENTION` is in scope for the sweeper, with a much longer deadline
than any step: 30 minutes, stamped on entry. Every non-terminal state carries a
deadline and a `CHECK` constraint enforces it (§12), because a row with a null
one matches no `deadline_at < now()` and would sit forever with nothing driving
it. A saga nobody has touched by then
voids its authorization and lets the result decide whether it cancels or
confirms (§5.5). Only the two terminal states are excluded, because a terminal
saga has nothing left to fire.

**The sweeper never cancels a saga that has been charged.** Past the pivot its
only job is to keep re-emitting until the remaining steps succeed, and the
states it fires into there have no edge to `CANCELLED` at all. Firing forever is
safe because the stock is held and cannot be lost while it waits (§5.4).

Each row that comes back is fed into the state machine as a synthetic
`SagaTimeout` message and follows the same transition table. `FOR UPDATE SKIP
LOCKED` means multiple orchestrator instances can sweep concurrently without
double-firing.

Default deadline: 30s per step in dev, so a demo failure is visible in the
time it takes to say "and if the reply never comes…".

Every timing value the state machine uses, in one place:

| Setting | Dev | What it bounds |
|---|---|---|
| step deadline | 30s | how long a state waits for its reply before the sweeper fires |
| attempts per step | 3 | reserve, capture and void each, counting the first dispatch (§5.1) |
| pre-pivot budget | 180s | derived: 2 steps × 3 attempts × 30s, and the age past which a hold is worth looking at (§5.4) |
| `NEEDS_INTERVENTION` deadline | 30 min | how long a parked saga waits for an operator before voiding on its own (§5.5) |
| `stall_threshold` | 5 min | how long a retry-forever state runs before it alerts (§5.1) |
| sweeper interval | 5s | how often deadlines are checked |

Only the first two are tuned independently; the rest follow from them or from
how long a human is expected to take. Nothing here relates to a reservation,
because reservations have no clock (§5.4).

### 5.4 Two clocks, and why the reservation is not one of them

There are two expiry timers, owned by two different components:

| Clock | Owned by | Rough scale | On expiry |
|---|---|---|---|
| Saga step deadline | Orchestrator | seconds | synthetic `SagaTimeout` into the transition table |
| Authorization validity | The bank | ~7 days | the hold drops off the customer's card |

**A reservation has no expiry.** It is created by `ReserveInventory`, and it
leaves that state in exactly one of two ways: `CommitInventory` turns it into a
sale, or `ReleaseInventory` returns the stock to the pool.
Both are explicit commands from the orchestrator, and every failure path in
§5.1 emits one of them.

An earlier version of this design gave the hold a TTL, so a saga that died
without releasing could not strand stock forever. That bought garbage collection
and cost an invariant. The TTL had to outlast the whole pre-pivot retry budget,
which meant a boot-time assertion relating two config values that would drift
apart as the deadlines were tuned. Worse, an expired hold under a live saga was
recoverable only by re-acquiring stock or refunding a captured payment, so a
clock nobody was watching could turn a paid order into a refund.

Removing the clock removes both. The reservation is held until the saga says
otherwise, so nothing races the capture and post-pivot steps can retry
indefinitely without a deadline moving underneath them. That is what makes
`CommitInventory` safe to retry forever (§5.2).

**A hold cannot outlive its saga.** Three things close that off together:

- Every terminal path ends with `CommitInventory` or `ReleaseInventory`, and
  both sit in retry-forever states, so no command failure strands a hold. It
  stays held until one of them succeeds.
- The transition and the command it emits commit together through the outbox
  (§6), so a crash cannot leave a saga holding stock with no command coming.
- The sweeper fires on every non-terminal state (§5.3), so no saga sits without
  something driving it forward.

The remaining case is a saga that keeps retrying and never finishes, because the
service it needs is down. Its hold stays held, which is correct: the order is
still live and the stock is still spoken for. Past `stall_threshold` it alerts
(§5.1), so the worst outcome is stock held against a real order while somebody
is told the downstream service is broken.

Held-stock age still goes on the dashboard, but as an observation rather than a
safety net. A hold older than the 180s pre-pivot budget belongs to a saga past
the pivot, which will commit it, or to one that is stalled and already alerting.

### 5.5 Admin actions on a parked saga

> **Provisional.** The cancel and refund flows below are sketched, not settled.
> The reasoning holds and the transition table is consistent with it, but the
> operator-facing side needs another pass before it is built: what the dashboard
> actually shows before someone clicks, what evidence they are expected to have
> gathered, and whether `AdminRefund` should require a captured amount rather
> than inferring one. Deferred to §16. Nothing before Slice 3 depends on it.

`NEEDS_INTERVENTION` is **parked, not terminal, and not parked forever**. An
operator gets three actions, all exposed on the dashboard, and a 30 minute clock
decides if none is used.

There are two ways in, and both mean the same thing: the capture outcome is
unknown. Either it timed out three times, or the void sent to resolve it failed
transiently three times as well.

| Action | What it does |
|---|---|
| `AdminRetry` | re-send `CapturePayment` with the same idempotency key, counter reset. The gateway either returns the original capture or performs it |
| `AdminCancel` | send `VoidAuthorization` and let the result decide |
| `AdminRefund` | send `RefundPayment`, then cancel. For an operator who has checked the gateway and found a charge |

**Cancel does not decide the outcome. The void does.** The saga cannot tell
whether the capture landed, so `AdminCancel` does not assert that it did not. It
asks the gateway. A successful void proves no money moved, and the saga cancels
cleanly. A void rejected with `ALREADY_CAPTURED` proves the opposite, and the
saga rolls forward to `CONFIRMED` instead, which is what §5.2 requires of
anything past the pivot.

**Refunding is the operator's call, and only theirs.** When the gateway has been
unreachable for both the capture and the void, no automated step can establish
what happened, and the design does not guess. A human reads the gateway and
decides. `AdminRefund` is how they act on it, and because `RefundPayment` is
idempotent it is a no-op if no capture exists, so the action stays safe even if
they read it wrong. The state machine performs the refund and the cancellation;
the human only supplies the fact it could not obtain.

That is the line this design draws around refunds. No transition reaches
`REFUNDING` on its own (§5.6), and one operator action does.

**Nobody acting is also an outcome.** A saga sitting in `NEEDS_INTERVENTION` for
30 minutes takes the `AdminCancel` transition on its own, with the operator
recorded as `system`. Because that transition is a void rather than a cancel, an
unattended saga is resolved by the gateway rather than by an assumption: it
cancels only if no charge exists, and confirms if one does. It never auto-selects
`AdminRefund`, because moving money back is not a decision to make unattended.

The stock is held throughout and cannot be lost to a clock (§5.4), so waiting
costs nothing but time. A saga can park until a person arrives, which is what
makes it possible to refuse to guess.

**`CANCELLED` therefore implies the customer is not out of pocket.** Every route
to it either voided successfully, proving nothing was captured, or refunded
first. Money may have moved and come back; it is never sitting with the gateway
against a cancelled order. That is checkable over the transition
table, and it is the property that makes the state meaningful to a customer.

All three transitions enter as **synthetic messages through the same transition
table**, exactly like `SagaTimeout` (§5.3). No endpoint mutates saga state
directly. That
keeps the state machine the only writer, keeps every admin action in
`saga_steps`, and means the actions are unit-testable with the rest of the
table. Each row records the operator identity, since these are the only
transitions a person can cause and both move real money at the gateway.

In production both sit behind auth. Here they sit behind `DEMO_MODE`.

### 5.6 Why nothing after the pivot compensates

No automated transition issues a refund. `REFUNDING` exists, but the only edge
into it is the `AdminRefund` action on a parked saga (§5.5), so nothing the saga
decides for itself ever undoes a capture.

That is possible because the reservation has no clock (§5.4). The hold created
before the capture is still held when `CommitInventory` runs, however long the
capture took and however many times it was retried, because only the
orchestrator can end it. `CommitInventory` therefore cannot fail for lack of
stock. It can fail because Inventory is down, its database is unreachable, or
the broker is unavailable, and all three are transient. So
`COMMITTING_INVENTORY` retries until it succeeds, which is the correct handling
for a retriable step (§5.2).

Under a TTL this was not true, and the difference is the whole argument for
removing it. A hold that expired mid-saga could be taken by another order, and
`CommitInventory` would then land with nothing to commit against a payment that
had already been captured. Recovering from that needed a re-acquire state, a
grace period, and a refund path, and the refund existed only to resolve a state
a clock had created.

**One case is handled that the state machine cannot itself produce.** A
reservation row is never deleted. It is created `held` and moves to `committed`
or `released`, so "the hold is gone" always means the row is in a state that
cannot be committed, not that it is absent. `RELEASING_INVENTORY` is reached only
from `FINALIZING(cancel)`, which ends at `CANCELLED`, so no saga releases a hold
and then commits one. A reservation can therefore only leave `held` early from
outside: an operator releasing a live hold, a direct database edit, or an
Inventory defect.

Inventory replies `InventoryCommitFailed` with
`reasonCode = RESERVATION_NOT_HELD`, which is a business outcome rather than a
transient fault (§8), so the saga does not retry a commit that can never
succeed. **It confirms anyway**, flags `stock_discrepancy` and alerts.

That follows from the pivot rule rather than working around it. The capture
succeeded, so the order is paid and §5.2 says the saga rolls forward. Cancelling
here would take money for goods and then withdraw the order, leaving a human to
refund out of band. Confirming leaves an ordinary retail problem instead: an
order whose stock has to be found, which fulfilment handles by restocking or
backordering. The alert exists because the count of these is the oversell rate,
and it should be zero.

That is the difference between the two `InventoryCommitFailed` rows in §5.1.
Inventory being down, its database unreachable, or the broker unavailable are
transient, and retrying eventually works. A missing reservation is permanent,
and retrying it forever would loop on something that cannot succeed while the
order stays open and nobody is told.

From `NEEDS_INTERVENTION` the operator restores the stock and retries, cancels,
or refunds (§5.5). If nobody acts within 30 minutes the saga voids and lets the
gateway decide, which never ends a charged order as `CANCELLED` ([ADR-0014](./adr/0014-reservation-lease.md)).

---

## 6. Solving the dual-write problem: outbox

Every service that publishes to Kafka has the same problem: it needs to change
its own database and publish, and there is no transaction that spans both. Write
DB then publish, and a crash in between loses the message. Publish then write
DB, and a crash leaves a message describing a change that never happened.

**Any service that publishes to Kafka gets an outbox. There is no exception.**
Four of the five publish: Order, Orchestrator, Payment and Inventory.
Notification produces nothing, so the outbox rule does not reach it, though it
still has an inbox like every other consumer (§7.1).

Fix: only write to the database. In the same transaction, insert the message
into an `outbox` table. A relay reads the outbox and publishes.

```mermaid
sequenceDiagram
    autonumber
    participant H as Handler
    participant DB as Own Postgres DB
    participant R as Outbox relay
    participant K as Kafka

    H->>DB: BEGIN
    H->>DB: INSERT business rows
    H->>DB: INSERT outbox row
    H->>DB: COMMIT
    Note over H,DB: atomic. both rows land or neither does.<br/>the handler only ever wrote to one system.

    loop every 200ms
        R->>DB: SELECT WHERE published_at IS NULL<br/>ORDER BY id FOR UPDATE SKIP LOCKED
        R->>K: publish in id order, await acks
        R->>DB: UPDATE published_at
    end

    Note over R,K: crash between publish and UPDATE sends it twice.<br/>that is fine. the inbox in §7 makes it harmless.
```

```sql
CREATE TABLE outbox (
  id           BIGSERIAL PRIMARY KEY,
  topic        TEXT NOT NULL,
  partition_key TEXT NOT NULL,
  headers      JSONB NOT NULL,
  payload      JSONB NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
```

The relay polls (`SELECT ... WHERE published_at IS NULL ORDER BY id FOR UPDATE
SKIP LOCKED LIMIT 100`), publishes in id order awaiting acks, then marks rows
published. If it crashes after publishing but before marking, the message is
sent twice – which is fine, because every consumer deduplicates (§7). The
outbox guarantees at-least-once and never zero.

Polling rather than CDC/Debezium is a deliberate trade
([ADR-0006](./adr/0006-outbox-polling-relay.md)): ~80 lines of readable code
versus a Kafka Connect cluster and a connector config.

**The orchestrator gets an outbox too.** Its state transition and the command
it emits must be atomic, or a crash between them leaves a saga in
`AWAITING_INVENTORY` with no `ReserveInventory` ever sent – which costs the saga
three deadlines to recover through the timeout retry, and cancels the order
outright if the crash recurs in the same window.

**Payment and Inventory get one as well.** Each consumes a command, writes a
business row, and publishes a reply. That is the same dual-write, so it gets the
same fix. The alternative was to let the orchestrator's timeout re-send cover a
lost reply, and that argument only ever held for one of them. `AWAITING_CAPTURE`
re-sends `CapturePayment`, so a dropped `PaymentCaptured` comes back.
`AWAITING_INVENTORY` used to go straight to `VOIDING`, so a dropped
`InventoryReserved` cancelled an order whose stock was already held.

The retry added in §5.1 closes that particular hole, but it does not rescue the
argument, because the argument is non-local. Whether Payment may safely publish
without an outbox is decided by the orchestrator's transition table and its
retry counts, which live in another service. Nothing in Payment records the
dependency, and nothing in Payment breaks when the orchestrator's config
changes. An outbox is local to the service that writes it, so it holds whatever
the orchestrator does.

---

## 7. Idempotency

Three separate problems that get conflated.

| Problem | Where it comes from | Fix |
|---|---|---|
| Producer resends after a broker ack is lost | Kafka client retries | `enable.idempotence=true`, `acks=all` – the broker dedupes by producer id + sequence, within a producer session |
| Consumer reprocesses after a crash before offset commit | at-least-once delivery, offsets committed after handling | **Inbox table**, below |
| The external gateway is charged twice | retries hitting a non-idempotent third party | business idempotency key = `sagaId:stepName`, passed to the gateway |

Note what is *not* on this list: Kafka's exactly-once semantics. EOS covers
read-process-write where all three are Kafka. The moment a handler writes to
Postgres, the transaction boundary is broken and EOS guarantees nothing about
the database. Outbox plus inbox is the version of exactly-once that actually
holds when a relational database is involved
([ADR-0007](./adr/0007-inbox-idempotency.md)).

### 7.1 The inbox table

Every consuming service gets:

```sql
CREATE TABLE processed_messages (
  consumer_group TEXT NOT NULL,
  message_id     TEXT NOT NULL,
  processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, message_id)
);
```

Handler shape, and the order matters:

```
BEGIN
  INSERT INTO processed_messages (consumer_group, message_id) VALUES ($1, $2)
    ON CONFLICT DO NOTHING;
  -- 0 rows affected => already handled => ROLLBACK, commit the offset, done
  <business writes>
  <insert into outbox if this handler emits anything>
COMMIT
-- only now commit the Kafka offset
```

The dedupe row, the business write, and the outbox row are one transaction, so
there is no window where "handled" is recorded without the work being done.

`consumer_group` is part of the key because two different services legitimately
process the same `OrderCreated`.

**Every consuming service has one, including Notification.** It holds nothing
else, but a duplicate `OrderConfirmed` is a duplicate notification, and once
that is an email rather than a log line it is the customer who notices. The
reserved `notificationdb` from ADR-0003 exists for exactly this, and a service
that consumes without an inbox would be the one place the §7 rule has an
exception.

Rows are pruned after 7 days by a nightly job – long enough to outlive any
redelivery window, short enough that the table stays small.

### 7.2 The state machine is the second layer

For the orchestrator, the inbox is the mechanical guard and the transition
table is the semantic one: a duplicate `PaymentCaptured` that somehow slipped
past the inbox still hits "unexpected message in this state → ignore".

---

## 8. Failure taxonomy

The rule I want to get right here: **out of stock is not an error.** It is a
successful execution of the inventory step with a negative outcome. It must
never be retried, never reach a DLQ, and never page anyone. It flows through
the saga as `InventoryFailed` and triggers compensation. The same applies to a
capture the bank declines, or an authorization that has already expired: those
are `CaptureFailed`, not exceptions.

Every handler classifies its failure into exactly one of these:

| Class | Examples | Handling | Ends up |
|---|---|---|---|
| **Business outcome** | out of stock, capture declined, authorization expired | publish `*Failed` with a business `reasonCode` | saga compensates, never retries |
| **Transient infra** | DB connection reset, broker not available, `ECONNRESET` | publish `*Failed` with a transient `reasonCode` | saga retries the command, up to 3 |
| **Transient downstream** | gateway 503, gateway timeout | same, and the circuit breaker may park the work instead (§8.3) | saga retries the command, up to 3 |
| **Poison message** | JSON parse error, Zod validation failure, unknown `messageType` | cannot be replied to, since the message could not be understood | `.dlq` immediately |
| **Unknown** | unhandled exception in a handler | transient `reasonCode`, and every occurrence is a bug to fix | saga retries, then compensates + alert |

**A participant never retries a command. It reports.** A handler either
succeeds, or replies with a `reasonCode` saying whether the failure was
business or transient. The orchestrator owns every retry decision, because it is
the only component that knows how many attempts a step has had and what giving
up costs (§5.1).

That leaves one case a participant cannot report: it cannot reply if its own
database is unreachable, because the reply goes through its outbox (§6). Then no
message comes back at all and the saga's deadline covers it. Timeout and
transient failure drive the same attempt counter, so the two paths converge.

```mermaid
flowchart LR
    M["message from<br/>main topic"] --> H["handler"]
    H --> C{"classify"}

    C -->|"success"| OK["commit offset"]
    C -->|"business outcome<br/>out of stock / declined"| REP["publish *Failed<br/>business reasonCode"] --> OK
    C -->|"transient or unknown<br/>DB reset, gateway 503"| RET["publish *Failed<br/>transient reasonCode"] --> OK
    C -->|"poison<br/>bad JSON, schema violation"| DLQ[("topic.dlq")]

    REP --> SAGA["orchestrator"]
    RET --> SAGA
    SAGA -->|"business"| COMP["compensate"]
    SAGA -->|"transient, attempt < 3"| M
    SAGA -->|"transient, attempt = 3"| COMP

    DLQ --> CLI["dlq-replay CLI<br/>manual, after the bug is fixed"] --> M

    classDef terminal fill:#1b5e20,stroke:#0d3311,color:#fff
    classDef danger fill:#8b1a1a,stroke:#4d0f0f,color:#fff
    class OK terminal
    class DLQ danger
```

The handler's only outputs are a reply or the DLQ. It never schedules work for
itself, and the retry decision sits one hop away in the orchestrator, where the
attempt count lives.

### 8.1 Retry: the saga deadline, not a delay tier

Retry belongs in exactly one component, and it is the orchestrator. A
participant that failed a command replies saying so; it never schedules its own
retry. Two mechanisms retrying the same failure is the shape this section used
to have, and it did not survive contact with the timeline.

**What the layered version did.** A handler throwing republished the message to
a delay-tier topic (`5s → 30s → 5m → dlq`) while the orchestrator's deadline
independently re-sent a fresh command 30s later. Neither knew about the other,
so one failing step put three messages in flight against one order, each with
its own ladder, running out to t=395. The saga gave up at t=90 and cancelled.
Whatever was still parked then landed against a terminal saga, and a
`ReserveInventory` arriving that late took a hold nothing would ever release.

**Why the saga is the right owner.** It is the only component that knows how
many attempts a step has had, what the deadline is, and what giving up costs. A
participant knows none of that: Inventory cannot tell whether this is attempt
one or attempt three, or whether the right response to exhaustion is to
compensate or to page someone.

**Why the participant cannot own it instead.** A tier retry republishes the
*same* `messageId`, so the inbox (§7.1) skips it whenever the original was
processed successfully. That makes tiers structurally incapable of recovering
the case §5.2 is built on: the handler succeeded and the reply was lost. Only a
fresh command from the orchestrator, carrying a new `messageId` and the same
`idempotencyKey`, gets a reply back.

So on command and reply topics there are no delay tiers. A handler either
succeeds, or replies `*Failed` with a `reasonCode`, or is a poison message and
goes straight to the DLQ (§8.2). The orchestrator retries on a transient reply
or a timeout, three attempts, then compensates.

What this buys, beyond deleting a mechanism: **one command in flight per order
per topic becomes true without qualification**, including on the timeout path.
Nothing is ever parked, so nothing arrives after the saga that sent it has
finished, and per-key ordering is never broken. The straggler problem does not
get mitigated; it stops existing.

**Where tiers would still earn their place.** A consumer no saga drives has no
deadline behind it, so a failure there needs its own backoff. Notification is
the only one here, and it only logs, so it takes the DLQ
directly. If a consumer is added whose work is not driven by a saga step, tiers
come back for it and the mechanism is described in
[ADR-0008](./adr/0008-retry-topics-and-dlq.md).

### 8.2 DLQ

`<topic>.dlq`, one partition, 30-day retention. The original message is
preserved byte-for-byte; the diagnosis goes in headers: `x-error-class`,
`x-error-message`, `x-stack`, `x-original-topic`, `x-original-partition`,
`x-original-offset`, `x-attempts`, `x-failed-at`.

Keeping the body untouched is what makes replay possible. A small
`dlq-replay` CLI reads a DLQ topic and republishes selected messages to the
original topic.

### 8.3 Circuit breaker

Wraps calls to the stub payment gateway only – never Kafka consumption.
Rolling window of 20 calls, opens at 50% failure, stays open 30s, then 3
half-open probes.

The important decision is what to do while it is open. The obvious move –
fail the step and compensate – is wrong: it converts a 30-second gateway
outage into hundreds of permanently cancelled orders, and the compensations
hit the same dead gateway. Instead, an open breaker means **do not reply at
all**. The command is acknowledged and dropped without a reply, so the saga sits
on its deadline and re-sends 30s later, by which time the breaker has usually
closed. Compensation only happens if the whole retry budget expires, which is
the correct escalation path
([ADR-0009](./adr/0009-circuit-breaker-and-timeouts.md)).

This is the one place a participant deliberately stays silent instead of
replying (§8). Replying `*Failed` with a transient code would work too, but it
burns an attempt on a gateway that is known to be down, where waiting for the
deadline costs one attempt for the same 30 seconds.

---

## 9. Kafka configuration

| Setting | Value | Reason |
|---|---|---|
| broker mode | KRaft, single node | no ZooKeeper container ([ADR-0002](./adr/0002-kraft-mode.md)) |
| `replication.factor` | 1 (dev) | single broker; README states prod is 3 |
| `min.insync.replicas` | 1 (dev) | prod: 2 |
| producer `acks` | `all` | with RF=1 this is weak, but the setting is the correct one to ship |
| producer `enable.idempotence` | `true` | kills broker-retry duplicates |
| producer `max.in.flight.requests` | 5 | safe with idempotence on; ordering still preserved |
| consumer `enable.auto.commit` | `false` | offsets commit after the DB transaction, never before |
| consumer `isolation.level` | `read_committed` | correct default even without Kafka transactions |
| `auto.offset.reset` | `earliest` | a new consumer group must not silently skip a backlog |
| partitions | 3 main, 1 on DLQs | §9.1 has the full table and the reasoning |

Topics are created explicitly by an init container, never by
`auto.create.topics.enable`. Auto-created topics get default partition counts
and no retention config, and a typo in a topic name becomes a silently empty
topic instead of an error.

### 9.1 Partition and worker sizing

This project runs one broker, 3 partitions and a handful of demo orders. Nothing
here needs sizing. The section exists because partition count is the one Kafka
decision that cannot be walked back (§9.2).

**The decision:**

| Setting | This project | If it were real |
|---|---|---|
| `saga.replies` partitions | **3** | 24 |
| `order.events`, `*.commands` partitions | **3** | 12, except `payment.commands` at 32 |
| `*.dlq` partitions | **1** | 1 |
| `replication.factor` | **1** | 3 |
| `min.insync.replicas` | **1** | 2 |
| Instances per consumer group | **1** | scale to need, never above partitions |
| `partitionsConsumedConcurrently` | **1** | raise to cut instance count, never to raise throughput |

20 partitions total for the demo, across 10 topics. One broker carries it
without noticing. There were 35 across 25 topics before retry tiers were removed
from command and reply topics (§8.1).

**Partitions are not workers.** A partition is a queue; the worker is the
consumer. One consumer can hold every partition of a topic and still process one
message at a time.

```
workers = min( partitions, instances × partitionsConsumedConcurrently )
```

Only the first is immutable. Instances and concurrency are runtime dials. So
over-provisioning partitions is safe: they are inert until consumed, and raising
the count raises the ceiling without adding a single transaction. The demo has
**one** orchestrator worker across 3 partitions, not three.

**Where the numbers come from.** Sizing is a question about workers, and one
worker's rate is a database number, because handling a message *is* a Postgres
transaction (§6, §7):

| Cost | Estimate |
|---|---|
| `BEGIN` + 4 statements + `COMMIT`, 6 round trips | ~1.2ms |
| WAL fsync at commit | 0.5 – 2ms |
| Planning, execution, index maintenance | ~0.5ms |
| JS: parse, Zod validate, build the outbox row | ~0.3ms |
| **Total** | **~4ms, so 250 messages/s per worker** |

That is the whole handling cycle, not the `INSERT` alone – Confluent's `c`. A
Kafka partition sustains tens of thousands of small messages/s, so `p` is 40x to
200x larger and never binds. Every partition number below comes from consumer
parallelism.

**Kafka is a buffer, so capacity is sized against the sustained average.** A
burst piles up as consumer lag rather than hitting Postgres at once. Capacity
must exceed the average or the backlog never clears; how far above determines
recovery time:

```
recovery = burst ÷ (drain rate − arrival rate)
```

At 1M orders/month (0.4 orders/s average, ~20/s at a flash-sale peak), one
worker clears a ten-minute 50x burst in about three minutes.

**Payment is the slowest consumer, and it is not the busiest.** Everything above
assumed a 4ms database transaction. Payment also calls a gateway, and a capture
is ~200ms:

| Consumer | Per message | `c` |
|---|---|---|
| Orchestrator, Inventory, Order | 4ms transaction | **250/s** |
| Payment | 4ms + ~200ms gateway | **~5/s** |

At 150 sustained orders/s the orchestrator needs 3 workers and Payment needs 31.
Payment is therefore the one topic whose partition count is set by its consumer
rather than by legibility: 3 partitions cap it at 3 × 5/s = 15/s however it is
configured, so `payment.commands` needs about 32 partitions to carry that rate.

**Concurrency reduces instances, not partitions.**
`partitionsConsumedConcurrently` raises how many partitions one consumer works
on at once, so it decides whether 32 partitions are served by 32 instances or by
4. It cannot raise the ceiling, because a partition is still drained one message
at a time. Since every topic is keyed by `orderId`, that serial drain is also
what guarantees per-order ordering, and it holds without any assumption about
what the saga has in flight.

**What the 10 messages per order cost, and when 3 partitions would be needed.**

| Topic | Msgs/order | Avg/s | Peak/s |
|---|---|---|---|
| `saga.replies` | 4 | 1.5 | 80 |
| `order.events` | 2 | 0.8 | 40 |
| `inventory.commands` | 2 | 0.8 | 40 |
| `payment.commands` | 1 | 0.4 | 20 |
| `order.commands` | 1 | 0.4 | 20 |

Across all five services that is ~4 transactions/s at average and ~200/s at
peak. Background polling (four outbox relays, the sweeper, an open dashboard) is
~22 queries/s and does not vary with load, so at average volume the polling
costs five times more than the orders do.

Working the thresholds backwards, against sustained rate:

| Sustained orders/s | Orchestrator tx/s | Workers | Orders/month |
|---|---|---|---|
| 50 | 250 | 1 | 130M |
| **150** | **750** | **3** | **389M** |
| 600 | 3000 | 12 | 1.5B |
| 1000 | 5000 | 20 | past a single database |

Three partitions become necessary somewhere north of **150 sustained orders/s**,
roughly 390x this project's assumed volume. So the demo's 3 is a **legibility**
choice: one partition cannot demonstrate key-based routing and never rebalances.
The DLQ gets 1 for a positive reason – a manual replay comes back in original
order only from a single partition.

The last row is the useful one. At 1000 orders/s the orchestrator needs 5000
transactions/s and a single Postgres does perhaps 3000, so no partition count
helps. That load needs a sharded database first.

**Sizing for real, when it matters.** The standard formula is
`partitions ≥ max(t/p, t/c)`. Term 1 is throughput: at ~1KB per message even
1000 orders/s is 4 MB/s on `saga.replies`, so it stays 1 partition through any
volume this design will see. Term 2 is the one that binds, and here it is
derivable rather than guessable – past the point the database saturates, extra
workers buy contention, so:

```
max useful workers = database sustainable tx/s ÷ per-worker rate
                   = ~3000 ÷ 250  =  12
```

Rounded to a highly composite number, and padded to 24 to cover a database
roughly twice the size. 12 divides evenly for 1, 2, 3, 4, 6 and 12 workers where
14 only does 1, 2, 7 and 14, which matters because consumers get `P/N`
partitions each and an uneven remainder makes a few instances the bottleneck.

Storage is not a constraint: ~4.6 messages/s at 1KB across all topics is ~1.2
GB/day at RF=3, so seven days retention with the usual overhead is ~11 GB.

Every figure here is a planning estimate. The 4ms in particular swings with
storage, and four services share one Postgres. Slice 2 measures `c` against a
full topic and these numbers get updated. The structural conclusion does not
move: `c` stays two orders of magnitude below `p`.

**Sources:**
[Kafka capacity planning (Conduktor)](https://www.conduktor.io/glossary/kafka-capacity-planning)
for the storage formula;
[choosing topic and partition counts (Confluent)](https://www.confluent.io/blog/how-choose-number-topics-partitions-kafka-cluster/)
for `max(t/p, t/c)` and the advice to measure `c`.

### 9.2 Why not a consistent-hashing partitioner

Growing from 3 partitions to 6 re-maps most keys, because the default
partitioner is `murmur2(key) % numPartitions`. Consistent hashing would move
only `K/N` of them. I am not using it, for three reasons.

It reduces the blast radius without restoring the guarantee: *any* key that
moves loses its ordering, so it turns a certainty into a probability. It
optimises a cost Kafka does not charge, since Kafka never relocates written
messages and only future placement changes. And safety here depends on key
lifetime rather than the hash function – an `orderId` is used for seconds and
never again, so after a drain there are no live keys left to re-map, which makes
quiesce-and-expand an exact solution rather than a mitigation.

A custom partitioner would also have to be applied identically by every
producer, so `kafka-console-producer`, Connect or a DLQ replay tool would
silently misplace messages.

Consistent hashing earns its place when keys never retire – a `customerId` or
`accountId` published under for years has no drain point. Full trade-off in
[ADR-0004](./adr/0004-topic-topology.md).

### 9.3 What this does to Postgres

Partition count and database concurrency are one setting seen twice. A group has
at most one consumer per partition, each running one transaction at a time, so
the worker count is the ceiling on concurrent transactions into Postgres.

**Partitions add concurrency, not load.** 80 messages/s is 80 transactions/s
whether it arrives through 1 partition or 12. More workers means more *idle*
workers holding more connections. Load only rises if the extra capacity lets the
system process messages it was falling behind on.

**The pool is the throttle, and it is set deliberately.** Partition count is the
parallelism available; the pool is the concurrency allowed. Setting the pool
below the partition count is a feature – the extra partitions wait, lag grows,
and the database is never asked for more than it can take. Size the pool from
what Postgres sustains and let partitions exceed it. It also has to be budgeted
globally: 12 partitions across 12 instances with a pool of 10 each is 120
connections against a default `max_connections` of 100.

**Worker count is the rate limiter, so it is a safety setting.** With few
workers a burst piles up in Kafka and lag acts as backpressure. With many, the
same burst is drained at full concurrency and arrives all at once. Unbounded,
the cascade is: the database saturates, latency goes 4ms to 40ms, consumers slow
but keep holding connections, the pool exhausts, and because all five services
share one Postgres container the other four fail with it. What prevents it is an
explicit in-flight cap, a `statement_timeout`, pausing the consumer when latency
crosses a threshold, and watching consumer lag as the primary health signal.

Lag rising with a healthy database means too few workers. Lag rising with a
saturated database means too many. The symptom is identical and the fixes are
opposite.

**The partition key doubles as a locking discipline.** Everything about one
`orderId` lands on one partition and is processed serially, so the `sagas` row
for that order is never contended – no `SELECT ... FOR UPDATE`, no version
column. That holds per topic. The orchestrator consumes two, so a redelivered
`OrderCreated` could in principle overlap a reply for the same order; causality
makes it vanishingly rare, and the inbox plus ordinary row locking cover it.

Past the database ceiling the answer stops being partitions and becomes a
sharded orchestrator database. The partition key already aligns with that:
instance N owns the partitions whose keys hash into shard N.

---

## 10. Observability and the dashboard

- **Structured logs** – pino JSON, every line carrying `correlationId`,
  `sagaId`, `orderId`, `messageType`, `consumerGroup`, `attempt`. One
  `correlationId` per order means `docker compose logs | grep <id>` gives the
  complete story across all five services.
- **Stalled sagas** – any saga whose attempt counter has passed
  `stall_threshold` in a retry-forever state, listed separately and counted as a
  metric. These are the sagas that are behaving correctly and still not
  finishing, so the list is really a list of unhealthy downstream services.
- **The rest of the header strip** – outbox lag per relay, consumer lag, DLQ
  depth, breaker state, oldest held reservation, and the count of orders
  confirmed with `stock_discrepancy`. The last is the oversell rate and should
  be zero.
- **Admin actions** – `POST /api/sagas/:id/retry` and
  `POST /api/sagas/:id/cancel`, the only write endpoints that touch a saga.
  Both publish a synthetic message into the transition table rather than
  updating state directly (§5.5), and both are disabled unless the saga is in
  `NEEDS_INTERVENTION`.
- **Dashboard** – the orchestrator serves `GET /api/sagas`, `GET
  /api/sagas/:id` and `GET /api/steps?since=<seq>`, plus the UI itself at `/` as
  **one static HTML file with inline CSS and JS**. No bundler, no build step, no
  `node_modules` for the frontend, and one route to serve it. The whole thing is
  a table and a `setInterval`, so a framework and its build pipeline would be
  more machinery than the thing being built, and would add a version to keep
  current for the life of the repo. The cost is hand-written DOM updates, which
  is fine for a table and would stop being fine if the UI grew. It holds the
  last `seq` it has seen and polls every 500ms, appending whatever comes back.
  It renders a timeline per order: each step as a row, colour-coded, with
  compensation steps in a distinct colour so a rollback is legible at a glance.
  Polling an append-only log with a cursor cannot skip a step, so a slower poll
  means larger batches rather than a gappy timeline
  ([ADR-0011](./adr/0011-dashboard-polling.md)).
- **Demo controls** – env-driven fault injection so the failure paths can be
  triggered on camera: `FAIL_CAPTURE_RATE`, `FAIL_INVENTORY_RATE`,
  `DROP_REPLY_RATE` (to demo timeouts), `GATEWAY_LATENCY_MS`, and a
  `GATEWAY_DOWN` toggle to trip the breaker. A dashboard button per toggle,
  plus a **"create test order"** button so a clone-and-run needs no `curl`.
  All of it behind `DEMO_MODE=true`.

The README GIF is recorded from this dashboard: one order through the happy
path, then an inventory failure with the authorization being voided.

---

## 11. Repository layout

pnpm workspaces – shared contracts need to be a real package, and copy-pasting
the Kafka wrapper into five services would be the wrong shape.

```
kafka-saga-orchestrator/
├── docker-compose.yml
├── docs/
│   ├── DESIGN.md
│   └── adr/
├── packages/
│   ├── contracts/       # Zod schemas + envelope + type exports
│   ├── messaging/       # client wrapper, DLQ, inbox helper
│   ├── outbox/          # outbox table + relay
│   └── observability/   # pino setup, correlation propagation
├── services/
│   ├── order/
│   ├── orchestrator/
│   ├── payment/
│   ├── inventory/
│   └── notification/
└── dashboard/           # single-file SPA served by the orchestrator
```

Each service: `node:22-bookworm-slim` base ([ADR-0010](./adr/0010-node-kafka-client.md)
explains why not Alpine), non-root user, healthcheck, own database and own
migrations.

---

## 12. Data model per service

One Postgres container, five databases, five roles, no cross-database grants
([ADR-0003](./adr/0003-one-postgres-many-databases.md)).

| DB | Tables |
|---|---|
| `orderdb` | `orders`, `order_items`, `outbox`, `processed_messages` |
| `sagadb` | `sagas` (`saga_id` PK, unique `order_id`), `saga_steps`, `outbox`, `processed_messages` |
| `paymentdb` | `captures`, `refunds`, `outbox`, `processed_messages` |
| `inventorydb` | `products`, `reservations`, `reservation_items`, `outbox`, `processed_messages` |
| `notificationdb` | `processed_messages` |

`outbox` and `processed_messages` are identical in every database and are given
in §6 and §7.1, because those two tables are the decision rather than a
consequence of it. The rest, in the shape they need to be for §5.1 to work:

```sql
-- orderdb
CREATE TABLE orders (
  order_id         UUID PRIMARY KEY,
  customer_id      UUID NOT NULL,
  status           TEXT NOT NULL,          -- PENDING | CONFIRMED | CANCELLED
  authorization_id TEXT NOT NULL,
  total_amount     BIGINT NOT NULL,        -- minor units, never a float
  currency         CHAR(3) NOT NULL,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE order_items (
  order_id   UUID NOT NULL REFERENCES orders(order_id),
  sku        TEXT NOT NULL,
  quantity   INT NOT NULL CHECK (quantity > 0),
  unit_price BIGINT NOT NULL,
  PRIMARY KEY (order_id, sku)
);

-- sagadb
CREATE TABLE sagas (
  saga_id            UUID PRIMARY KEY,
  order_id           UUID NOT NULL UNIQUE,   -- one saga per order (§5)
  correlation_id     UUID NOT NULL,
  state              TEXT NOT NULL,
  attempt            INT  NOT NULL DEFAULT 1,
  deadline_at        TIMESTAMPTZ,
  stock_discrepancy  BOOLEAN NOT NULL DEFAULT false,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  -- a non-terminal saga with no deadline is invisible to the sweeper, so the
  -- database refuses to store one rather than leaving it to be noticed
  CONSTRAINT non_terminal_has_deadline CHECK (
    state IN ('CONFIRMED','CANCELLED') OR deadline_at IS NOT NULL
  )
);
CREATE INDEX sagas_due ON sagas (deadline_at)
  WHERE state NOT IN ('CONFIRMED','CANCELLED');

CREATE TABLE saga_steps (
  seq        BIGSERIAL PRIMARY KEY,
  saga_id    UUID NOT NULL REFERENCES sagas(saga_id),
  from_state TEXT,
  to_state   TEXT NOT NULL,
  message_id TEXT NOT NULL,
  actor      TEXT NOT NULL,          -- service name, 'system', or operator id
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- paymentdb
CREATE TABLE captures (
  capture_id       TEXT PRIMARY KEY,       -- issued by the gateway
  order_id         UUID NOT NULL,
  authorization_id TEXT NOT NULL,
  idempotency_key  TEXT NOT NULL UNIQUE,   -- checked before calling out (§5.2)
  amount           BIGINT NOT NULL,
  currency         CHAR(3) NOT NULL,
  captured_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE refunds (
  refund_id       TEXT PRIMARY KEY,
  capture_id      TEXT NOT NULL REFERENCES captures(capture_id),
  idempotency_key TEXT NOT NULL UNIQUE,
  amount          BIGINT NOT NULL,
  refunded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- inventorydb
CREATE TABLE products (
  sku     TEXT PRIMARY KEY,
  on_hand INT NOT NULL CHECK (on_hand >= 0)
);
CREATE TABLE reservations (
  reservation_id  UUID PRIMARY KEY,
  order_id        UUID NOT NULL UNIQUE,    -- one reservation per order (§15)
  idempotency_key TEXT NOT NULL,
  state           TEXT NOT NULL,           -- held | committed | released
  held_since      TIMESTAMPTZ NOT NULL DEFAULT now(),
  resolved_at     TIMESTAMPTZ
);
CREATE INDEX reservations_held ON reservations (held_since) WHERE state = 'held';
CREATE TABLE reservation_items (
  reservation_id UUID NOT NULL REFERENCES reservations(reservation_id),
  sku            TEXT NOT NULL REFERENCES products(sku),
  quantity       INT NOT NULL CHECK (quantity > 0),
  PRIMARY KEY (reservation_id, sku)
);
```

Availability is derived rather than stored:

```sql
SELECT p.sku, p.on_hand - COALESCE(SUM(ri.quantity), 0) AS available
FROM products p
LEFT JOIN reservation_items ri ON ri.sku = p.sku
LEFT JOIN reservations r ON r.reservation_id = ri.reservation_id AND r.state = 'held'
GROUP BY p.sku, p.on_hand;
```

Deriving it is what stops the double-decrement in §15: there is no `available`
column to update twice, so a commit that drops `on_hand` and moves the row out
of `held` leaves the figure unchanged by construction.

Migrations own these definitions once they exist. The versions here are the
shape the state machine needs, not a substitute for them.

`captures` stores an `order_id`, an `authorization_id`, a `capture_id`, the
`idempotency_key` the command carried, and timestamps. The key is what the
handler looks up before calling the gateway, so a re-sent `CapturePayment`
returns the existing `capture_id` instead of charging again (§5.2). `refunds` is
the same shape against `capture_id`, and it exists for the same reason: without
it a re-sent `RefundPayment` would refund twice. Neither table stores a card
number – Payment has never seen one
([ADR-0012](./adr/0012-authorize-before-order.md)).

`reservations` carries an `order_id`, the `idempotency_key` from the command, a
`held_since` timestamp and a state of `held | committed | released`, under a
**unique index on `order_id`**, with the reserved lines in `reservation_items`.
The key is stored because the handler compares against it, and the quantities
because availability is computed from them. Rows are
created and transitioned, never deleted, so a reservation's history is readable
from the row itself. One
reservation per order, ever: the saga reserves once, its retries carry the same
`idempotencyKey`, and no transition re-reserves after a commit or a release. The
index is what makes a late `ReserveInventory` harmless. The handler looks up by
`order_id` and finds either nothing, a `held` row with the same key, which it
returns, or a `committed` or `released` row, which means the order is already
resolved and the message is a straggler, in practice a DLQ replay, so it refuses
(§15). A release that arrives for an order with no hold still writes its
`released` row, so the evidence exists either way.

**Stock leaves the pool at `held`, not at `committed`.** Availability is
`on_hand` minus everything currently `held`, so `ReserveInventory` is what makes
the units unsellable to anyone else. `CommitInventory` does not decrement
anything a second time: it moves the row `held` → `committed` and takes the same
units off `on_hand`, leaving availability unchanged because they had already
left it. `ReleaseInventory` is the only transition that returns units, moving
the row `held` → `released` and putting them back. Decrementing again at commit
would double-count every sale, which is the easiest way to get this wrong.

There is no `expires_at` and no expiry sweeper: a
hold ends only when `CommitInventory` or `ReleaseInventory` says so (§5.4).
`held_since` exists so held stock can be listed by age, which is how an operator
finds a hold whose saga died and releases it by hand.

`sagas` carries `saga_id` (uuid v7 PK), a unique `order_id`, `correlation_id`,
`state`, `attempt`, `deadline_at`, `stock_discrepancy`, and timestamps. Retry
budgets need **one** `attempt` column, not one per step. A saga is in exactly one
state, each retried state drives exactly one command, and every budget is 3
(§5.1), so the counter is reset to 1 on every state change and read by whichever
state owns it. `AdminRetry` resets it the same way. The retry-forever states do
not use it to give up, since they never do, but they do use it to alert: past
`stall_threshold` the saga is reported as stalled (§5.1).

`saga_steps` is append-only: one row per state transition with a monotonic
`seq`, the triggering `messageId`, the from/to states, an `actor` and a
timestamp. `actor` is the service for ordinary transitions, `system` for the
sweeper, and the operator's identity for the three admin actions, which are the
only transitions a person can cause (§5.5). The
`seq` is the dashboard's polling cursor and doubles as a total order for the
audit log. It makes "why did order 123 get cancelled" a single query instead of
a log archaeology exercise.

---

## 13. Testing

| Level | What | Tool |
|---|---|---|
| Unit | transition table – every (state, message) pair, including illegal ones | vitest, no I/O |
| Unit | classifier – each failure class routes correctly | vitest |
| Integration | outbox relay publishes exactly once per row after a mid-relay crash | testcontainers (Postgres + Kafka) |
| Integration | inbox dedupe – deliver the same message 3x, assert one side effect | testcontainers |
| Integration | capture is idempotent – two `CapturePayment` for one `authorizationId` produce one capture | testcontainers |
| Unit | **no transition emits `RefundPayment` except the `AdminRefund` action**, asserted over the transition table | vitest |
| Unit | **no post-pivot state reaches `CANCELLED`**: every edge out of `FINALIZING(confirm)` and `COMMITTING_INVENTORY` leads to `CONFIRMED` | vitest |
| Unit | every reachable failure path emits either `CommitInventory` or `ReleaseInventory`, so no path leaks a hold | vitest |
| Integration | a hold is still `held` after the full pre-pivot retry budget elapses, since nothing expires it | testcontainers |
| Integration | `CommitInventory` moves a reservation `held` → `committed`, drops `on_hand`, and leaves availability unchanged, since the units left the pool at reserve | testcontainers |
| Integration | `ReleaseInventory` returns units to availability; two releases for one order return them once | testcontainers |
| Unit | `InventoryCommitFailed` with `RESERVATION_NOT_HELD` reaches `CONFIRMED` with `stock_discrepancy`; any other reason code retries forever | vitest |
| E2E | a hold released under a live post-pivot saga still reaches `CONFIRMED`, flags `stock_discrepancy`, and does not loop | docker compose |
| Unit | `AdminRetry` and `AdminCancel` are rejected from every state except `NEEDS_INTERVENTION` | vitest |
| E2E | `AdminCancel` on an unknown-capture saga voids, releases the hold and reaches `CANCELLED` | docker compose |
| E2E | `AdminCancel` where the gateway reports `ALREADY_CAPTURED` rolls forward to `CONFIRMED` instead of cancelling | docker compose |
| E2E | `AdminRefund` on a parked saga refunds, then reaches `CANCELLED` | docker compose |
| Unit | **`CANCELLED` is reachable only after a successful void or a successful refund**, asserted over the transition table | vitest |
| E2E | happy path | docker compose + a driver script |
| E2E | out of stock → `VoidAuthorization` → `CANCELLED`, and **no refund is issued** | as above |
| E2E | capture declined → void + release inventory → `CANCELLED` | as above |
| E2E | capture reply dropped → timeout → capture re-sent with same key → exactly one charge → `CONFIRMED` | as above |
| E2E | `InventoryReserved` reply dropped → timeout → reserve re-sent with same key → exactly one hold → `CONFIRMED` | as above |
| E2E | poison message → DLQ immediately | as above |

Two of these carry the design's claims and both run in CI on every push. The
out-of-stock test asserts a negative – that no charge was ever made – which is
why capture comes after the inventory hold. The
dropped-reply test asserts the other negative: exactly one charge, and the
order rolls forward to `CONFIRMED` rather than being unwound.

---

## 14. Build plan

Vertical slices. Every slice ends at a working `docker compose up` and a
commit series I would be willing to show. I would rather have slice 2 running
than slices 1 to 5 half-written.

```mermaid
flowchart LR
    S0["Slice 0<br/>Skeleton"] --> S1["Slice 1<br/>Happy path"] --> S2["Slice 2<br/>Correctness"] --> S3["Slice 3<br/>Failure handling"] --> S4["Slice 4<br/>Demo"] --> S5["Slice 5<br/>Polish"]

    classDef core fill:#1a3a5c,stroke:#0d1f30,color:#fff
    class S1,S3 core
```

Slices 1 and 3 are the ones that carry the project. If I run out of time,
slices 4 and 5 shrink, not those.

**Vertical, not module by module.** Building `contracts`, then `messaging`,
then `outbox`, then the services means designing four library APIs before a
single caller exists, and nothing runs until the last day. The rule instead:
**write it inline in the first service, extract a package when the second
service needs the same thing.** An API with one caller is a guess.

`packages/contracts` is the exception. It is the thing two services agree on,
so it exists from the first message.

**Inside a slice, hardest-to-change first.** The order below is deliberate: the
first thing built is a throwaway script that produces and consumes one message
against the real broker in the real Docker image. If the native Kafka client
does not build on `bookworm-slim`, or the KRaft config is wrong, that should
surface in the first half hour rather than after three services exist.

### Slice 0 – Skeleton

**Build**, in this order:

1. `docker-compose.yml` with Kafka KRaft only, plus a throwaway script that
   produces and consumes one message. Proves the broker config and that the
   client compiles in the image.
2. Postgres and `init.sql`: five databases, five roles, least privilege.
3. Topic-init container creating all topics with explicit partition counts.
4. `packages/contracts`: the envelope, `OrderCreated`, topic name constants.
5. Order Service: `POST /orders` writing the order row and an outbox row in one
   transaction.
6. The outbox relay loop.
7. Orchestrator: consume `order.events` and log it. No state machine yet.

Deliberately not in Slice 0: the inbox, the DLQ, the circuit breaker, the
transition table, the dashboard. The temptation is to build `packages/messaging`
properly at step 4; there is only one consumer at that point, so there is
nothing to generalise from yet.

**Done when:**

- `docker compose up` is green from cold, no manual steps.
- A message published to `order.events` is consumed and logged with its
  `correlationId` intact.
- `orderdb`'s role cannot connect to `paymentdb` (asserted by a test).
- Every topic exists with the intended partition count; a service fails
  startup if one is missing.

**Deferred:** all business logic.

### Slice 1 – Happy path

**Build:** gateway stub with authorize/capture/void, Order Service
(`POST /orders` + outbox + relay), Orchestrator (minimal transition table, its
own outbox), Inventory, Payment, Notification. Full chain from §2.3.

**Done when:**

- `POST /orders` with an `authorizationId` returns 201 and the order reaches
  `CONFIRMED` end to end, with the capture happening after the inventory hold.
- `GET /orders/:id` reflects the terminal state, so a polling client works.
- Killing the outbox relay mid-batch and restarting it still delivers every
  message at least once.
- `saga_steps` shows the full transition history for the order.

**Deferred:** retries, DLQ, breaker, dashboard, timeouts.

### Slice 2 – Correctness

**Build:** inbox dedupe in every consumer, full transition table including
illegal transitions, `deadline_at` + timeout sweeper, `ReleaseInventory`.

**Done when:**

- The same message delivered three times produces exactly one side effect.
- Every (state, message) pair in §5.1 has a unit test, including the illegal
  ones.
- An out-of-stock order voids the authorization and reaches `CANCELLED` with
  **no charge ever made** – asserted explicitly, since that is the point of the
  step ordering.
- A confirmed order ends with its units off `on_hand` and its reservation
  `committed`, and availability is the same before and after the commit.
- With `DROP_REPLY_RATE=1` on Payment, the saga re-sends `CapturePayment` with
  the same key, the gateway stub records exactly one charge, and the order
  reaches `CONFIRMED`.
- With `DROP_REPLY_RATE=1` on Inventory, the saga re-sends `ReserveInventory`
  with the same key, exactly one hold exists, and the order reaches
  `CONFIRMED` rather than being cancelled.
- Every path that reaches `CANCELLED` emitted `ReleaseInventory`, asserted over
  the transition table rather than over one run.

**Deferred:** the failure classifier, DLQ, breaker.

### Slice 3 – Failure handling

**Build:** failure classifier splitting business from transient `reasonCode`s,
DLQ with diagnostic headers, `dlq-replay` CLI, circuit breaker around the
gateway stub.

**Done when:**

- A malformed message reaches the DLQ within one poll.
- An out-of-stock order never reaches the DLQ; it produces `InventoryFailed`
  with a business `reasonCode` and the saga voids the authorization.
- A transient gateway error produces `CaptureFailed` with a transient
  `reasonCode`, the saga re-sends, and it succeeds without stalling other orders
  on the same partition.
- No participant republishes a command to itself. A transient handler failure
  comes back as a `*Failed` reply and the orchestrator decides (§8.1).
- With `GATEWAY_DOWN=true`, sagas stay pending and no order is cancelled
  before its deadline.
- `VoidFailed` 3 times ends at `CANCELLED` with a warning, because the
  authorization expires on its own.
- 3 capture timeouts land the saga in `NEEDS_INTERVENTION`, and the inventory
  reservation is still `held`, because nothing releases it without a command.
- A saga that runs its full pre-pivot budget still finds its hold in place when
  the capture lands, since reservations have no expiry (§5.4).
- No automated transition emits a refund, asserted over the transition table.
  `AdminRefund` is the only edge into `REFUNDING` (§5.5).

### Slice 4 – Demo

**Build:** dashboard SPA, cursor polling endpoint, `DEMO_MODE` toggles,
README, architecture diagram, GIF.

**Done when:**

- A saga's full timeline, including compensation, is visible live without
  reading logs.
- Outbox lag, consumer lag, DLQ depth, breaker state, stalled sagas and oldest
  held reservation are on screen.
- Someone can clone the repo, run one command, and see a compensation happen.

### Slice 5 – Polish

**Build:** CI running unit + integration + the compensation E2E, commit
history cleanup, ADR statuses finalised, README trade-offs section.

**Done when:** CI is green on a clean clone and the README states the
single-broker / RF=1 dev caveat explicitly.

---

## 15. Risks

Ordered by severity, not by when I thought of them. High means it can produce a
wrong outcome in production, not just cost me a day.

### High

None currently. The rows that were here were retired by moving the guarantee
into the transition table rather than into an operational process: retry
ownership (§8.1), the release as a step (§5.1), post-pivot always confirming
(§5.6), and the void deciding the unknown-capture case (§5.5). An empty section
is a claim, not a result, and the tests in §13 are what have to keep it true.

**Resolved: Payment and Inventory replying without an outbox.** This sat here as
High, on the belief that the orchestrator's idempotent retry recovered any lost
reply. The belief was half right, which is why it survived review. Payment was
covered, because `AWAITING_CAPTURE` re-sends. Inventory was not: the
`AWAITING_INVENTORY` timeout went straight to `VOIDING`, so a reply lost after
the hold was written cancelled an order that had succeeded. Both services now
get an outbox (§6), and the timeout retries three times before it voids (§5.1).

### Medium

| Risk | Why it bites | Mitigation |
|---|---|---|
| **Double-counting the decrement at commit** | Availability drops when a reservation is created, so `CommitInventory` must not drop it again. It converts a claim into a sale: `on_hand` falls, availability does not move. Getting this wrong is silent, because both writes look reasonable in isolation and the error only shows up as stock drifting below what was actually sold | Integration tests asserting availability before and after each transition, not just the reservation state. The one that matters checks that a commit leaves availability unchanged |
| **Outbox relay ordering is no longer load-bearing, and the code should say so** | Every transition emits exactly one command, and the saga waits for its reply, so the orchestrator's outbox almost never holds two unpublished rows for one order. The exception is a timeout firing while the relay is behind, and then both rows are the same command with the same `idempotencyKey`, so the order they publish in does not matter. Publishing in `id` order is still correct and cheap; the hazard is a future change quietly depending on it | Keep the single relay and the `id` ordering. Add the precondition as a comment where the relay orders, and a unit test asserting no transition emits two commands to the same topic, which is what would make ordering matter again |

### Low

| Risk | Why it bites | Mitigation |
|---|---|---|
| **Admin actions move money at the gateway** | Three buttons, one of which issues a refund. Each is bounded: `AdminCancel` voids first and the void decides, so it cannot end a paid order; `AdminRefund` is scoped to one `captureId` and is a no-op when no capture exists; all three carry an idempotency key, so a double-click or a stale tab replays rather than repeats. What is left is a `DEMO_MODE` deployment reachable by someone who should not have it | All three rejected unless the saga is in `NEEDS_INTERVENTION`, operator identity recorded in `saga_steps`, `DEMO_MODE` defaults off and is logged loudly at boot. In production they sit behind auth |
| **The dashboard cursor can skip steps unless it polls with a lookback** | `saga_steps.seq` is a `BIGSERIAL`. A sequence hands out numbers when a transaction starts, but rows become visible when it commits, and those orders differ. So a writer holding seq 100 can commit after one holding 101, and a dashboard that has already polled past 101 never returns 100. This needs two concurrent writers and the design has them at one instance: the §5.3 sweeper runs as its own loop alongside the consumer. The saga is unaffected and `GET /api/sagas/:id` still shows the step; what is lost is the live timeline, silently | Poll with a lookback, `since = cursor - K`, and let the dashboard drop `seq` values it has already rendered. It is an append-only log so re-reading is free, and K only has to exceed the longest write transaction. The alternative is ordering by commit visibility, which needs `track_commit_timestamp` on. ADR-0011 now states the precondition rather than claiming completeness unconditionally |
| **The refund path is the least exercised code in the system** | `REFUNDING` needs a gateway outage spanning both a capture and a void, plus an operator decision, so it runs almost never and is the classic profile of code that is broken when it finally runs. The damage is bounded rather than open-ended: `RefundPayment` carries `captureId`, so the gateway refunds against one charge and caps at its amount, and the `idempotencyKey` makes a repeat a no-op. A broken refund therefore fails to move money rather than moving too much, and the saga parks in `REFUNDING` retrying with alerts | Its own E2E test in CI rather than a unit test, exercising a real refund against the stub, plus a `DEMO_MODE` path that reaches it so it is seen working |
| **The gateway stub must honour idempotency keys, or its test proves nothing** | The capture retries re-send with the same key, and the E2E test asserts exactly one charge results. Both are validated against a stub I write, so a stub that ignores the key makes the test pass vacuously while the orchestrator's behaviour goes unchecked. The external version is not a risk here: §1.2 scopes out real payment integration, and determining a capture's outcome rests on the void rather than the key (§5.2), so a gateway without keys would cost duplicate charges on retry rather than correctness | Implement the key in the stub deliberately rather than incidentally: same key returns the original capture, same key with a different amount is rejected. The stub must also reject a void against a captured authorization, since §5.5 reads that reply as proof. The E2E tests are only meaningful once the stub can fail both assertions |
| **Native client build (`librdkafka`)** | glibc/musl mismatch surfaces as a confusing runtime error, not a build error | Pin `node:22-bookworm-slim` from Slice 0; never switch to Alpine mid-project |
| **Scope creep in the orchestrator** | Domain rules leak in one `if` at a time | The sequencing-only rule from §1.1, checked at every review of my own diffs |
| **Demo fragility** | Fault-injection toggles rot because they are not on the main path | Cover each toggle with an E2E test, so a broken toggle fails CI |
| **Doing Slice 4 before Slice 3** | The dashboard is the fun part and the failure handling is the substance | Slices are ordered deliberately; the dashboard does not start until Slice 3 is done |

Nothing is left at High. The last one there was a flag recording that a customer
might be owed money after a saga ended; it is gone because no saga now ends that
way. `CANCELLED` is reachable only after a successful void or a successful
refund, so a cancelled order is a provably unpaid one, and an outcome that cannot
be established automatically parks for an operator instead of being guessed.

Three High rows were retired getting here. Making the orchestrator the sole owner
of retry (§8.1) meant nothing is ever parked, so no command can outlive its saga.
Making the release a retried step (§5.1) meant a failed release can no longer end
as a hold nobody records. Both replaced an operational safety net with a property
of the transition table.

The retry-forever states are the one place where the transition table cannot
finish the job, because the fix is in another service. They alert instead, which
is why `stall_threshold` exists: a saga doing the right thing indefinitely is
still an incident.

---

## 16. Future improvements

Deliberately out of scope now, worth doing before this ran anywhere real.

| | Why it is deferred | What it would take |
|---|---|---|
| **Verify idempotency-key behaviour against a real gateway** | The gateway is a stub (§1.2), so its contract is one I write. Every major provider supports keys, and the void already establishes a capture's outcome without one (§5.2), so the exposure is duplicate charges on retry rather than a wrong outcome | Read the provider's documentation, then a contract test against their sandbox asserting that a repeated key returns the original capture and that a void against a captured authorization is rejected |
| **Accept events from the gateway** | The design only calls the gateway and never hears back from it, so everything it knows about an authorization comes from a reply to something it sent. But the authorization holds real money on the customer's card from the moment 3DS completes, before the order exists, and it can change state without the saga asking: it expires, it settles asynchronously on some providers, and it can be disputed. A webhook channel would also resolve the unknown-capture case directly rather than through the void probe (§5.5) | A signed webhook endpoint, its own inbox keyed on the provider's event id, and events fed into the transition table as synthetic messages exactly like `SagaTimeout`. The saga states do not change; what changes is that a fourth thing can advance them. Worth doing before this handles anyone's money, and it is a slice of its own |
| **Replication and restore** | Not a distributed-state-machine problem (§1.2). Every guarantee here assumes committed rows stay committed | Standard Postgres HA. The state machine needs nothing from it beyond that assumption holding |
| **Sharding the orchestrator database** | Past roughly 1000 orders/s no partition count helps, because a single Postgres saturates first (§9.1) | The partition key already aligns: instance N owns the partitions whose keys hash into shard N |
| **Commit-visibility cursor for the step log** | The lookback in §15 is cheaper and sufficient at this scale | `track_commit_timestamp` on, and order the cursor by commit timestamp rather than `seq` |
| **Finish the admin cancel and refund flows** | The state machine side is settled: `AdminCancel` voids and lets the result decide, `AdminRefund` is the only edge into `REFUNDING`, and both enter through the transition table (§5.5). What is not settled is the operator experience around them, which is where the mistakes would actually happen | Decide what the dashboard shows before a click, what evidence the operator is expected to have, whether `AdminRefund` takes an explicit amount, and whether a second operator has to confirm. Then the E2E tests in §13 stop being the only thing exercising the path |
| **Customer-initiated refunds** | A separate lifecycle from the saga: cancellation after confirmation, returns, goodwill (§2.4) | Its own flow. The saga's `AdminRefund` path is not a substitute, since it exists only to resolve an ambiguous capture |

---

## 17. Settled questions

Nothing open. The four that were:

| Question | Settled as |
|---|---|
| Deadline per step or global? | One global 30s, applied to every step (§5.3) |
| `sagaId == orderId` or its own uuid? | Its own uuid v7; a unique index on `sagas.order_id` enforces one saga per order (§5) |
| Dashboard read-only? | Plus a `DEMO_MODE` "create test order" button (§10) |
| Admin action on `NEEDS_INTERVENTION`? | Two: retry, and cancel. Both enter through the transition table (§5.5) |
