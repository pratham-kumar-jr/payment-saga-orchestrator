# ADR-0001: Orchestration over choreography

**Status:** Accepted
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

I have five services participating in one logical transaction. Something has to
decide that Inventory runs before Payment, and that a failed capture means the
reservation must be released and the authorization voided. There are two ways
to encode that ordering.

## Decision

I'm giving a dedicated **Saga Orchestrator** service ownership of the workflow
as an explicit state machine. Participants receive commands and reply with
outcomes. They know nothing about what comes before or after them.

## Options considered

### Option A: Choreography

Each service listens for the previous service's event and reacts. Payment
listens for `InventoryReserved`, Inventory listens for `OrderCreated`, and so on.

```mermaid
flowchart LR
    O["Order"] -->|OrderCreated| I["Inventory"]
    I -->|InventoryReserved| P["Payment"]
    P -->|PaymentCaptured| N["Notification"]
    P -.->|"CaptureFailed:<br/>Payment must know<br/>Inventory needs releasing"| I

    linkStyle 3 stroke:#8b1a1a,stroke-width:2px
```

The dashed edge is where this breaks. Everything stays clean until
compensation. Then Payment has to know what Inventory did and how to undo it.

| Dimension | Assessment |
|---|---|
| Complexity (per service) | Low – each service is a small consumer |
| Complexity (system) | High – the workflow exists nowhere |
| Coupling | Deceptive: no code coupling, heavy semantic coupling |
| Debuggability | Poor – "why did this order cancel?" spans five log streams |
| Changing the flow | Requires editing multiple services |
| Timeouts | No component owns the order's elapsed time |
| Testability | End-to-end only; the flow does not exist until all services run |
| Messages per step | 1 – the cheapest option on the wire |

**Pros:** no single point of failure; no extra service; each service is
genuinely independent at the code level; half the message volume of
orchestration.

**Cons:**

- The business process is not written down anywhere. It is implicit in
  subscription topology, so reading the flow means grepping five repositories
  for topic names.
- Inserting a fraud check between the two steps means editing two services that
  had no reason to know about each other, and nothing records that the flow
  changed.
- Compensation reintroduces the coupling. When the capture fails, *Payment*
  has to know that the reservation must be released. Payment ends up knowing
  the whole flow, implicitly and undocumented.
- Nobody owns timeouts. "This order has waited too long" is a statement about
  the order, and no participant knows which step it is or what the order's
  total deadline is. Without an owner for the deadline sweeper, a lost reply
  leaves the order stuck forever with no path out.
- No queryable saga state. The state of a flow is implicit in which messages
  have been consumed, which I cannot `SELECT`. That leaves a dashboard and an
  ops team with no data source.

### Option B: Orchestration

```mermaid
flowchart TB
    ORCH{{"Saga Orchestrator<br/>owns the transition table"}}
    O["Order"]
    P["Payment"]
    I["Inventory"]
    N["Notification"]

    ORCH <-->|command / reply| O
    ORCH <-->|command / reply| P
    ORCH <-->|command / reply| I
    O -->|OrderConfirmed / OrderCancelled| N

    classDef hub fill:#1a3a5c,stroke:#0d1f30,color:#fff
    class ORCH hub
```

The topology is a star. Participants know only their own command and their own
reply. Nothing points sideways, so nothing has to be redrawn when the flow
changes.

| Dimension | Assessment |
|---|---|
| Complexity (per service) | Low – consume command, do work, reply |
| Complexity (system) | Low – one file describes the whole flow |
| Coupling | Star topology, explicit |
| Debuggability | Good – one table has every saga's full history |
| Changing the flow | Edit one transition table |
| Timeouts | Owned by the orchestrator, one sweeper |
| Testability | Transition table is a pure function – unit-testable, no I/O |
| Messages per step | 2 – command out, reply back |

**Pros:**

- The workflow is one file, readable top to bottom.
- Compensation ordering is more rows in the transition table, inside the
  component whose job is knowing the flow.
- Timeouts have an owner, so the deadline sweeper has somewhere to live.
- Saga state is a queryable row plus an append-only step log, produced as a
  by-product of doing the work. It doubles as the audit trail and the
  dashboard's data source.
- Every (state, message) pair, including every illegal one, is a unit test with
  no broker and no containers. Failure branches are the hardest paths to reach
  end-to-end and the easiest to cover here.

**Cons:**

- The orchestrator is on the critical path for every order and needs its own
  availability story.
- Message volume roughly doubles: two hops per step instead of one.
- It can become a god object if business logic leaks into it.

## Trade-off analysis

I chose orchestration because of compensation. Choreography handles happy paths
well and degrades as soon as I need coordinated rollback. "Undo the previous
three steps" is a statement about the whole flow, and choreography has nowhere
to put statements about the whole flow. Timeouts and saga state fail for the
same reason.

The doubled message count is a real cost and would carry weight at high
throughput. This system is not chasing throughput, and two hops per step at
demo volumes costs nothing measurable.

The god-object risk is manageable with a rule: the orchestrator holds
*sequencing* logic only. It never knows what a valid card number looks like or
how stock is allocated. If a rule needs domain data to evaluate, it belongs in
a participant, and the participant reports the outcome back as a reply.

## When choreography would be the right call

Choreography wins when the flow is two or three steps, has no compensation, has
no deadline, and the participants are genuinely independent – "order placed,
now update the analytics warehouse and warm a cache".

Once coordinated rollback or a deadline enters the picture, a coordinator is
required, whether I write it down or leave it smeared across five services.

## Consequences

- Easier: reasoning about the flow, adding steps, compensations, timeouts,
  building the dashboard, testing (the transition table is a pure function).
- Harder: the orchestrator sits on the critical path for every order. It needs
  its own outbox and its own idempotency, same as the services it coordinates.
- Revisit if: the flow grows past ~15 states, at which point a workflow engine
  (Temporal, Camunda) starts earning its keep over a hand-rolled table.
