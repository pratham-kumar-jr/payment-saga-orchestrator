# ADR-0011: Dashboard polls the saga step log with a cursor

**Status:** Accepted
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

A saga is invisible. The interesting behaviour – stock held, then a capture,
then an authorization voided – happens across five containers in about two
seconds. Without a way to see it, the only way to check a run is to tail five
log streams and correlate by id.

I want the state machine visible while I am building and testing it. The
question is how the browser gets the updates.

The client already polls `GET /orders/:id` to find out when its order reaches a
terminal state ([ADR-0012](./0012-authorize-before-order.md)). So there is
already one polling mechanism in the system.

## Decision

The dashboard polls. The orchestrator serves:

- `GET /api/sagas` – list with current state, age, outcome
- `GET /api/sagas/:id` – full `saga_steps` history for one order
- `GET /api/steps?since=<seq>` – every step appended after `seq`

- `/` – the UI itself, one static HTML file with inline CSS and JS

`saga_steps` gets a monotonic `seq BIGSERIAL`. The dashboard holds the last
`seq` it has seen, polls every 500ms, and appends whatever comes back. No SSE,
no WebSocket, no long-lived connections anywhere.

No bundler and no build step for the frontend. The UI is a table and a
`setInterval`, so a framework would add a toolchain, a `node_modules` and a
version to keep current for the life of the repo, in exchange for state
management this does not need. The cost is hand-written DOM updates, which is
fine for a table and would stop being fine if the UI grew.

## Options considered

### Option A: Cursor polling over the step log (chosen)

| Dimension | Assessment |
|---|---|
| Complexity | Lowest – one endpoint, `setInterval`, no connection state |
| Infra | None |
| Orchestrator impact | Ordinary request/response, no held connections |
| Reconnect | Nothing to reconnect; the next poll just works |
| Completeness | Total, provided the cursor tolerates out-of-order commits |

**Pros:** stateless on both sides. Survives an orchestrator restart, a laptop
sleeping, a proxy with an aggressive idle timeout, and a closed tab, with no
code for any of those cases. Uses the same mechanism the order client already
uses, so there is one pattern in the system instead of two.

**Cons:** a query every 500ms per open dashboard even when nothing is
happening. Up to 500ms of latency before a transition appears.

### Option B: Server-Sent Events

**Pros:** push, so a transition appears immediately. `EventSource` handles
reconnection.

**Cons:** the orchestrator acquires long-lived connections, which means a
connection cap, a heartbeat so idle proxies do not drop the stream, and a new
concurrency concern in a service that is on the critical path for every order.
It also needs a cursor anyway to backfill what was missed while disconnected,
so it ends up containing Option A plus a streaming layer on top.

### Option C: WebSocket

**Pros:** bidirectional, if the dashboard ever grows controls.

**Cons:** everything in Option B, plus a dependency and hand-written reconnect
logic, for a capability a read-only dashboard does not use. The demo-mode
fault-injection toggles are plain `POST` endpoints.

### Option D: A separate dashboard service consuming all topics

**Pros:** true separation; the dashboard becomes another event consumer.

**Cons:** a sixth service rebuilding saga state from a stream the orchestrator
already stores authoritatively. It reconstructs a projection of data that
exists, correctly, one hop away.

## Trade-off analysis

I rejected polling in the first draft of this ADR, on the grounds that a saga
completes in under two seconds so a 1s poll would show the start and the end
and miss the middle. That reasoning was wrong, because I had the wrong model of
what is being polled.

**Polling a log is not sampling.** Missing intermediate values is what happens
when you sample a gauge – you read "current state" at intervals and whatever
changed between reads is gone. `saga_steps` is not a gauge. It is an
append-only log, and the dashboard reads it with a cursor, so every poll
returns *every* step that happened since the last one. The poll interval cannot
cause a step to be missed; a slower poll makes updates arrive in slightly larger
batches and nothing else.

That holds for the interval, not for the cursor. `seq` is a `BIGSERIAL`, handed
out when a transaction starts rather than when it commits, so a lower `seq` can
become visible after a higher one has been read past. The dashboard therefore
polls with a small lookback and drops values it has already rendered, which
costs nothing on an append-only log. DESIGN.md §15 carries the detail.

Once that is clear, the case for SSE mostly evaporates. Its remaining advantage
is latency, and the consumer is a human looking at a screen, for whom 500ms is
not perceptible. Against that, SSE puts long-lived connections into the service
that owns the workflow for every order in the system.

The cost that is real is the idle query load: one dashboard open on an
otherwise quiet system still issues two queries a second. At this scale that is
nothing, and the query is an indexed read of `seq > $1`. If the dashboard were
ever opened by many people at once, the answer would be a cache in front of the
endpoint rather than a switch to streaming.

## Consequences

- Easier: no connection lifecycle anywhere; the orchestrator's HTTP surface
  stays plain request/response; the dashboard survives restarts and sleeps with
  no reconnect code.
- The API is read-only except for three `POST` endpoints: the two admin actions
  on a parked saga, and the `DEMO_MODE` fault-injection toggles. None of them
  writes saga state directly. They publish a synthetic message into the
  transition table, so the state machine stays the only writer (DESIGN.md §5.5).
- Harder: constant low-level query traffic while a dashboard is open; a
  transition can be up to one poll interval old.
- `saga_steps` needs a monotonic `seq` and an index on it. That column is
  useful on its own as a total order for the audit log.
- Revisit if: the dashboard is ever opened by enough people that idle polling
  shows up in database load. Cache first, stream only if that fails.

## Action items

1. [ ] `seq BIGSERIAL` on `saga_steps`, indexed, plus `GET /api/steps?since=`.
2. [ ] Append the step row and commit before it can be read – never emit a
   transition the transaction might still roll back.
3. [ ] Timeline UI: one row per order, one cell per step, distinct colour for
   compensation, red for `NEEDS_INTERVENTION`.
4. [ ] Show outbox lag, retry-tier depth, DLQ depth, breaker state and
   oldest held reservation in a header strip, so a stalled relay, a filling DLQ
   or a leaked hold is visible without opening metrics.
5. [ ] `DEMO_MODE` buttons: create test order, fail capture, fail inventory,
   drop reply, gateway down. The create button means a clone-and-run needs no
   `curl` to see a saga execute.
6. [ ] Retry and cancel buttons on a `NEEDS_INTERVENTION` row, hidden on every
   other state, each recording the operator in `saga_steps`.
7. [ ] Back off the poll interval when the tab is hidden, via the Page
   Visibility API. One line, and it removes most of the idle cost.
