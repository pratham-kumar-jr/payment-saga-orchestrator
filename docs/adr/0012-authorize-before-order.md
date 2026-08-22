# ADR-0012: Payment is authorized before the order exists; the saga only captures

**Status:** Accepted
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

The saga is asynchronous. `POST /orders` persists the order, enqueues
`OrderCreated`, and returns 201 while the workflow is still running. That
leaves one question unanswered: at what point does the frontend collect payment
details?

A Kafka consumer cannot run an OTP challenge. By the time the payment step
executes, the HTTP request that started the saga has already been answered and
the user may have closed the tab. Anything that needs the customer to be
present has to happen before the saga starts.

Two rules constrain the answer for the Indian market:

- **Card storage.** RBI does not permit merchants to store customer card
  details on their own servers. Merchants must use tokenization, and the token
  is issued by the card network (Visa/Mastercard). The rules came into effect
  on 1 January 2022, with full compliance required by 30 September 2022.
- **Two-factor authentication.** RBI's 2FA guidelines, effective 1 April 2026,
  require two independent authentication factors for digital payments, at least
  one of which is dynamically generated and unique to the transaction. SMS OTP
  remains acceptable as that factor.

Card payments already separate a charge into two operations, and the two halves
have very different requirements:

| Operation | What happens | Timing | Customer present? |
|---|---|---|---|
| **Authorization** | Bank reserves funds on the card and holds them ~7 days | Synchronous, may require 3DS/OTP | Yes |
| **Capture** | Money actually moves to the merchant | Asynchronous, can happen much later | No |

The half that needs the customer is also the half that is synchronous.

## Decision

- The frontend collects card details in the PSP's **hosted fields**, completes
  3DS/2FA there, and obtains an **authorization** before it calls
  `POST /orders`.
- The request body is `{ items, authorizationId }`. It never carries card data.
- The saga's payment step is a **capture** against that `authorizationId`.
  Capture needs no user interaction, so it is safe to run from a consumer.
- **No card data ever enters Kafka.** Messages carry an authorization reference
  and an amount.

Topics are retained for days, replicated across brokers, land in DLQs when a
handler fails, are written to service logs, and are rendered on the dashboard.
A PAN in a message would put every broker disk and every log aggregator into
PCI scope, and there is no way to take it back out once a message has been
produced.

## Options considered

### Option A: Authorize in the frontend, before the order exists (chosen)

| Dimension | Assessment |
|---|---|
| Where the customer is needed | Checkout page only, before the saga starts |
| What the saga does | Capture against an existing authorization |
| Card data on my servers | None – hosted fields, network token |
| Failure if the PSP is down | Order cannot be created at all |
| Deadline pressure | Authorization expires in ~7 days |

**Pros:** no step in the saga needs user interaction, so every participant can
be a plain consumer. The money question is settled before the workflow starts,
which means the saga never begins work it has no funding for. Compliant with
both the tokenization rules and the 2FA mandate, because the challenge happens
in the PSP's frame while the customer is watching it. The payment step becomes
deterministic: a capture against a known-good authorization either succeeds or
fails for a small, enumerable set of reasons.

**Cons:** the frontend does more work and has to handle 3DS redirects and
authorization errors itself. The order cannot be created while the PSP is down,
so a gateway outage becomes a checkout outage rather than a slow saga. An
authorization can expire if the saga somehow stalls for days.

### Option B: Collect payment inside the saga, after the order is created

The order is created first, and the payment step prompts the customer.

**Pros:** the simplest possible checkout page – collect items, post them, done.

**Cons:** impossible for card-not-present transactions under the 2FA mandate.
There is no way to run an OTP challenge from a Kafka consumer: the consumer has
no connection to the browser, no session, and no guarantee the customer is
still there. Making it work would require the user to keep the tab open for the
lifetime of the saga plus a synchronous callback path from the browser back
into the orchestrator, which reintroduces exactly the request-scoped coupling
the asynchronous design exists to remove. Rejected.

### Option C: Collect card details in the backend and charge them during the saga

The API takes the card number, stores it, and the payment step charges it.

**Pros:** the saga owns the whole payment lifecycle, so there is one place to
reason about money.

**Cons:** this puts a raw PAN on my servers, which RBI prohibits outright, and
which PCI-DSS makes prohibitively expensive even where it is allowed. The card
number would then have to reach Payment Service somehow, and the only transport
in this system is Kafka. Rejected outright.

## Trade-off analysis

**The auth/capture split is what makes the asynchronous design workable.**
Without it, "take the money" is a single operation that needs the customer
present, and a customer cannot be present for a workflow that outlives their
HTTP request. Splitting it moves the interactive part in front of the saga and
leaves the saga with an operation that is purely server-to-server.

**The genuine exception is UPI.** A UPI collect request is inherently
asynchronous: the PSP pushes a request to the customer's UPI app, the customer
approves it there, and that can take minutes. The outcome arrives as a PSP
webhook. There is no synchronous authorization to obtain before the order
exists, so the ordering in this ADR does not hold. Supporting UPI would require
the order to exist in a `PENDING_PAYMENT` state before payment resolves, with
the saga legitimately owning the authorization and waiting on a webhook rather
than a capture reply.

This project models card payments only and treats UPI as out of scope. Adding
UPI is not a new payment adapter; it is a new pre-saga state and a new inbound
webhook path, and the state machine would have to grow a state that this design
currently does not have.

## Consequences

- Easier: no participant needs user interaction; the payment step is a
  deterministic server-to-server call; nothing in Kafka is in PCI scope.
- Harder: authorization expiry is a real deadline that bounds how long a saga
  may take. The saga deadline from ADR-0009 must stay comfortably inside the
  ~7 day authorization hold, and a stalled saga is now a money problem rather
  than only a latency problem.
- Payment Service stores `authorization_id` and `captured_at`. It never stores
  a PAN, and its schema has no column that could hold one.
- The stub gateway must model **authorize**, **capture**, **void**, and
  **refund** as four distinct operations, because the saga's compensation
  depends on which of them has run. A stub that only exposes charge/refund
  cannot express the design.
- Revisit if: UPI or any other push-based payment method comes into scope, at
  which point the pre-saga `PENDING_PAYMENT` state described above becomes
  mandatory.

## Action items

1. [ ] `POST /orders` accepts `{ items, authorizationId }` only. Zod schema in
   `packages/contracts` rejects any property that looks like card data.
2. [ ] Stub gateway exposes `authorize`, `capture`, `void`, `refund` as four
   operations, each independently failable via env flags.
3. [ ] Payment Service schema: `authorization_id`, `captured_at`, `amount`. No
   PAN column, documented in a comment on the migration.
4. [ ] Validate the authorization with the gateway at order creation time, so
   an invalid reference fails the 201 rather than the saga.
5. [ ] Assert in a test that no contract in `packages/contracts` has a field
   carrying card data, so the rule survives future message types.

## Sources

- [RBI two-factor authentication guidelines, effective April 2026](https://www.business-standard.com/finance/news/rbi-two-factor-authentication-digital-payments-guidelines-2026-125092501154_1.html)
- [RBI card tokenisation rules explained (Razorpay)](https://razorpay.com/blog/card-tokenisation-all-you-need-to-know/)
