# ADR-0005: JSON + Zod contracts, no Schema Registry

**Status:** Accepted
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

Five services exchange messages. Something has to guarantee that what Payment
publishes is what the orchestrator can parse, and that changing a field does
not silently break a consumer at 3am.

## Decision

I'm using a single `packages/contracts` workspace package. Every message is a
Zod schema, and TypeScript types are inferred from those schemas rather than
written by hand. Producers validate before publishing, consumers validate on
receipt. Wire format is plain JSON. No Confluent Schema Registry.

## Options considered

### Option A: Avro + Confluent Schema Registry

| Dimension | Assessment |
|---|---|
| Complexity | High – extra container, magic byte prefix, codegen step |
| Compatibility enforcement | Strong – broker-side backward/forward checks |
| Payload size | Compact binary |
| Polyglot | Excellent |
| Debuggability | Poor – `kafka-console-consumer` shows binary |

**Pros:** the registry can *reject* an incompatible schema before it ships,
which discipline alone cannot do. Compact wire format. Standard in polyglot
organisations.

**Cons:** one more container, a codegen step in the build, and messages become
unreadable in the terminal and in the DLQ. Its main benefit is a cross-language
contract, and this project is single-language.

### Option B: JSON + Zod (chosen)

| Dimension | Assessment |
|---|---|
| Complexity | Low – one package, no infra |
| Compatibility enforcement | Convention + tests, not enforced by infra |
| Payload size | Larger, irrelevant at this scale |
| Polyglot | Poor |
| Debuggability | Excellent – readable everywhere |

**Pros:** the schema and the TypeScript type are the same artifact, so they
cannot drift. Validation happens at the process boundary, where a malformed
message can be classified as poison and DLQ'd cleanly instead of blowing up
halfway through a handler with half the work done. Messages stay readable in
logs, in `kafka-console-consumer`, in the DLQ, and in the dashboard.

**Cons:** nothing stops me publishing a breaking change; only tests and review
catch it. Verbose on the wire.

### Option C: Hand-written TypeScript interfaces, no runtime validation

**Cons:** compile-time types say nothing about bytes that arrived over a
network from another process. This is how you get
`Cannot read property 'amount' of undefined` in production. Rejected outright.

## Trade-off analysis

The registry buys enforcement. Zod buys legibility and no extra
infrastructure. I chose Zod because I want to be able to read any message at
any point in the pipeline while debugging. The cost is that schema evolution is
governed by convention rather than by a broker that refuses the deploy.

Mitigations, so this stays a managed risk:

- `schemaVersion` is in the envelope and in the Kafka headers from day one, so
  a versioned migration is possible without a redesign.
- Additive-only rule within a version, stated in the contracts README.
- A contract test that pins the JSON shape of every message, so an accidental
  change fails CI.

The README should say that Avro + Schema Registry is the right answer in a
polyglot org, and why I did not choose it here.

## Consequences

- Easier: debugging, DLQ inspection, the dashboard, onboarding a reader.
- Harder: a future non-Node consumer would need the schemas hand-ported.
- Revisit if: a second language joins, or if messages leave this repo's
  ownership boundary.

## Action items

1. [ ] `packages/contracts` exports schemas, inferred types, topic constants
   and the envelope builder.
2. [ ] `parseMessage()` helper that returns a discriminated
   `{ok: true, msg} | {ok: false, reason: 'poison'}` – so validation failure is
   routed, never thrown.
3. [ ] Snapshot tests pinning every message's JSON shape.
