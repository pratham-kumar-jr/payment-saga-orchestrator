# ADR-0010: Use @confluentinc/kafka-javascript, not kafkajs

**Status:** Accepted
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

All five services are Node/TypeScript. The Kafka client choice affects the
Docker base image, whether transactions are available, and how much maintenance
risk the project carries.

## Options considered

### Option A: kafkajs

| Dimension | Assessment |
|---|---|
| Implementation | Pure JavaScript, no native deps |
| Docker image | Works on Alpine, small image |
| Maintenance | Volunteer-maintained; **last npm publish was 2.2.4 on 2023-02-27** |
| Ecosystem | Very large – most Node/Kafka tutorials use it |
| API | Clean promise-based `eachMessage` |

**Pros:** by far the most examples online. No native compilation, so builds are
fast and Alpine works. The API is pleasant.

**Cons:** over three years without a release. Kafka 4.x shipped meaningful
protocol work in that window, and a client frozen since early 2023 leaves me
with no upstream path for a protocol bug or a CVE.

### Option B: @confluentinc/kafka-javascript (chosen)

| Dimension | Assessment |
|---|---|
| Implementation | Wrapper around librdkafka (C) |
| Docker image | Needs glibc – `node:22-bookworm-slim`, not Alpine |
| Maintenance | GA, actively released (1.10.x, published July 2026) |
| Ecosystem | Smaller, but the KafkaJS-compatible API means KafkaJS examples largely transfer |
| API | Both a KafkaJS-compatible surface and a native one |

**Pros:** actively maintained and commercially supported. librdkafka is the
same battle-tested core the Python, Go, and .NET clients use, so the semantics
(idempotent producer, transactions, backoff behaviour) are the reference
implementation rather than a reimplementation. Ships a KafkaJS-compatible API,
so the migration cost from Option A is close to zero and existing knowledge
transfers.

**Cons:** native dependency – Alpine needs a musl build or a different base
image, and build times are longer. Fewer blog posts. A native crash is harder
to debug from Node.

## Trade-off analysis

Performance does not decide this at the scale I'm targeting. Maintenance does.
A client with no release since February 2023 has no answer for a protocol bug
against a Kafka 4.x broker except forking it myself.

The usual reason to accept an unmaintained pure-JS client, avoiding native
builds, is cheap to pay here: switching the base image from `node:22-alpine` to
`node:22-bookworm-slim` costs roughly 40MB per image and nothing else.

The smaller ecosystem matters less because of the KafkaJS-compatible API. My
code stays KafkaJS-shaped, so KafkaJS answers still apply when something goes
wrong.

## Decision

Use `@confluentinc/kafka-javascript`, programming against its KafkaJS-compatible
API so that the code reads like every KafkaJS example while running on
librdkafka.

Wrap it in `packages/messaging` behind a small interface (`publish`,
`consumeWithRetry`) so that no service imports the client directly. The wrapper
keeps this decision reversible in one file.

## Consequences

- Easier: current, supported client; transactions available if ever needed;
  librdkafka's mature backoff and idempotence semantics.
- Harder: glibc base image; longer `docker build`; less Stack Overflow surface.
- Revisit if: build friction in CI becomes a real cost, in which case the
  wrapper makes a swap to kafkajs a one-file change.

## Action items

1. [ ] Base image `node:22-bookworm-slim` for all services; note the reason in
   the Dockerfile.
2. [ ] `packages/messaging` wrapper – no service imports the Kafka client
   directly.
3. [ ] Pin the client version; document the tested Kafka broker version
   alongside it.

## Sources

- [confluent-kafka-javascript on GitHub](https://github.com/confluentinc/confluent-kafka-javascript)
- [Confluent's JavaScript client is now GA](https://www.confluent.io/blog/introducing-confluent-kafka-javascript/)
- [Migrating to the JavaScript client from KafkaJS](https://docs.confluent.io/kafka-clients/javascript/current/migration.html)
- kafkajs version/publish date via `npm view kafkajs version time.modified`
