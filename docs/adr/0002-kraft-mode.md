# ADR-0002: Run Kafka in KRaft mode, no ZooKeeper

**Status:** Accepted
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

Kafka historically needed ZooKeeper for cluster metadata: controller election,
topic configs, ACLs. KRaft replaces that with a Raft quorum inside Kafka
itself. I need to pick one for the Docker Compose setup.

## Decision

I'm using KRaft. A single `kafka` container in combined controller+broker mode.
No ZooKeeper service anywhere in the project.

## Options considered

### Option A: KRaft

| Dimension | Assessment |
|---|---|
| Compose complexity | 1 service, ~10 env vars |
| Startup time | Fast – no cross-service dependency wait |
| Future-proof | Yes – this is the only mode current Kafka supports |
| Tutorial availability | Now the default in current docs |

**Pros:** one fewer container and one fewer healthcheck ordering problem.
Metadata lives in an internal Kafka topic, so there is one storage system to
reason about. Controller failover is faster.

**Cons:** older Stack Overflow answers and blog posts assume ZooKeeper, so
copy-pasted config will not work. Requires a `KAFKA_CLUSTER_ID` and a
`kafka-storage format` step (handled by the image entrypoint).

### Option B: Kafka + ZooKeeper

| Dimension | Assessment |
|---|---|
| Compose complexity | 2 services, dependency ordering, 2 healthchecks |
| Startup time | Slower – broker waits on ZK |
| Future-proof | No |
| Tutorial availability | Large but ageing corpus |

**Pros:** matches most existing tutorials and a lot of enterprise deployments
still in the field.

**Cons:** ZooKeeper support was removed in Kafka 4.0 (March 2025). The current
line is 4.3.x, so a ZooKeeper compose file targets a mode the broker no longer
runs.

## Trade-off analysis

The only argument left for ZooKeeper is familiarity, and I would be getting
familiar with a component that no longer ships. I'd rather spend the
complexity budget on saga semantics than on operating a coordination service
the platform does not require. Fewer containers in the compose file also means
less to read before the saga logic.

## Consequences

- Easier: a readable compose file; faster `docker compose up` in a demo.
- Harder: cannot copy ZooKeeper-era config snippets; must set a fixed
  `CLUSTER_ID` so restarts do not reformat storage.
- Note for the README: state explicitly that this is single-broker,
  `replication.factor=1`, development-only, and that production is 3 brokers
  with `min.insync.replicas=2`.

## Action items

1. [ ] Pin the Kafka image to a specific 4.3.x tag, not `latest`.
2. [ ] Set a static `CLUSTER_ID` in `.env` so volumes survive restarts.
3. [ ] Topic creation via an init container, not `auto.create.topics.enable`.

## Sources

- [Apache Kafka 4.0.0 release announcement](https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/)
- [Apache Kafka 4.0: default KRaft (Confluent)](https://www.confluent.io/blog/latest-apache-kafka-release/)
