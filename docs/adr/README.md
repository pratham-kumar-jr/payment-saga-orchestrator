# Architecture Decision Records

I write an ADR when a decision had a real alternative. Decisions with only one
sensible answer are not here – they are in [DESIGN.md](../DESIGN.md).

Where these decisions were challenged and changed is in
[REVIEW-LOG.md](../REVIEW-LOG.md).

| #                                                 | Decision                                              | Status   |
| ------------------------------------------------- | ----------------------------------------------------- | -------- |
| [0001](./0001-orchestration-over-choreography.md) | Orchestration over choreography                       | Accepted |
| [0002](./0002-kraft-mode.md)                      | Kafka in KRaft mode, no ZooKeeper                     | Accepted |
| [0003](./0003-one-postgres-many-databases.md)     | One Postgres container, five isolated databases       | Accepted |
| [0004](./0004-topic-topology.md)                  | Command topics per service, one shared reply topic    | Accepted |
| [0005](./0005-json-zod-contracts.md)              | JSON + Zod contracts, no Schema Registry              | Accepted |
| [0006](./0006-outbox-polling-relay.md)            | Transactional outbox with a polling relay             | Accepted |
| [0007](./0007-inbox-idempotency.md)               | Inbox table for consumer idempotency, not Kafka EOS   | Accepted |
| [0008](./0008-retry-topics-and-dlq.md)            | Tiered delay topics for retry, replayable DLQ         | DLQ accepted, tiers scoped out of saga topics |
| [0009](./0009-circuit-breaker-and-timeouts.md)    | Breaker parks work, deadlines drive escalation        | Accepted |
| [0010](./0010-node-kafka-client.md)               | @confluentinc/kafka-javascript over kafkajs           | Accepted |
| [0011](./0011-dashboard-polling.md)               | Dashboard polls the saga step log with a cursor       | Accepted |
| [0012](./0012-authorize-before-order.md)          | Authorize before the order exists, saga only captures | Accepted |
| [0013](./0013-step-ordering-by-reversibility.md)  | Order saga steps by reversibility, irreversible last  | Accepted |
| [0014](./0014-reservation-lease.md)               | Reservations end by command, not by clock      | Accepted |

## Format

Context → Decision → Options with a trade-off table → Trade-off analysis →
Consequences → Action items. An ADR is not finished until it names a rejected
option and what that option would have cost.
