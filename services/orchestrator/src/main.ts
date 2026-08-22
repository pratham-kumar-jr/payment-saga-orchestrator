import pino from "pino";
import { z } from "zod";
import { consume } from "@saga/messaging";
import { GROUPS, orderCreatedSchema, parseMessage, TOPICS } from "@saga/contracts";

/**
 * Slice 0: consume order.events and log it. Proves a message written inside a
 * Postgres transaction in one service comes out of Kafka in another with its
 * correlationId intact. The saga table and transition table arrive in Slice 1.
 */

const env = z
  .object({
    KAFKA_BROKERS: z.string().default("kafka:9092"),
    LOG_LEVEL: z.string().default("info"),
  })
  .parse(process.env);

const log = pino({ level: env.LOG_LEVEL, base: { service: "orchestrator" } });

const consumer = await consume(
  {
    clientId: "orchestrator",
    brokers: env.KAFKA_BROKERS.split(","),
    groupId: GROUPS.ORCHESTRATOR,
    topics: [TOPICS.ORDER_EVENTS],
  },
  async (m) => {
    const parsed = parseMessage(m.value, orderCreatedSchema);

    if (!parsed.ok) {
      // Cannot be replied to, so it is the one class that goes to the DLQ
      // rather than back to the saga. Slice 3 routes it.
      log.error(
        { topic: m.topic, partition: m.partition, offset: m.offset, reason: parsed.error },
        "poison message",
      );
      return;
    }

    const event = parsed.message;
    log.info(
      {
        correlationId: event.correlationId,
        sagaId: event.sagaId,
        orderId: event.orderId,
        messageType: event.messageType,
        partition: m.partition,
        offset: m.offset,
        items: event.payload.items.length,
        totalAmount: event.payload.totalAmount,
      },
      "received",
    );
  },
);

log.info({ topics: [TOPICS.ORDER_EVENTS], group: GROUPS.ORCHESTRATOR }, "orchestrator consuming");

for (const sig of ["SIGTERM", "SIGINT"] as const) {
  process.on(sig, async () => {
    log.info({ sig }, "shutting down");
    await consumer.disconnect();
    process.exit(0);
  });
}
