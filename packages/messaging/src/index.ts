import { KafkaJS } from "@confluentinc/kafka-javascript";
import type { Envelope } from "@saga/contracts";

/**
 * Thin wrapper over the Confluent client, using its KafkaJS-compatible surface
 * so the code reads like every KafkaJS example while running on librdkafka
 * (ADR-0010).
 */

const { Kafka, logLevel } = KafkaJS;

export interface ClientOptions {
  clientId: string;
  brokers: string[];
}

function client({ clientId, brokers }: ClientOptions) {
  return new Kafka({
    kafkaJS: { clientId, brokers, logLevel: logLevel.WARN },
  });
}

export interface PublishRecord {
  topic: string;
  /** Everything about one order shares a key, so it shares a partition. */
  key: string;
  headers: Record<string, string>;
  message: Envelope;
}

export interface Publisher {
  publish(records: PublishRecord[]): Promise<void>;
  disconnect(): Promise<void>;
}

export async function createPublisher(opts: ClientOptions): Promise<Publisher> {
  const producer = client(opts).producer({
    kafkaJS: {
      // Kills broker-retry duplicates within a session. Across restarts, the
      // inbox is what covers it (ADR-0007).
      idempotent: true,
      acks: -1, // all
      compression: KafkaJS.CompressionTypes.LZ4,
    },
  });
  await producer.connect();

  return {
    async publish(records) {
      // One at a time, awaited in order: the relay depends on rows reaching
      // the broker in id order.
      for (const record of records) {
        await producer.send({
          topic: record.topic,
          messages: [
            {
              key: record.key,
              value: JSON.stringify(record.message),
              headers: record.headers,
            },
          ],
        });
      }
    },
    disconnect: () => producer.disconnect(),
  };
}

export interface ConsumeOptions extends ClientOptions {
  groupId: string;
  topics: string[];
  /** Raised only where a slow external call dominates, e.g. Payment (§9.1). */
  partitionsConsumedConcurrently?: number;
}

export interface IncomingMessage {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  headers: Record<string, string>;
  value: Buffer;
}

export interface Consumer {
  disconnect(): Promise<void>;
}

export async function consume(
  opts: ConsumeOptions,
  handler: (m: IncomingMessage) => Promise<void>,
): Promise<Consumer> {
  const consumer = client(opts).consumer({
    kafkaJS: {
      groupId: opts.groupId,
      // After the handler, never before: committing first loses messages,
      // committing after means duplicates, which the inbox absorbs.
      autoCommit: true,
      autoCommitInterval: 1000,
      // A new group must not silently skip a backlog.
      fromBeginning: true,
    },
  });

  await consumer.connect();
  await consumer.subscribe({ topics: opts.topics });

  void consumer.run({
    partitionsConsumedConcurrently: opts.partitionsConsumedConcurrently ?? 1,
    eachMessage: async ({ topic, partition, message }) => {
      const headers: Record<string, string> = {};
      for (const [key, value] of Object.entries(message.headers ?? {})) {
        if (value != null) headers[key] = Buffer.isBuffer(value) ? value.toString("utf8") : String(value);
      }
      await handler({
        topic,
        partition,
        offset: message.offset,
        key: message.key ? message.key.toString("utf8") : null,
        headers,
        value: message.value ?? Buffer.alloc(0),
      });
    },
  });

  return { disconnect: () => consumer.disconnect() };
}
