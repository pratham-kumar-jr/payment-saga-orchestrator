import type { Pool } from "pg";
import type { Logger } from "pino";
import { claimBatch, markPublished, lagSeconds, type OutboxRow } from "./outbox.js";

/** Injected rather than imported, so ordering and crash behaviour are testable
 *  without a broker. */
export interface RelayPublisher {
  publish(records: { topic: string; key: string; headers: Record<string, string>; message: unknown }[]): Promise<void>;
}

export interface RelayOptions {
  pool: Pool;
  publisher: RelayPublisher;
  log: Logger;
  intervalMs?: number;
  batchSize?: number;
}

/**
 * The crash window is deliberate: dying after the broker ack but before the
 * UPDATE resends on the next pass. At-least-once and never zero is what the
 * rest of the design assumes; the inbox makes it effectively-once (ADR-0007).
 */
export async function runOnce(options: RelayOptions): Promise<number> {
  const tx = await options.pool.connect();
  try {
    await tx.query("BEGIN");

    const batch: OutboxRow[] = await claimBatch(tx, options.batchSize ?? 100);
    if (batch.length === 0) {
      await tx.query("COMMIT");
      return 0;
    }

    // In id order, acks awaited in order: out-of-order publication breaks
    // per-order ordering with nothing failing loudly.
    await options.publisher.publish(
      batch.map((row) => ({
        topic: row.topic,
        key: row.partition_key,
        headers: row.headers,
        message: row.payload,
      })),
    );

    await markPublished(
      tx,
      batch.map((row) => row.id),
    );
    await tx.query("COMMIT");

    options.log.debug({ published: batch.length }, "outbox batch published");
    return batch.length;
  } catch (err) {
    await tx.query("ROLLBACK");
    throw err;
  } finally {
    tx.release();
  }
}

export function startRelay(options: RelayOptions): { stop: () => Promise<void> } {
  const interval = options.intervalMs ?? 200;
  let stopped = false;
  let timer: NodeJS.Timeout | undefined;

  const tick = async () => {
    if (stopped) return;
    try {
      await runOnce(options);

      const lag = await withClient(options, lagSeconds);
      // Otherwise invisible: writes succeed and nothing downstream happens.
      if (lag > 30) options.log.warn({ outboxLagSeconds: lag }, "outbox relay is falling behind");
    } catch (err) {
      options.log.error({ err }, "outbox relay pass failed, retrying next tick");
    }
    if (!stopped) timer = setTimeout(tick, interval);
  };

  timer = setTimeout(tick, interval);

  return {
    async stop() {
      stopped = true;
      if (timer) clearTimeout(timer);
    },
  };
}

async function withClient<T>(options: RelayOptions, fn: (c: never) => Promise<T>): Promise<T> {
  const client = await options.pool.connect();
  try {
    return await fn(client as never);
  } finally {
    client.release();
  }
}
