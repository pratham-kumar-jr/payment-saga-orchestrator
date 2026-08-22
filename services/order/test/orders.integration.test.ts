import { afterAll, beforeEach, describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import pg from "pg";
import pino from "pino";
import { placeOrder } from "../src/orders.js";
import { runOnce, type RelayPublisher } from "../src/relay.js";

const url = process.env.ORDER_DATABASE_URL;
const run = url ? describe : describe.skip;

const pool = new pg.Pool({ connectionString: url ?? "postgres://invalid" });
const log = pino({ level: "silent" });
const migration = readFileSync(
  fileURLToPath(new URL("../migrations/001_init.sql", import.meta.url)),
  "utf8",
);

const order = () => ({
  customerId: "018f2b7a-0000-7000-8000-000000000001",
  items: [{ sku: "SKU-1", quantity: 1, unitPrice: 100 }],
  currency: "INR",
  authorizationId: "auth_1",
});

/** Records what reached the broker, and can be told to fail. */
function fakePublisher() {
  const sent: { topic: string; key: string; message: any }[] = [];
  let failNext = false;
  const publisher: RelayPublisher = {
    async publish(records) {
      if (failNext) {
        failNext = false;
        throw new Error("broker unavailable");
      }
      sent.push(...(records as any));
    },
  };
  return {
    publisher,
    sent,
    failOnce: () => {
      failNext = true;
    },
  };
}

afterAll(async () => {
  if (url) await pool.end();
});

run("outbox relay", () => {
  beforeEach(async () => {
    await pool.query(
      `DROP TABLE IF EXISTS order_items, orders, outbox, processed_messages CASCADE`,
    );
    await pool.query(migration);
  });

  it("publishes in id order, keyed by orderId", async () => {
    const a = await placeOrder(pool, order());
    const b = await placeOrder(pool, order());
    const c = await placeOrder(pool, order());

    const f = fakePublisher();
    expect(await runOnce({ pool, publisher: f.publisher, log })).toBe(3);

    expect(f.sent.map((s) => s.message.orderId)).toEqual([a.orderId, b.orderId, c.orderId]);
    expect(f.sent.map((s) => s.key)).toEqual([a.orderId, b.orderId, c.orderId]);
    expect(f.sent.every((s) => s.topic === "order.events")).toBe(true);
  });

  it("marks rows published so a second pass sends nothing", async () => {
    await placeOrder(pool, order());
    const f = fakePublisher();

    expect(await runOnce({ pool, publisher: f.publisher, log })).toBe(1);
    expect(await runOnce({ pool, publisher: f.publisher, log })).toBe(0);
    expect(f.sent).toHaveLength(1);
  });

  it("leaves the row unpublished when the broker rejects the batch", async () => {
    await placeOrder(pool, order());
    const f = fakePublisher();
    f.failOnce();

    await expect(runOnce({ pool, publisher: f.publisher, log })).rejects.toThrow(
      "broker unavailable",
    );

    // Nothing sent, nothing marked: the next pass retries cleanly.
    expect(f.sent).toHaveLength(0);
    const { rows } = await pool.query(`SELECT published_at FROM outbox`);
    expect(rows[0].published_at).toBeNull();

    expect(await runOnce({ pool, publisher: f.publisher, log })).toBe(1);
    expect(f.sent).toHaveLength(1);
  });

  it("re-sends a message when it crashes after the ack but before the mark", async () => {
    await placeOrder(pool, order());
    const f = fakePublisher();

    // Publish succeeds, then the process dies before COMMIT. Simulated by
    // publishing and rolling back the same transaction the relay would use.
    const tx = await pool.connect();
    await tx.query("BEGIN");
    const { rows } = await tx.query(
      `SELECT id, topic, partition_key, headers, payload FROM outbox
        WHERE published_at IS NULL ORDER BY id FOR UPDATE SKIP LOCKED`,
    );
    await f.publisher.publish(
      rows.map((r: any) => ({
        topic: r.topic,
        key: r.partition_key,
        headers: r.headers,
        message: r.payload,
      })),
    );
    await tx.query("ROLLBACK");
    tx.release();

    expect(f.sent).toHaveLength(1);
    expect(await runOnce({ pool, publisher: f.publisher, log })).toBe(1);

    // Same message on the broker twice. Expected, and exactly why every
    // consumer deduplicates (ADR-0007).
    expect(f.sent).toHaveLength(2);
    expect(f.sent[0]!.message.messageId).toBe(f.sent[1]!.message.messageId);
  });

  it("does nothing when the outbox is empty", async () => {
    const f = fakePublisher();
    expect(await runOnce({ pool, publisher: f.publisher, log })).toBe(0);
    expect(f.sent).toHaveLength(0);
  });
});
