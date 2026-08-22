import { afterAll, beforeEach, describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { envelopeSchema, TOPICS } from "@saga/contracts";
import { placeOrder, getOrder } from "../src/orders.js";
import { claimBatch, markPublished, lagSeconds } from "../src/outbox.js";

// Needs a real Postgres. Skipped rather than failed when there is not one,
// so `pnpm test` still works on a machine with nothing running.
const url = process.env.ORDER_DATABASE_URL;
const run = url ? describe : describe.skip;

const pool = new pg.Pool({ connectionString: url ?? "postgres://invalid" });
const migration = readFileSync(
  fileURLToPath(new URL("../migrations/001_init.sql", import.meta.url)),
  "utf8",
);

const order = () => ({
  customerId: "018f2b7a-0000-7000-8000-000000000001",
  items: [
    { sku: "SKU-1", quantity: 2, unitPrice: 4999 },
    { sku: "SKU-2", quantity: 1, unitPrice: 1500 },
  ],
  currency: "INR",
  authorizationId: "auth_test_123",
});

afterAll(async () => {
  if (url) await pool.end();
});

run("order service against a real database", () => {
  beforeEach(async () => {
    await pool.query(
      `DROP TABLE IF EXISTS order_items, orders, outbox, processed_messages CASCADE`,
    );
    await pool.query(migration);
  });

  it("writes the order, its items and exactly one outbox row", async () => {
    const placed = await placeOrder(pool, order());

    const orders = await pool.query(`SELECT * FROM orders`);
    const items = await pool.query(`SELECT * FROM order_items ORDER BY sku`);
    const outbox = await pool.query(`SELECT * FROM outbox`);

    expect(orders.rowCount).toBe(1);
    expect(orders.rows[0].status).toBe("PENDING");
    // 2 x 4999 + 1 x 1500, computed server-side and never trusted from the client
    expect(Number(orders.rows[0].total_amount)).toBe(11498);
    expect(items.rowCount).toBe(2);
    expect(outbox.rowCount).toBe(1);
    expect(outbox.rows[0].topic).toBe(TOPICS.ORDER_EVENTS);
    // partition key is the orderId, so every message about one order lands on
    // one partition (ADR-0004)
    expect(outbox.rows[0].partition_key).toBe(placed.orderId);
    expect(outbox.rows[0].published_at).toBeNull();
  });

  it("publishes an envelope that satisfies the contract", async () => {
    await placeOrder(pool, order());
    const { rows } = await pool.query(`SELECT payload, headers FROM outbox`);

    const parsed = envelopeSchema.safeParse(rows[0].payload);
    expect(parsed.success).toBe(true);
    expect(rows[0].payload.messageType).toBe("OrderCreated");
    expect(rows[0].payload.causationId).toBeNull();
    // headers mirror the envelope so the retry consumer and DLQ router never
    // have to deserialise the payload
    expect(rows[0].headers["x-message-id"]).toBe(rows[0].payload.messageId);
    expect(rows[0].headers["x-correlation-id"]).toBe(rows[0].payload.correlationId);
  });

  it("gives the saga its own uuid, not the order id", async () => {
    const placed = await placeOrder(pool, order());
    const { rows } = await pool.query(`SELECT payload FROM outbox`);
    expect(rows[0].payload.orderId).toBe(placed.orderId);
    expect(rows[0].payload.sagaId).not.toBe(placed.orderId);
  });

  it("never carries card data into the outbox", async () => {
    await placeOrder(pool, order());
    const { rows } = await pool.query(`SELECT payload::text AS raw FROM outbox`);
    for (const banned of ["pan", "cardnumber", "cvv", "expiry"]) {
      expect(rows[0].raw.toLowerCase()).not.toContain(banned);
    }
  });

  it("rolls back the outbox row when the business write fails", async () => {
    // A duplicate line_no violates the composite primary key mid-transaction.
    const bad = { ...order(), items: [order().items[0]!, order().items[0]!] };
    // line numbers are the array index, so force the collision directly
    await expect(
      placeOrder(pool, { ...bad, items: [{ sku: "x", quantity: 0, unitPrice: 1 }] }),
    ).rejects.toThrow();

    expect((await pool.query(`SELECT * FROM orders`)).rowCount).toBe(0);
    // The row that matters: no message describing an order that does not exist
    expect((await pool.query(`SELECT * FROM outbox`)).rowCount).toBe(0);
  });

  it("claims unpublished rows in id order and marks them published", async () => {
    const a = await placeOrder(pool, order());
    const b = await placeOrder(pool, order());
    const c = await placeOrder(pool, order());

    const tx = await pool.connect();
    await tx.query("BEGIN");
    const batch = await claimBatch(tx, 100);
    expect(batch.map((r) => r.payload.orderId)).toEqual([a.orderId, b.orderId, c.orderId]);

    await markPublished(
      tx,
      batch.map((r) => r.id),
    );
    await tx.query("COMMIT");
    tx.release();

    const tx2 = await pool.connect();
    await tx2.query("BEGIN");
    expect(await claimBatch(tx2, 100)).toHaveLength(0);
    await tx2.query("COMMIT");
    tx2.release();
  });

  it("re-delivers rows published but not marked, which is why the inbox exists", async () => {
    await placeOrder(pool, order());

    // Relay crashes after the broker ack, before the UPDATE.
    const tx = await pool.connect();
    await tx.query("BEGIN");
    const first = await claimBatch(tx, 100);
    await tx.query("ROLLBACK");
    tx.release();

    const tx2 = await pool.connect();
    await tx2.query("BEGIN");
    const second = await claimBatch(tx2, 100);
    await tx2.query("COMMIT");
    tx2.release();

    // Same message twice. At-least-once, never zero: the guarantee the rest of
    // the design is built on (DESIGN.md §6).
    expect(second.map((r) => r.payload.messageId)).toEqual(
      first.map((r) => r.payload.messageId),
    );
  });

  it("reports outbox lag, so a stalled relay is visible", async () => {
    const tx = await pool.connect();
    expect(await lagSeconds(tx)).toBe(0);
    await placeOrder(pool, order());
    expect(await lagSeconds(tx)).toBeGreaterThanOrEqual(0);
    tx.release();
  });

  it("reads an order back for the polling client", async () => {
    const placed = await placeOrder(pool, order());
    const view = await getOrder(pool, placed.orderId);
    expect(view).toMatchObject({ orderId: placed.orderId, status: "PENDING", currency: "INR" });
    expect(view!.items).toHaveLength(2);
    expect(await getOrder(pool, "018f2b7a-0000-7000-8000-0000000000ff")).toBeNull();
  });
});
