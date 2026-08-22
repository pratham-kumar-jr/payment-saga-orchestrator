import { describe, expect, it } from "vitest";
import { z } from "zod";
import { uuidv7 } from "../src/uuid.js";
import { buildEnvelope, parseMessage, toHeaders, HEADERS } from "../src/envelope.js";
import { orderCreatedSchema, MESSAGE_TYPES } from "../src/messages.js";
import { ALL_TOPICS, TOPICS, dlqTopic } from "../src/topics.js";

const sample = () => ({
  customerId: uuidv7(),
  items: [{ sku: "SKU-1", quantity: 2, unitPrice: 4999 }],
  totalAmount: 9998,
  currency: "INR",
  authorizationId: "auth_abc123",
});

const envelope = () =>
  buildEnvelope({
    messageType: MESSAGE_TYPES.ORDER_CREATED,
    sagaId: uuidv7(),
    orderId: uuidv7(),
    correlationId: uuidv7(),
    source: "order-service",
    payload: sample(),
  });

describe("uuidv7", () => {
  it("is a valid v7 uuid", () => {
    expect(uuidv7()).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
    );
  });

  it("sorts lexically by creation time", () => {
    const early = uuidv7(1_700_000_000_000);
    const late = uuidv7(1_800_000_000_000);
    expect(early < late).toBe(true);
  });

  it("does not collide within the same millisecond", () => {
    const now = Date.now();
    const ids = new Set(Array.from({ length: 2000 }, () => uuidv7(now)));
    expect(ids.size).toBe(2000);
  });
});

describe("topics", () => {
  it("names 10 topics, which the init container creates as 20 partitions", () => {
    // 5 topics x (1 main + 1 dlq). No retry tiers: the orchestrator's deadline
    // is the only retry, so nothing is ever parked (DESIGN.md 8.1).
    expect(ALL_TOPICS).toHaveLength(10);
    expect(new Set(ALL_TOPICS).size).toBe(ALL_TOPICS.length);
  });

  it("has no retry-tier topic, only a dlq per topic", () => {
    expect(ALL_TOPICS.filter((t) => t.includes(".retry."))).toHaveLength(0);
    expect(dlqTopic(TOPICS.PAYMENT_COMMANDS)).toBe("payment.commands.dlq");
  });
});

describe("envelope", () => {
  it("round-trips through JSON", () => {
    const e = envelope();
    const parsed = parseMessage(JSON.stringify(e), orderCreatedSchema);
    expect(parsed.ok).toBe(true);
    if (parsed.ok) expect(parsed.message).toEqual(e);
  });

  it("gives a root message a null causationId and a child the parent's id", () => {
    const root = envelope();
    expect(root.causationId).toBeNull();

    const child = buildEnvelope({
      messageType: "ReserveInventory",
      sagaId: root.sagaId,
      orderId: root.orderId,
      correlationId: root.correlationId,
      causedBy: root,
      source: "orchestrator",
      payload: {},
    });
    expect(child.causationId).toBe(root.messageId);
    expect(child.correlationId).toBe(root.correlationId);
    expect(child.messageId).not.toBe(root.messageId);
  });

  it("mirrors the routing fields into headers", () => {
    const e = envelope();
    const h = toHeaders(e);
    expect(h[HEADERS.MESSAGE_ID]).toBe(e.messageId);
    expect(h[HEADERS.SAGA_ID]).toBe(e.sagaId);
    expect(h[HEADERS.CORRELATION_ID]).toBe(e.correlationId);
  });

  it("classifies malformed JSON as poison rather than throwing", () => {
    const r = parseMessage("{not json", orderCreatedSchema);
    expect(r).toMatchObject({ ok: false, reason: "poison" });
  });

  it("classifies a bad envelope as poison", () => {
    const r = parseMessage(JSON.stringify({ messageId: "not-a-uuid" }), orderCreatedSchema);
    expect(r).toMatchObject({ ok: false, reason: "poison" });
  });

  it("classifies a bad payload as poison", () => {
    const e = { ...envelope(), payload: { customerId: "nope" } };
    const r = parseMessage(JSON.stringify(e), orderCreatedSchema);
    expect(r).toMatchObject({ ok: false, reason: "poison" });
  });

  it("rejects an order with no items", () => {
    const e = { ...envelope(), payload: { ...sample(), items: [] } };
    expect(parseMessage(JSON.stringify(e), orderCreatedSchema).ok).toBe(false);
  });

  it("carries no card data anywhere in the contract", () => {
    const shape = JSON.stringify(z.toJSONSchema?.(orderCreatedSchema) ?? orderCreatedSchema.shape);
    for (const banned of ["pan", "cardNumber", "cvv", "expiry"]) {
      expect(shape.toLowerCase()).not.toContain(banned.toLowerCase());
    }
  });
});
