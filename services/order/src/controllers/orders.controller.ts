import type { FastifyReply, FastifyRequest } from "fastify";
import type { Pool } from "pg";
import { z } from "zod";
import { getOrder, placeOrder } from "../orders.js";
import type { Log } from "../logger.js";

const placeOrderBody = z.object({
  customerId: z.string().uuid(),
  items: z
    .array(
      z.object({
        sku: z.string().min(1),
        quantity: z.number().int().positive(),
        unitPrice: z.number().int().nonnegative(),
      }),
    )
    .min(1)
    // order_items is keyed by sku, so a repeated sku would hit the primary key
    // as a 500. Reject it here as a 400 instead.
    .refine((items) => new Set(items.map((item) => item.sku)).size === items.length, {
      message: "duplicate sku: merge the quantities into one line",
    }),
  currency: z.string().length(3),
  // The browser authorised with the gateway before this call. This system never
  // sees a card number (ADR-0012).
  authorizationId: z.string().min(1),
});

export class OrdersController {
  constructor(
    private readonly pool: Pool,
    private readonly log: Log,
  ) {}

  // Arrow properties, not methods: Fastify receives the bare reference, so a
  // prototype method would lose `this`.
  place = async (req: FastifyRequest, reply: FastifyReply) => {
    const parsed = placeOrderBody.safeParse(req.body);
    if (!parsed.success) {
      return reply.code(400).send({ error: "invalid request", detail: parsed.error.flatten() });
    }

    const order = await placeOrder(this.pool, parsed.data);
    this.log.info({ orderId: order.orderId, correlationId: order.correlationId }, "order accepted");

    // 201 means durably accepted, not succeeded. The saga runs afterwards; the
    // client polls GET /orders/:id for the outcome.
    return reply.code(201).send(order);
  };

  getById = async (req: FastifyRequest<{ Params: { id: string } }>, reply: FastifyReply) => {
    const order = await getOrder(this.pool, req.params.id);
    if (!order) return reply.code(404).send({ error: "not found" });
    return order;
  };
}
