import type { Pool } from "pg";
import {
  buildEnvelope,
  MESSAGE_TYPES,
  type OrderCreated,
  TOPICS,
  uuidv7,
} from "@saga/contracts";
import { enqueue } from "./outbox.js";

export interface PlaceOrderInput {
  customerId: string;
  items: { sku: string; quantity: number; unitPrice: number }[];
  currency: string;
  /** Obtained by the browser from the gateway before this call (ADR-0012). */
  authorizationId: string;
}

export interface PlacedOrder {
  orderId: string;
  status: "PENDING";
  correlationId: string;
}

const SOURCE = "order-service";

/**
 * Place an order.
 *
 * One transaction, two writes: the order rows and the outbox row. The HTTP
 * response returns as soon as that commits, which is what `201` means here -
 * durably accepted, not succeeded. The saga runs afterwards and the client
 * polls GET /orders/:id for the outcome (ADR-0012).
 */
export async function placeOrder(pool: Pool, input: PlaceOrderInput): Promise<PlacedOrder> {
  const orderId = uuidv7();
  // Constant for the whole saga, across all five services. The join key that
  // makes `docker compose logs | grep <id>` give the complete story.
  const correlationId = uuidv7();

  const totalAmount = input.items.reduce((sum, i) => sum + i.quantity * i.unitPrice, 0);

  const payload: OrderCreated = {
    customerId: input.customerId,
    items: input.items,
    totalAmount,
    currency: input.currency,
    authorizationId: input.authorizationId,
  };

  // sagaId is its own uuid, not the orderId. The orchestrator owns saga
  // identity; a unique index on sagas.order_id enforces one saga per order
  // rather than the identifier assuming it (DESIGN.md §5).
  const message = buildEnvelope({
    messageType: MESSAGE_TYPES.ORDER_CREATED,
    sagaId: uuidv7(),
    orderId,
    correlationId,
    source: SOURCE,
    payload,
  });

  const tx = await pool.connect();
  try {
    await tx.query("BEGIN");

    await tx.query(
      `INSERT INTO orders (order_id, customer_id, status, total_amount, currency, authorization_id)
       VALUES ($1, $2, 'PENDING', $3, $4, $5)`,
      [orderId, input.customerId, totalAmount, input.currency, input.authorizationId],
    );

    for (const item of input.items) {
      await tx.query(
        `INSERT INTO order_items (order_id, sku, quantity, unit_price)
         VALUES ($1, $2, $3, $4)`,
        [orderId, item.sku, item.quantity, item.unitPrice],
      );
    }

    // Partition key is orderId, which is what gives per-order ordering.
    await enqueue(tx, TOPICS.ORDER_EVENTS, orderId, message);

    await tx.query("COMMIT");
  } catch (err) {
    await tx.query("ROLLBACK");
    throw err;
  } finally {
    tx.release();
  }

  return { orderId, status: "PENDING", correlationId };
}

export interface OrderView {
  orderId: string;
  status: string;
  totalAmount: number;
  currency: string;
  cancelReason: string | null;
  createdAt: string;
  items: { sku: string; quantity: number; unitPrice: number }[];
}

export async function getOrder(pool: Pool, orderId: string): Promise<OrderView | null> {
  const { rows } = await pool.query(
    `SELECT o.order_id, o.status, o.total_amount, o.currency, o.cancel_reason, o.created_at,
            COALESCE(
              json_agg(
                json_build_object('sku', i.sku, 'quantity', i.quantity, 'unitPrice', i.unit_price)
                ORDER BY i.sku
              ) FILTER (WHERE i.order_id IS NOT NULL),
              '[]'
            ) AS items
       FROM orders o
       LEFT JOIN order_items i ON i.order_id = o.order_id
      WHERE o.order_id = $1 AND o.deleted_at IS NULL
      GROUP BY o.order_id`,
    [orderId],
  );

  const row = rows[0];
  if (!row) return null;

  return {
    orderId: row.order_id,
    status: row.status,
    totalAmount: Number(row.total_amount),
    currency: row.currency,
    cancelReason: row.cancel_reason,
    createdAt: new Date(row.created_at).toISOString(),
    items: row.items,
  };
}

/**
 * Soft delete. Only a terminal order can be removed: a live saga still holds
 * commands addressed to this row, and hiding it mid-flight would leave
 * ConfirmOrder with nothing to confirm.
 */
export async function softDeleteOrder(pool: Pool, orderId: string): Promise<boolean> {
  const { rowCount } = await pool.query(
    `UPDATE orders SET deleted_at = now(), updated_at = now()
      WHERE order_id = $1
        AND deleted_at IS NULL
        AND status IN ('CONFIRMED', 'CANCELLED')`,
    [orderId],
  );
  return rowCount === 1;
}
