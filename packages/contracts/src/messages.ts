import { z } from "zod";

/**
 * Slice 0 carries one message. The rest of the catalogue (DESIGN.md §4.1)
 * arrives with the slice that needs it - a contract with no consumer is a guess.
 */

export const orderItemSchema = z.object({
  sku: z.string().min(1),
  quantity: z.number().int().positive(),
  unitPrice: z.number().int().nonnegative(), // minor units, never floats for money
});

export const orderCreatedSchema = z.object({
  customerId: z.string().uuid(),
  items: z.array(orderItemSchema).min(1),
  totalAmount: z.number().int().nonnegative(),
  currency: z.string().length(3),
  /** Opaque gateway reference. The browser authorised before POST /orders
   *  (ADR-0012), so no card data ever reaches this system. */
  authorizationId: z.string().min(1),
});

export type OrderItem = z.infer<typeof orderItemSchema>;
export type OrderCreated = z.infer<typeof orderCreatedSchema>;

export const MESSAGE_TYPES = { ORDER_CREATED: "OrderCreated" } as const;
