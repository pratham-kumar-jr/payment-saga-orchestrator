/** A typo in a topic name is otherwise a silently empty topic, not an error. */
export const TOPICS = {
  /** Facts. Many consumer groups. */
  ORDER_EVENTS: "order.events",
  /** Commands. Exactly one consumer group each. */
  ORDER_COMMANDS: "order.commands",
  PAYMENT_COMMANDS: "payment.commands",
  INVENTORY_COMMANDS: "inventory.commands",
  /** One topic, not one per participant, so a saga's replies stay ordered on
   *  a single partition (ADR-0004). */
  SAGA_REPLIES: "saga.replies",
} as const;

export type Topic = (typeof TOPICS)[keyof typeof TOPICS];

/**
 * No retry-tier topics: a tier republishes the same messageId, which the inbox
 * skips whenever the original handler succeeded, so tiers cannot recover a lost
 * reply. The orchestrator's deadline does (DESIGN.md §8.1). The DLQ stays, for
 * messages that cannot be replied to at all.
 */
export const dlqTopic = (topic: Topic) => `${topic}.dlq`;

/** Every topic the init container must create, and every one a service may use. */
export const ALL_TOPICS: readonly string[] = Object.values(TOPICS).flatMap((t) => [
  t,
  dlqTopic(t),
]);

/** Two groups on one topic each get every message (DESIGN.md §9.1). */
export const GROUPS = {
  ORCHESTRATOR: "orchestrator",
  ORDER: "order-service",
  PAYMENT: "payment-service",
  INVENTORY: "inventory-service",
  NOTIFICATION: "notification-service",
} as const;

export type ConsumerGroup = (typeof GROUPS)[keyof typeof GROUPS];
