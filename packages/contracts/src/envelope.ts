import { z } from "zod";
import { uuidv7 } from "./uuid.js";

/**
 * One envelope for every message on every topic. No message carries card data:
 * a PAN here would drag every broker disk and log aggregator into PCI scope
 * (ADR-0012).
 */
export const envelopeSchema = z.object({
  /** What the inbox dedupes on. */
  messageId: z.string().uuid(),
  messageType: z.string().min(1),
  schemaVersion: z.number().int().positive(),

  /** Partition key on saga.replies. Its own uuid, not the orderId. */
  sagaId: z.string().uuid(),
  /** Partition key on the order topics. */
  orderId: z.string().uuid(),

  correlationId: z.string().uuid(),
  /** messageId of the message that caused this one. */
  causationId: z.string().uuid().nullable(),

  /** Producer clock. For humans reading logs, never for logic. */
  occurredAt: z.string().datetime(),
  source: z.string().min(1),

  payload: z.unknown(),
});

export type Envelope<T = unknown> = Omit<z.infer<typeof envelopeSchema>, "payload"> & {
  payload: T;
};

/** Mirrored onto Kafka headers so a consumer can route without deserialising. */
export const HEADERS = {
  MESSAGE_ID: "x-message-id",
  MESSAGE_TYPE: "x-message-type",
  SCHEMA_VERSION: "x-schema-version",
  SAGA_ID: "x-saga-id",
  CORRELATION_ID: "x-correlation-id",
} as const;

export function toHeaders(envelope: Envelope): Record<string, string> {
  return {
    [HEADERS.MESSAGE_ID]: envelope.messageId,
    [HEADERS.MESSAGE_TYPE]: envelope.messageType,
    [HEADERS.SCHEMA_VERSION]: String(envelope.schemaVersion),
    [HEADERS.SAGA_ID]: envelope.sagaId,
    [HEADERS.CORRELATION_ID]: envelope.correlationId,
  };
}

export interface NewMessage<T> {
  messageType: string;
  sagaId: string;
  orderId: string;
  correlationId: string;
  causedBy?: Envelope | null;
  source: string;
  payload: T;
  schemaVersion?: number;
}

export function buildEnvelope<T>(m: NewMessage<T>): Envelope<T> {
  return {
    messageId: uuidv7(),
    messageType: m.messageType,
    schemaVersion: m.schemaVersion ?? 1,
    sagaId: m.sagaId,
    orderId: m.orderId,
    correlationId: m.correlationId,
    causationId: m.causedBy?.messageId ?? null,
    occurredAt: new Date().toISOString(),
    source: m.source,
    payload: m.payload,
  };
}

export type ParseResult<T> =
  | { ok: true; message: Envelope<T> }
  | { ok: false; reason: "poison"; error: string };

/**
 * Returns a result rather than throwing, so a malformed message is routed to the
 * DLQ instead of failing halfway through a handler with half the work done.
 */
export function parseMessage<T>(
  raw: Buffer | string,
  payloadSchema: z.ZodType<T>,
): ParseResult<T> {
  let json: unknown;
  try {
    json = JSON.parse(typeof raw === "string" ? raw : raw.toString("utf8"));
  } catch (err) {
    return { ok: false, reason: "poison", error: `invalid JSON: ${(err as Error).message}` };
  }

  const parsedEnvelope = envelopeSchema.safeParse(json);
  if (!parsedEnvelope.success) {
    return { ok: false, reason: "poison", error: `envelope: ${parsedEnvelope.error.message}` };
  }

  const payload = payloadSchema.safeParse(parsedEnvelope.data.payload);
  if (!payload.success) {
    return { ok: false, reason: "poison", error: `payload: ${payload.error.message}` };
  }

  return { ok: true, message: { ...parsedEnvelope.data, payload: payload.data } };
}
