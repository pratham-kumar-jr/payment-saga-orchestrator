import type { PoolClient } from "pg";
import { type Envelope, toHeaders } from "@saga/contracts";

/**
 * Enqueue inside the caller's transaction, so the business rows and this row
 * commit together or not at all. No ordering of "write the database" then
 * "publish to Kafka" survives a crash between them (DESIGN.md §6).
 */
export async function enqueue(
  tx: PoolClient,
  topic: string,
  partitionKey: string,
  message: Envelope,
): Promise<void> {
  await tx.query(
    `INSERT INTO outbox (topic, partition_key, headers, payload)
     VALUES ($1, $2, $3, $4)`,
    [topic, partitionKey, JSON.stringify(toHeaders(message)), JSON.stringify(message)],
  );
}

export interface OutboxRow {
  id: string;
  topic: string;
  partition_key: string;
  headers: Record<string, string>;
  payload: Envelope;
}

/**
 * SKIP LOCKED lets a second relay run without double-publishing. Ordering then
 * holds only per batch, which is fine because the orchestrator serialises per
 * order anyway.
 */
export async function claimBatch(tx: PoolClient, limit: number): Promise<OutboxRow[]> {
  const { rows } = await tx.query<OutboxRow>(
    `SELECT id, topic, partition_key, headers, payload
       FROM outbox
      WHERE published_at IS NULL
      ORDER BY id
        FOR UPDATE SKIP LOCKED
      LIMIT $1`,
    [limit],
  );
  return rows;
}

export async function markPublished(tx: PoolClient, ids: string[]): Promise<void> {
  if (ids.length === 0) return;
  await tx.query(`UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])`, [ids]);
}

/** A stalled relay is otherwise invisible: writes succeed, the database looks
 *  healthy, and nothing downstream happens. */
export async function lagSeconds(tx: PoolClient): Promise<number> {
  const { rows } = await tx.query<{ lag: string | null }>(
    `SELECT EXTRACT(EPOCH FROM (now() - MIN(created_at)))::text AS lag
       FROM outbox WHERE published_at IS NULL`,
  );
  return Number(rows[0]?.lag ?? 0);
}
