import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Pool } from "pg";
import { PostgresStore, createMigrationSql } from "@eventferry/postgres";
import { newPool, uniqueName } from "./helpers.js";

describe("PostgresStore against real Postgres", () => {
  let pool: Pool;
  beforeAll(() => {
    pool = newPool();
  });
  afterAll(async () => {
    await pool.end();
  });

  async function freshTable(): Promise<string> {
    const table = uniqueName("outbox");
    await pool.query(createMigrationSql(table));
    return table;
  }

  async function enqueue(
    table: string,
    aggregateId: string,
    payload: unknown,
  ): Promise<void> {
    const store = new PostgresStore({ pool, table });
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await store.enqueue(client, {
        topic: "orders.created",
        aggregateType: "order",
        aggregateId,
        payload,
      });
      await client.query("COMMIT");
    } finally {
      client.release();
    }
  }

  // Enqueue/claim, rollback and head-of-aggregate ordering are covered by
  // the shared conformance kit (postgres-conformance.integration.test.ts).

  it("reclaims a row stuck in processing past the claim timeout (reaper)", async () => {
    const table = await freshTable();
    await enqueue(table, "a1", { x: 1 });
    const store = new PostgresStore({ pool, table });

    const claimed = await store.claimBatch(10);
    expect(claimed).toHaveLength(1);
    // Simulate the owning relay having died an hour ago.
    await pool.query(
      `UPDATE ${table} SET claimed_at = now() - interval '1 hour' WHERE id = $1`,
      [claimed[0]!.id],
    );

    const reclaimed = await store.claimBatch(10); // default 60s timeout
    expect(reclaimed.map((r) => r.id)).toEqual([claimed[0]!.id]);
  });

  it("claimFailedOnly claims failed rows but never pending ones", async () => {
    const table = await freshTable();
    await enqueue(table, "pending-agg", { p: true });
    await enqueue(table, "failed-agg", { f: true });
    // Demote the second row to failed(3), due now.
    await pool.query(
      `UPDATE ${table} SET status = 3, next_retry_at = NULL WHERE aggregate_id = 'failed-agg'`,
    );

    const failedOnly = new PostgresStore({ pool, table, claimFailedOnly: true });
    const claimed = await failedOnly.claimBatch(10);

    expect(claimed).toHaveLength(1);
    expect(claimed[0]?.payload).toEqual({ f: true });
  });
});
