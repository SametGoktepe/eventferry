import { afterAll, beforeAll, describe } from "vitest";
import type { Pool } from "pg";
import { OUTBOX_STATUS_FROM_CODE } from "@eventferry/core";
import { PostgresStore, createMigrationSql } from "@eventferry/postgres";
import { describeStoreConformance } from "./conformance/store-conformance.js";
import { newPool, uniqueName } from "./helpers.js";

describe("PostgresStore against real Postgres", () => {
  let pool: Pool;
  beforeAll(() => {
    pool = newPool();
  });
  afterAll(async () => {
    await pool.end();
  });

  describeStoreConformance({
    async createFixture() {
      const table = uniqueName("outbox");
      const business = `${table}_orders`;
      await pool.query(createMigrationSql(table));
      await pool.query(`CREATE TABLE ${business} (id text PRIMARY KEY)`);

      return {
        newStore: (opts) => new PostgresStore({ pool, table, ...opts }),
        async writeInTransaction({ businessId, events, outcome, whileOpen }) {
          const store = new PostgresStore({ pool, table });
          const client = await pool.connect();
          try {
            await client.query("BEGIN");
            await client.query(`INSERT INTO ${business} (id) VALUES ($1)`, [businessId]);
            for (const e of events) await store.enqueue(client, e);
            await whileOpen?.();
            await client.query(outcome === "commit" ? "COMMIT" : "ROLLBACK");
          } catch (err) {
            await client.query("ROLLBACK");
            throw err;
          } finally {
            client.release();
          }
        },
        async businessRowExists(id) {
          const res = await pool.query(`SELECT 1 FROM ${business} WHERE id = $1`, [id]);
          return res.rowCount === 1;
        },
        async readRow(id) {
          const res = await pool.query<{ status: number; attempts: number }>(
            `SELECT status, attempts FROM ${table} WHERE id = $1`,
            [id],
          );
          const row = res.rows[0];
          return row ? { status: OUTBOX_STATUS_FROM_CODE[row.status]!, attempts: row.attempts } : null;
        },
      };
    },
  });
});
