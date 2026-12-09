import { afterAll, beforeAll, describe } from "vitest";
import type { Pool } from "mysql2/promise";
import { OUTBOX_STATUS_FROM_CODE } from "@eventferry/core";
import { MysqlStore, createMigrationSql } from "@eventferry/mysql";
import { describeStoreConformance } from "./conformance/store-conformance.js";
import { newMariadbPool, newMysqlPool, uniqueName } from "./helpers.js";

describe.each([
  { engine: "MySQL 8", makePool: newMysqlPool },
  { engine: "MariaDB 10.11", makePool: newMariadbPool },
])("MysqlStore against real $engine", ({ makePool }) => {
  let pool: Pool;
  beforeAll(() => {
    pool = makePool();
  });
  afterAll(async () => {
    await pool.end();
  });

  describeStoreConformance({
    async createFixture() {
      const table = uniqueName("outbox");
      const business = `${table}_orders`;
      await pool.query(createMigrationSql(table));
      await pool.query(`CREATE TABLE \`${business}\` (id VARCHAR(64) PRIMARY KEY) ENGINE=InnoDB`);

      return {
        newStore: (opts) => new MysqlStore({ pool, table, ...opts }),
        async writeInTransaction({ businessId, events, outcome, whileOpen }) {
          const store = new MysqlStore({ pool, table });
          const conn = await pool.getConnection();
          try {
            await conn.beginTransaction();
            await conn.query(`INSERT INTO \`${business}\` (id) VALUES (?)`, [businessId]);
            for (const e of events) await store.enqueue(conn, e);
            await whileOpen?.();
            await (outcome === "commit" ? conn.commit() : conn.rollback());
          } catch (err) {
            await conn.rollback();
            throw err;
          } finally {
            conn.release();
          }
        },
        async businessRowExists(id) {
          const [rows] = await pool.query(`SELECT 1 FROM \`${business}\` WHERE id = ?`, [id]);
          return (rows as unknown[]).length === 1;
        },
        async readRow(id) {
          const [rows] = await pool.query(
            `SELECT status, attempts FROM \`${table}\` WHERE id = ?`,
            [id],
          );
          const row = (rows as Array<{ status: number; attempts: number }>)[0];
          return row ? { status: OUTBOX_STATUS_FROM_CODE[row.status]!, attempts: row.attempts } : null;
        },
      };
    },
  });
});
