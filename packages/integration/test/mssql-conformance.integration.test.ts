import { afterAll, beforeAll, describe } from "vitest";
import * as mssql from "mssql";
import { OUTBOX_STATUS_FROM_CODE } from "@eventferry/core";
import { MssqlStore, createMigrationSql } from "@eventferry/mssql";
import { describeStoreConformance } from "./conformance/store-conformance.js";
import { newMssqlPool, uniqueName } from "./helpers.js";

describe("MssqlStore against real SQL Server 2022", () => {
  let pool: mssql.ConnectionPool;
  beforeAll(async () => {
    pool = await newMssqlPool();
  });
  afterAll(async () => {
    await pool.close();
  });

  describeStoreConformance({
    async createFixture() {
      const table = uniqueName("outbox");
      const business = `${table}_orders`;
      // Multi-statement migration: batch(), not query().
      await pool.request().batch(createMigrationSql(table));
      await pool.request().batch(`CREATE TABLE [dbo].[${business}] (id NVARCHAR(64) NOT NULL PRIMARY KEY)`);

      return {
        newStore: (opts) => new MssqlStore({ pool, table, ...opts }),
        async writeInTransaction({ businessId, events, outcome, whileOpen }) {
          const store = new MssqlStore({ pool, table });
          const tx = new mssql.Transaction(pool);
          await tx.begin();
          try {
            await new mssql.Request(tx)
              .input("id", mssql.NVarChar(64), businessId)
              .query(`INSERT INTO [dbo].[${business}] (id) VALUES (@id)`);
            for (const e of events) await store.enqueue(tx, e);
            await whileOpen?.();
            await (outcome === "commit" ? tx.commit() : tx.rollback());
          } catch (err) {
            try {
              await tx.rollback();
            } catch {
              // Already aborted by the server (XACT_ABORT); the original error is what matters.
            }
            throw err;
          }
        },
        async businessRowExists(id) {
          const res = await pool
            .request()
            .input("id", mssql.NVarChar(64), id)
            .query(`SELECT 1 AS hit FROM [dbo].[${business}] WHERE id = @id`);
          return res.recordset.length === 1;
        },
        async readRow(id) {
          const res = await pool
            .request()
            .input("id", mssql.BigInt, id)
            .query(`SELECT status, attempts FROM [dbo].[${table}] WHERE id = @id`);
          const row = (res.recordset as Array<{ status: number; attempts: number }>)[0];
          return row ? { status: OUTBOX_STATUS_FROM_CODE[row.status]!, attempts: row.attempts } : null;
        },
      };
    },
  });
});
