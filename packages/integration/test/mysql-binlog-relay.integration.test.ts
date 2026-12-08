import { afterAll, beforeAll, describe, expect, it } from "vitest";
import mysql, { type Pool } from "mysql2/promise";
import {
  MysqlBinlogRelay,
  MysqlStore,
  createMigrationSql,
  type BinlogReplicationConfig,
} from "@eventferry/mysql";
import { KafkaPublisher } from "@eventferry/kafka";
import {
  brokers,
  collectMessages,
  createTopic,
  mysqlInfo,
  newMysqlPool,
  uniqueName,
} from "./helpers.js";

describe("MysqlBinlogRelay against real MySQL 8 + Redpanda", () => {
  let pool: Pool;
  beforeAll(() => {
    pool = newMysqlPool();
  });
  afterAll(async () => {
    await pool.end();
  });

  async function setupStream(binlog: Partial<BinlogReplicationConfig> = {}) {
    const table = uniqueName("outbox");
    const topic = uniqueName("orders");
    await pool.query(createMigrationSql(table));
    await createTopic(topic);

    const info = mysqlInfo();
    const store = new MysqlStore({ pool, table, claimFailedOnly: true });
    const relay = new MysqlBinlogRelay({
      store,
      publisher: new KafkaPublisher({ brokers: brokers(), idempotent: true }),
      binlog: {
        host: info.host,
        port: info.port,
        user: info.user,
        password: info.password,
        database: info.database,
        table,
        // Unique serverId per test so concurrent or sequential readers don't
        // collide on MySQL's replica-id check.
        serverId: 900_000 + Math.floor(Math.random() * 90_000),
        // Plain TCP to the throwaway container: since mysql2 3.23.1 a
        // caching_sha2_password login needs this (see the cold-user tests).
        allowPublicKeyRetrieval: true,
        ...binlog,
      },
      failedPollIntervalMs: 500,
    });
    return { topic, table, store, relay };
  }

  async function enqueue(
    table: string,
    aggregateId: string,
    payload: unknown,
  ): Promise<void> {
    const store = new MysqlStore({ pool, table });
    const conn = await pool.getConnection();
    try {
      await conn.beginTransaction();
      await store.enqueue(conn, {
        topic: "ignored-here",
        aggregateType: "order",
        aggregateId,
        payload,
      });
      await conn.commit();
    } finally {
      conn.release();
    }
  }

  it("streams a committed insert from the binlog to the broker", async () => {
    const { topic, table, relay } = await setupStream();
    await relay.start();
    // Give zongji a moment to subscribe before we commit the row, otherwise the
    // INSERT lands in the binlog before the reader is positioned.
    await new Promise((r) => setTimeout(r, 500));
    try {
      // Re-enqueue with the actual topic so the published message goes to `topic`.
      const store = new MysqlStore({ pool, table });
      const conn = await pool.getConnection();
      try {
        await conn.beginTransaction();
        await store.enqueue(conn, {
          topic,
          aggregateType: "order",
          aggregateId: "agg-1",
          payload: { orderId: "agg-1", total: 42 },
        });
        await conn.commit();
      } finally {
        conn.release();
      }

      const msgs = await collectMessages(topic, 1);
      expect(JSON.parse(msgs[0]!.value.toString("utf8"))).toEqual({
        orderId: "agg-1",
        total: 42,
      });
      expect(msgs[0]!.key).toBe("agg-1");
    } finally {
      await relay.stop();
    }
  });

  it("delivers multiple inserts in commit order", async () => {
    const { topic, table, relay } = await setupStream();
    await relay.start();
    await new Promise((r) => setTimeout(r, 500));
    try {
      const store = new MysqlStore({ pool, table });
      for (const [i, agg] of ["a1", "a2", "a3"].entries()) {
        const conn = await pool.getConnection();
        try {
          await conn.beginTransaction();
          await store.enqueue(conn, {
            topic,
            aggregateType: "order",
            aggregateId: agg,
            payload: { n: i + 1 },
          });
          await conn.commit();
        } finally {
          conn.release();
        }
      }

      const msgs = await collectMessages(topic, 3);
      const payloads = msgs.map(
        (m) => JSON.parse(m.value.toString("utf8")) as { n: number },
      );
      expect(payloads.map((p) => p.n)).toEqual([1, 2, 3]);
    } finally {
      await relay.stop();
    }
  });

  // A user that has never logged in has no cached credential on the server, so
  // caching_sha2_password must do the full exchange (RSA key or TLS). The
  // shared pool's user is already cached, which would hide a missing opt-in.
  async function createColdUser(): Promise<{ user: string; password: string }> {
    const user = uniqueName("cold");
    const password = "cold-pass";
    const { host, port, database } = mysqlInfo();
    const root = await mysql.createConnection({
      host,
      port,
      user: "root",
      password: process.env.MYSQL_ROOT_PASSWORD,
      allowPublicKeyRetrieval: true,
    });
    try {
      await root.query(
        `CREATE USER '${user}'@'%' IDENTIFIED WITH caching_sha2_password BY '${password}'`,
      );
      await root.query(
        `GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '${user}'@'%'`,
      );
      await root.query(`GRANT SELECT ON \`${database}\`.* TO '${user}'@'%'`);
    } finally {
      await root.end();
    }
    return { user, password };
  }

  it("refuses a cold caching_sha2_password user on plain TCP unless allowPublicKeyRetrieval is set", async () => {
    const cold = await createColdUser();
    const denied = await setupStream({ ...cold, allowPublicKeyRetrieval: false });
    try {
      await expect(denied.relay.start()).rejects.toMatchObject({
        code: "PUBLIC_KEY_RETRIEVAL_NOT_ALLOWED",
      });
    } finally {
      await denied.relay.stop();
    }

    // The refused login cached nothing, so this is still the full RSA exchange.
    const allowed = await setupStream({ ...cold, allowPublicKeyRetrieval: true });
    try {
      await allowed.relay.start();
    } finally {
      await allowed.relay.stop();
    }
  });

  it("connects a cold caching_sha2_password user over TLS without key retrieval", async () => {
    const cold = await createColdUser();
    const { relay } = await setupStream({
      ...cold,
      allowPublicKeyRetrieval: false,
      // Verified against the container's own CA (no host-name check by default).
      ssl: { ca: process.env.MYSQL_CA_PEM },
    });
    try {
      await relay.start();
    } finally {
      await relay.stop();
    }
  });

  // A second reader with the same replica server-id makes MySQL drop the first,
  // so this only passes if each relay's serverId reaches zongji.
  it("runs two relays with different serverIds at once", async () => {
    const a = await setupStream();
    const b = await setupStream();
    await a.relay.start();
    await b.relay.start();
    await new Promise((r) => setTimeout(r, 1000));
    try {
      for (const { topic, table } of [a, b]) {
        const store = new MysqlStore({ pool, table });
        const conn = await pool.getConnection();
        try {
          await conn.beginTransaction();
          await store.enqueue(conn, {
            topic,
            aggregateType: "order",
            aggregateId: table,
            payload: { table },
          });
          await conn.commit();
        } finally {
          conn.release();
        }
      }

      const [msgsA, msgsB] = await Promise.all([
        collectMessages(a.topic, 1),
        collectMessages(b.topic, 1),
      ]);
      expect(msgsA[0]!.key).toBe(a.table);
      expect(msgsB[0]!.key).toBe(b.table);
    } finally {
      await Promise.all([a.relay.stop(), b.relay.stop()]);
    }
  });

  // Note: failed-publish recovery is exercised by the postgres streaming-relay
  // suite; the recovery code lives in core and is shared, so it doesn't need a
  // MySQL-specific test. Add one if the binlog path ever diverges.
});
