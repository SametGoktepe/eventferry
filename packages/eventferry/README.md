# eventferry

[![npm](https://img.shields.io/npm/v/eventferry.svg)](https://www.npmjs.com/package/eventferry)

**Transactional outbox for Node.js & TypeScript.** Write your data and your
events in one database transaction; eventferry ferries the events to
Kafka / Redpanda / MSK — at-least-once, in order per aggregate, with retries
and dead-lettering. Works with **PostgreSQL**, **MySQL / MariaDB** and
**SQL Server**.

This package is an alias of [`@eventferry/all`](https://www.npmjs.com/package/@eventferry/all):
it installs and re-exports every eventferry adapter from one import.

## Install

```bash
# PostgreSQL + Kafka
npm i eventferry pg kafkajs

# MySQL / MariaDB + Kafka
npm i eventferry mysql2 kafkajs

# SQL Server + Kafka
npm i eventferry mssql kafkajs
```

## Quick start (PostgreSQL)

```ts
import { Pool } from "pg";
import { Relay, PostgresStore, createMigrationSql, KafkaPublisher } from "eventferry";

const pool = new Pool({ connectionString: process.env.DATABASE_URL });

// 1. Create the outbox table. The DDL is idempotent, so it is safe to run on every boot.
await pool.query(createMigrationSql("outbox"));

const store = new PostgresStore({ pool });

// 2. Write side: enqueue the event in the SAME transaction as your data.
export async function placeOrder(order: { id: string; total: number }) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query("INSERT INTO orders (id, total) VALUES ($1, $2)", [order.id, order.total]);
    await store.enqueue(client, {
      topic: "orders.created",
      aggregateType: "order",
      aggregateId: order.id, // also the Kafka key, so one order's events stay in order
      payload: { orderId: order.id, total: order.total },
    });
    await client.query("COMMIT"); // the order and its event commit atomically
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
}

// 3. Publish side: drain the outbox to Kafka (in a worker or the same process).
const relay = new Relay({
  store,
  publisher: new KafkaPublisher({ brokers: ["localhost:9092"], idempotent: true }),
  retry: { maxAttempts: 5, strategy: "exponential", baseMs: 200, maxMs: 30_000 },
  dlq: { topic: "orders.dlq" },
});

await relay.start();
process.on("SIGTERM", () => void relay.stop());
```

MySQL and SQL Server exports carry a `Mysql*` / `Mssql*` prefix here
(`MysqlStore`, `createMysqlMigrationSql`, `MssqlStore`, …) — see the
[`@eventferry/all` naming convention](https://www.npmjs.com/package/@eventferry/all#naming-convention).
For a lean production install that targets one database, use the individual
`@eventferry/*` packages instead.

📖 **Full documentation:** [github.com/SametGoktepe/eventferry](https://github.com/SametGoktepe/eventferry#readme)

## License

MIT
