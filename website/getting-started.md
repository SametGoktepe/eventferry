---
title: "Getting started: transactional outbox from Node.js to Kafka"
description: "Install eventferry and run a transactional outbox from Node.js to Kafka on PostgreSQL, MySQL or SQL Server in three steps, with runnable code."
---

# Getting started with eventferry

A working transactional outbox in three steps: create the table, enqueue inside your transaction, run a relay. This page shows PostgreSQL first, then MySQL / MariaDB and SQL Server.

> [!TIP]
> **Try it in two minutes.** [`examples/postgres-kafka`](https://github.com/SametGoktepe/eventferry/tree/main/examples/postgres-kafka) runs this end to end with Docker (Postgres + Redpanda): `docker compose up -d --wait && npm install && npm start`. You need Docker and Node.js 18+.

---

## Requirements

- **Node.js 18+**
- **Kafka** or **Redpanda**, reached through `kafkajs` ^2 or `@confluentinc/kafka-javascript` ^1
- One of these databases:

| | PostgreSQL | MySQL / MariaDB | SQL Server |
| --- | --- | --- | --- |
| Package | `@eventferry/postgres` | `@eventferry/mysql` | `@eventferry/mssql` |
| Versions | 13+ | MySQL 8.0.1+, MariaDB 10.6+ | 2016 SP1+, Azure SQL Database, Azure SQL Managed Instance |
| Driver (peer) | `pg` ^8 | `mysql2` ^3 | `mssql` ^10 / ^11 / ^12 |
| Claim strategy | `FOR UPDATE SKIP LOCKED` | `FOR UPDATE SKIP LOCKED` | `READPAST` |

---

## 1. Install

Install the core, one storage adapter, the Kafka publisher, and your driver and Kafka client:

```bash
# PostgreSQL
npm i @eventferry/core @eventferry/postgres @eventferry/kafka pg kafkajs

# MySQL / MariaDB
npm i @eventferry/core @eventferry/mysql @eventferry/kafka mysql2 kafkajs

# SQL Server (on-prem, Azure SQL Database or Managed Instance)
npm i @eventferry/core @eventferry/mssql @eventferry/kafka mssql kafkajs
```

Use `@confluentinc/kafka-javascript` instead of `kafkajs` if you want the librdkafka-backed client. Optional add-ons:

```bash
npm i @eventferry/schema-registry @kafkajs/confluent-schema-registry  # Avro / Protobuf / JSON Schema
npm i pg-logical-replication                                          # Postgres WAL streaming
npm i @vlasky/zongji                                                  # MySQL binlog streaming
npm i @eventferry/mssql-cdc-relay                                     # SQL Server CDC waker
npm i @eventferry/kafka-iam aws-msk-iam-sasl-signer-js                # AWS MSK IAM auth
```

Prefer a single import? `npm i @eventferry/all` installs every package and re-exports them. You still install the drivers you use (`pg`, `mysql2`, `mssql`, `kafkajs`...). Because several packages export a `createMigrationSql`, `@eventferry/all` renames the MySQL and SQL Server ones to `createMysqlMigrationSql` and `createMssqlMigrationSql`. In production, prefer the individual packages so your install footprint matches what you use.

Every package ships ESM, CommonJS and TypeScript declarations. See [Packages](/packages) for what each one does.

---

## 2. Quick start: PostgreSQL

```ts
import { Pool } from "pg";
import { Relay } from "@eventferry/core";
import { PostgresStore, createMigrationSql } from "@eventferry/postgres";
import { KafkaPublisher } from "@eventferry/kafka";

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

That is the whole pattern. The table name defaults to `outbox`; pass the same name to `createMigrationSql` and to the store (`table` option) if you choose another. The relay claims batches with `SKIP LOCKED`, marks rows `done` on success, schedules retries on transient failures, and routes to the DLQ on poison messages and exhausted retries. `relay.stop()` finishes the in-flight batch before disconnecting.

### MySQL / MariaDB

```ts
import mysql from "mysql2/promise";
import { Relay } from "@eventferry/core";
import { MysqlStore, createMigrationSql } from "@eventferry/mysql";
import { KafkaPublisher } from "@eventferry/kafka";

const pool = mysql.createPool({
  uri: process.env.DATABASE_URL,
  supportBigNumbers: true, // bigint-safe ids
  dateStrings: false,
});

await pool.query(createMigrationSql("outbox"));
const store = new MysqlStore({ pool });

const conn = await pool.getConnection();
try {
  await conn.beginTransaction();
  await conn.query("INSERT INTO orders (id, total) VALUES (?, ?)", [order.id, order.total]);
  await store.enqueue(conn, {
    topic: "orders.created",
    aggregateType: "order",
    aggregateId: order.id,
    payload: { orderId: order.id, total: order.total },
  });
  await conn.commit();
} catch (err) {
  await conn.rollback();
  throw err;
} finally {
  conn.release();
}

const relay = new Relay({
  store,
  publisher: new KafkaPublisher({ brokers: ["localhost:9092"], idempotent: true }),
  dlq: { topic: "orders.dlq" },
});
await relay.start();
```

See [MySQL to Kafka](/mysql-binlog-to-kafka) for binlog streaming, TLS and MySQL 8 authentication, and a claim-token workaround for MySQL 5.7.

### SQL Server / Azure SQL

```ts
import * as sql from "mssql";
import { Relay } from "@eventferry/core";
import { MssqlStore, createMigrationSql } from "@eventferry/mssql";
import { KafkaPublisher } from "@eventferry/kafka";

const pool = await new sql.ConnectionPool({
  server: "localhost",
  user: "app",
  password: process.env.MSSQL_PASSWORD,
  database: "shop",
  options: { encrypt: true },
  requestTimeout: 30_000, // must exceed your worst-case claim latency
}).connect();

// mssql emits "error" on connection failures; without a listener Node exits.
pool.on("error", (err) => logger.error("mssql pool error", err));

// Multi-statement DDL: run it with batch(), not query().
await pool.request().batch(createMigrationSql("outbox"));
const store = new MssqlStore({ pool });

const tx = new sql.Transaction(pool);
await tx.begin();
try {
  await new sql.Request(tx)
    .input("id", sql.NVarChar(64), order.id)
    .input("total", sql.Decimal(12, 2), order.total)
    .query("INSERT INTO orders (id, total) VALUES (@id, @total)");
  await store.enqueue(tx, {
    topic: "orders.created",
    aggregateType: "order",
    aggregateId: order.id,
    payload: { orderId: order.id, total: order.total },
  });
  await tx.commit();
} catch (err) {
  await tx.rollback();
  throw err;
}

const relay = new Relay({
  store,
  publisher: new KafkaPublisher({ brokers: ["localhost:9092"], idempotent: true }),
  dlq: { topic: "orders.dlq" },
});
await relay.start();
```

See [SQL Server to Kafka](/sql-server-cdc-to-kafka) for schemas, native JSON columns, the Service Broker waker and Azure notes.

---

## 3. Typed, validated events (optional)

Declare each topic once with its aggregate type and payload schema. `defineOutbox` gives you a validated `enqueue` for producers and a `decode` for consumers. Any [Standard Schema](https://standardschema.dev) library works (Zod, Valibot, ArkType).

```ts
import { defineOutbox } from "@eventferry/core";
import { z } from "zod";

const events = defineOutbox(
  {
    "orders.created": {
      aggregateType: "order",
      schema: z.object({ orderId: z.string(), total: z.number() }),
    },
  },
  { store },
);

// Inside the same transaction as your business change:
await events.enqueue(client, "orders.created", {
  aggregateId: order.id,
  payload: { orderId: order.id, total: order.total },
});
```

A payload that fails validation throws `OutboxValidationError`, so your transaction rolls back and nothing reaches the outbox. See [Type-safe events](/type-safe-events).

---

## 4. Consume what eventferry produced

eventferry is publisher-only: your consumer is whatever Kafka client you already use. Two helpers in `@eventferry/kafka/consume` make the loop ergonomic.

```ts
import { Kafka } from "kafkajs";
import { decode, extractTraceContext } from "@eventferry/kafka/consume";
import { defineOutbox } from "@eventferry/core";
import { registry } from "./outbox-registry"; // SAME registry as the producer

const consumerEvents = defineOutbox(registry);

const consumer = new Kafka({ brokers: ["localhost:9092"] }).consumer({
  groupId: "orders-worker",
});
await consumer.connect();
await consumer.subscribe({ topic: "orders.created" });

await consumer.run({
  eachMessage: async ({ message }) => {
    const m = decode(message, { decoder: "utf8" });
    const trace = extractTraceContext(message.headers);
    if (trace) startConsumerSpan(trace.traceId, trace.spanId);

    const event = await consumerEvents.decode("orders.created", m.value!);
    //    ^? { orderId: string; total: number }

    await handle(event);
  },
});
```

Delivery is at-least-once, so make the handler idempotent (deduplicate on the `message-id` header). See [Consuming events](/consuming-events) and [Dead-letter queues](/dead-letter-queue).

---

## Where next

- [Transactional outbox in Node.js](/transactional-outbox-nodejs): what happens in each step above
- [Postgres to Kafka](/postgres-to-kafka), [MySQL to Kafka](/mysql-binlog-to-kafka), [SQL Server to Kafka](/sql-server-cdc-to-kafka): store options, streaming relays and wakers
- [Kafka publisher](/kafka-publisher): driver choice, producer tuning, partitioning
- [Authentication and TLS](/authentication-and-tls): when your broker is not on localhost
- [Operations guide](/operations-guide): production checklist before you ship
