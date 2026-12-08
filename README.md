<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/brand/eventferry-readme-dark.png">
    <img src="./assets/brand/eventferry-readme.png" width="800" alt="Eventferry logo beside a puffin carrying an event parcel">
  </picture>
</h1>

<p align="center">
  <b>Transactional outbox for Node.js &amp; TypeScript.</b><br>
  Write your data and your events in <b>one database transaction</b>; eventferry ferries the events to
  <b>Kafka / Redpanda</b>: at&#8209;least&#8209;once, in per&#8209;aggregate order, with retries and dead&#8209;lettering.<br>
  <b>PostgreSQL</b> · <b>MySQL / MariaDB</b> · <b>SQL Server</b>
</p>

<p align="center">
  <a href="https://github.com/SametGoktepe/eventferry/actions/workflows/ci.yml"><img src="https://github.com/SametGoktepe/eventferry/actions/workflows/ci.yml/badge.svg" alt="CI status"></a>
  <a href="https://www.npmjs.com/package/@eventferry/core"><img src="https://img.shields.io/npm/v/@eventferry/core.svg" alt="npm version"></a>
  <a href="https://www.npmjs.com/package/@eventferry/core"><img src="https://img.shields.io/npm/dm/@eventferry/core.svg" alt="npm downloads"></a>
  <img src="https://img.shields.io/badge/core%20deps-0-brightgreen.svg" alt="zero core dependencies">
  <img src="https://img.shields.io/badge/types-included-blue.svg" alt="types included">
  <img src="https://img.shields.io/badge/node-%3E%3D18-brightgreen.svg" alt="node >=18">
  <a href="./LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT license"></a>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#packages">Packages</a> ·
  <a href="#guides">Guides</a> ·
  <a href="#api-reference">API reference</a> ·
  <a href="https://github.com/SametGoktepe/eventferry/wiki">Wiki</a> ·
  <a href="./ROADMAP.md">Roadmap</a>
</p>

---

## What is eventferry?

eventferry implements the **[transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html)
pattern** so you don't have to hand-roll it.

Publishing to Kafka straight from your request handler has a gap: if the process crashes
between `COMMIT` and `producer.send()`, the event is lost; if you publish first and the
transaction rolls back, you've announced something that never happened. This is the
**dual-write problem**.

With eventferry you write the event into an **outbox table in the same transaction** as your
business data. A background **relay** then claims those rows and publishes them to the
broker. The database is the source of truth: an event exists if and only if its transaction
committed.

```mermaid
flowchart LR
    App["Your service"] -->|"one transaction:<br/>business row + outbox row"| DB[("Postgres / MySQL /<br/>SQL Server<br/>outbox table")]
    DB -->|"claim (SKIP LOCKED / READPAST)<br/>or stream (WAL / binlog)"| Relay["eventferry relay"]
    Relay -->|"publish (idempotent / EOS)"| Kafka[["Kafka / Redpanda"]]
    Relay -.->|"retries exhausted or fatal error"| DLQ[["Dead-letter topic"]]
```

## Contents

- [Features](#features)
- [Packages](#packages)
- [Requirements](#requirements)
- [Installation](#installation)
- [Quick start](#quick-start) (PostgreSQL · MySQL / MariaDB · SQL Server)
- [How it works](#how-it-works)
- [Guides](#guides)
  - [Type-safe events](#type-safe-events)
  - [Relay modes and latency](#relay-modes-and-latency)
  - [Retries, error kinds and the DLQ](#retries-error-kinds-and-the-dlq)
  - [Kafka publisher](#kafka-publisher)
  - [Schema Registry](#schema-registry)
  - [Tracing](#tracing-w3c--opentelemetry)
  - [Observability](#observability)
  - [Consuming events](#consuming-events)
  - [Retention](#retention)
  - [Graceful shutdown](#graceful-shutdown)
- [API reference](#api-reference)
- [Why eventferry?](#why-eventferry)
- [FAQ](#faq)
- [Roadmap](#roadmap)
- [Development](#development) · [Contributing](#contributing) · [License](#license)

## Features

- ✅ **Atomic.** Your data and its event commit together, or not at all. No lost events, no phantom events.
- 🗄️ **Three databases, one contract.** PostgreSQL, MySQL / MariaDB and SQL Server all implement the same `OutboxStore` interface.
- 🔁 **At-least-once delivery** with idempotent producers, plus an optional transactional (EOS) producer for the broker hop.
- 🔢 **Strict per-aggregate ordering.** Events for the same entity are published in order, even with many relays and retries.
- ♻️ **Retries** with fixed / linear / exponential backoff and jitter, and **dead-letter** routing for poison messages.
- 🏷️ **Typed `errorKind` taxonomy** (`retriable`, `fatal`, `poison`, `backpressure`, `quota`, `fenced`) drives retry, DLQ and back-off decisions without parsing error strings.
- 🛟 **Crash recovery.** Rows orphaned by a dead relay are reclaimed after a visibility timeout.
- ⚡ **Horizontal scale.** Run any number of relays against one table, lock-free (`FOR UPDATE SKIP LOCKED` / `READPAST`).
- 🚀 **Low-latency modes.** Postgres `LISTEN/NOTIFY` and WAL streaming, MySQL binlog streaming, SQL Server Service Broker and CDC wakers.
- 🧷 **Type-safe, validated events** with any [Standard Schema](https://standardschema.dev) library (Zod, Valibot, ArkType…). A bad payload never reaches the outbox.
- 🧰 **Two Kafka clients behind one API:** `kafkajs` and `@confluentinc/kafka-javascript`, plus an **AWS MSK IAM** helper.
- 📦 **Schema Registry:** Avro, Protobuf and JSON Schema in the Confluent wire format.
- 🔭 **Observability:** relay and publisher hooks, and **W3C / OpenTelemetry trace propagation** from enqueue to consumer.
- 🪶 **Zero runtime dependencies** in the core. Database drivers and Kafka clients are peer dependencies you already have.

## Packages

| Package | Version | What it does |
| --- | --- | --- |
| [`@eventferry/core`](./packages/core) | [![npm](https://img.shields.io/npm/v/@eventferry/core.svg?label=)](https://www.npmjs.com/package/@eventferry/core) | Database- and broker-agnostic engine: `Relay`, backoff, serializers, typed registry (`defineOutbox`), `errorKind` taxonomy. Zero dependencies. |
| [`@eventferry/postgres`](./packages/postgres) | [![npm](https://img.shields.io/npm/v/@eventferry/postgres.svg?label=)](https://www.npmjs.com/package/@eventferry/postgres) | PostgreSQL store, migration / trigger / publication SQL, `LISTEN/NOTIFY` waker, WAL streaming relay. |
| [`@eventferry/mysql`](./packages/mysql) | [![npm](https://img.shields.io/npm/v/@eventferry/mysql.svg?label=)](https://www.npmjs.com/package/@eventferry/mysql) | MySQL 8.0.1+ / MariaDB 10.6+ store with `SKIP LOCKED` claims, and a binlog streaming relay. |
| [`@eventferry/mssql`](./packages/mssql) | [![npm](https://img.shields.io/npm/v/@eventferry/mssql.svg?label=)](https://www.npmjs.com/package/@eventferry/mssql) | SQL Server / Azure SQL store with `READPAST` claims, and a Service Broker waker. |
| [`@eventferry/mssql-cdc-relay`](./packages/mssql-cdc-relay) | [![npm](https://img.shields.io/npm/v/@eventferry/mssql-cdc-relay.svg?label=)](https://www.npmjs.com/package/@eventferry/mssql-cdc-relay) | Optional SQL Server waker driven by Change Data Capture. Separate so the core SQL Server store stays CDC-free. |
| [`@eventferry/kafka`](./packages/kafka) | [![npm](https://img.shields.io/npm/v/@eventferry/kafka.svg?label=)](https://www.npmjs.com/package/@eventferry/kafka) | Kafka / Redpanda publisher over `kafkajs` or `confluent`: DLQ routing, typed TLS / SASL, EOS, `healthCheck()`, consumer helpers. |
| [`@eventferry/kafka-iam`](./packages/kafka-iam) | [![npm](https://img.shields.io/npm/v/@eventferry/kafka-iam.svg?label=)](https://www.npmjs.com/package/@eventferry/kafka-iam) | AWS MSK IAM (SASL/OAUTHBEARER) auth provider for the publisher. |
| [`@eventferry/schema-registry`](./packages/schema-registry) | [![npm](https://img.shields.io/npm/v/@eventferry/schema-registry.svg?label=)](https://www.npmjs.com/package/@eventferry/schema-registry) | Confluent Schema Registry serializer (Avro / Protobuf / JSON Schema). |
| [`@eventferry/nestjs`](./packages/nestjs) | [![npm](https://img.shields.io/npm/v/@eventferry/nestjs.svg?label=)](https://www.npmjs.com/package/@eventferry/nestjs) | NestJS module: `EventferryModule.forRoot()` / `forRootAsync()`, an injectable typed `OutboxService`, and a relay tied to the app lifecycle. |
| [`@eventferry/all`](./packages/all) | [![npm](https://img.shields.io/npm/v/@eventferry/all.svg?label=)](https://www.npmjs.com/package/@eventferry/all) | Meta-package that installs and re-exports all of the above from one import. |

Each package has its own README with the full option list and operational notes.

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
| Low-latency options | `LISTEN/NOTIFY` waker, WAL streaming | binlog streaming | Service Broker waker, CDC waker |
| Integration-tested against | `postgres:16` | `mysql:8.0`, `mariadb:10.11` | `mssql/server:2022` |

## Installation

Install the core, one storage adapter, the Kafka publisher, and your driver and Kafka client:

```bash
# PostgreSQL
npm i @eventferry/core @eventferry/postgres @eventferry/kafka pg kafkajs

# MySQL / MariaDB
npm i @eventferry/core @eventferry/mysql @eventferry/kafka mysql2 kafkajs

# SQL Server (on-prem, Azure SQL Database or Managed Instance)
npm i @eventferry/core @eventferry/mssql @eventferry/kafka mssql kafkajs
```

Use `@confluentinc/kafka-javascript` instead of `kafkajs` if you want the librdkafka-backed client.
Optional add-ons:

```bash
npm i @eventferry/schema-registry @kafkajs/confluent-schema-registry  # Avro / Protobuf / JSON Schema
npm i pg-logical-replication                                          # Postgres WAL streaming
npm i @vlasky/zongji                                                  # MySQL binlog streaming
npm i @eventferry/mssql-cdc-relay                                     # SQL Server CDC waker
npm i @eventferry/kafka-iam aws-msk-iam-sasl-signer-js                # AWS MSK IAM auth
npm i @eventferry/nestjs                                              # NestJS module
```

Prefer a single import? `npm i @eventferry/all` installs every package and re-exports them.
You still install the drivers you use (`pg`, `mysql2`, `mssql`, `kafkajs`…). Because several
packages export a `createMigrationSql`, `@eventferry/all` renames the MySQL and SQL Server
ones to `createMysqlMigrationSql` and `createMssqlMigrationSql`.

Every package ships ESM, CommonJS and TypeScript declarations.

## Quick start

The pattern has three steps: create the table, enqueue inside your transaction, run a relay.

> **Try it in two minutes:** [`examples/postgres-kafka`](./examples/postgres-kafka) runs this end to end with Docker (Postgres + Redpanda): `docker compose up -d --wait && npm install && npm start`.

### PostgreSQL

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

That is the whole pattern. Everything below is optional.

<details>
<summary><b>MySQL / MariaDB</b></summary>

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

See [`@eventferry/mysql`](./packages/mysql) for binlog streaming, TLS and MySQL 8 authentication,
and a claim-token workaround for MySQL 5.7.

</details>

<details>
<summary><b>SQL Server / Azure SQL</b></summary>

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

See [`@eventferry/mssql`](./packages/mssql) for schemas, native JSON columns, the Service Broker
waker and Azure notes.

</details>

## How it works

### Record lifecycle

Every outbox row moves through five states:

```mermaid
stateDiagram-v2
    [*] --> pending: enqueue (inside your transaction)
    pending --> processing: relay claims it
    processing --> done: broker acknowledged
    processing --> failed: publish failed, retry scheduled
    failed --> processing: retry is due
    processing --> processing: relay died, claim timed out
    processing --> dead: retries exhausted or terminal error
    dead --> [*]: copied to the DLQ topic, if configured
    done --> [*]: removed later by purgeDone
```

| Status | Meaning |
| --- | --- |
| `pending` | Committed, waiting for its first publish. |
| `processing` | Claimed by a relay; the publish is in flight. |
| `done` | Published and acknowledged by the broker. |
| `failed` | Publish failed; `next_retry_at` says when it is due again. |
| `dead` | Out of retries or failed terminally; routed to the DLQ topic if one is configured, otherwise parked in the table. |

### Ordering

A row is only claimable when it is the **head of its aggregate**: no earlier unfinished row
exists for the same `aggregateId`. At most one message per aggregate is in flight, a failed
message holds back its successors until it is retried, and the broker never sees same-key
messages out of order, even with many relays. The `aggregateId` is also the default Kafka
message key (override it with `key`), so all of an aggregate's events land on one partition.

### Crash recovery

Each claim stamps `claimed_at`. A row left in `processing` for longer than `claimTimeoutMs`
(default 60 s) is presumed orphaned by a dead relay and becomes claimable again.

```ts
new PostgresStore({ pool, claimTimeoutMs: 120_000 });
```

> [!WARNING]
> Set `claimTimeoutMs` above your worst-case publish latency. If it expires while a slow but
> healthy relay is still publishing, the row is published twice. This is an at-least-once
> system, so consumers must be idempotent anyway (dedupe on the `message-id` header).

### Scaling

Claims use `SELECT … FOR UPDATE SKIP LOCKED` (Postgres, MySQL) or `READPAST` (SQL Server), so
any number of relay instances can share one table. Each claims a disjoint set of rows without
blocking the others, and per-aggregate ordering still holds.

## Guides

### Type-safe events

Declare each topic once, with its aggregate type and payload schema. `defineOutbox` gives you a
typed, validated `enqueue` for producers and a `decode` for consumers. Any
[Standard Schema](https://standardschema.dev) works; eventferry has no validator dependency.

```ts
import { z } from "zod";
import { defineOutbox } from "@eventferry/core";

export const registry = {
  "orders.created": {
    aggregateType: "order",
    schema: z.object({ orderId: z.string(), total: z.number() }),
  },
  "orders.shipped": {
    aggregateType: "order",
    schema: z.object({ orderId: z.string(), carrier: z.string() }),
  },
} as const;

const outbox = defineOutbox(registry, { store });

// Validated before the row is written. A bad payload throws, so your transaction rolls back.
await outbox.enqueue(client, "orders.created", {
  aggregateId: order.id,
  payload: { orderId: order.id, total: order.total }, // typed from the schema
});

// Consumer side: same registry, no store.
const event = await defineOutbox(registry).decode("orders.created", message.value);
//    ^? { orderId: string; total: number }
```

Validation failures throw `OutboxValidationError`, which carries the topic and the schema issues.

### Relay modes and latency

The default `Relay` polls every `pollIntervalMs` (200 ms) when idle. Each database also has a
faster option:

| Mode | Database | How it wakes | Ordering | Needs |
| --- | --- | --- | --- | --- |
| `Relay` (polling) | all | every `pollIntervalMs` when idle | strict per aggregate | nothing |
| `Relay` + `PostgresNotifyWaker` | PostgreSQL | `LISTEN/NOTIFY` on commit | strict per aggregate | a trigger (`createNotifyTriggerSql`) |
| `PostgresStreamingRelay` | PostgreSQL | logical replication (WAL) | best effort | `pg-logical-replication`, `wal_level = logical`, a publication |
| `MysqlBinlogRelay` | MySQL | row-based binlog | best effort | `@vlasky/zongji`, `binlog_format = ROW`, replication grants |
| `Relay` + `MssqlServiceBrokerWaker` | SQL Server, Azure SQL MI | Service Broker message on insert | strict per aggregate | `createServiceBrokerSetupSql` |
| `Relay` + `MssqlCdcWaker` | SQL Server with Agent, Azure SQL MI | Change Data Capture | strict per aggregate | `@eventferry/mssql-cdc-relay`, CDC enabled |

Wakers only tell the polling relay to claim now; polling stays on as a safety net, so you can
raise `pollIntervalMs`. Streaming relays publish straight from the log and use the claim loop
only for retries, which lowers database load but gives up strict ordering when a retried
failure lands after later rows of the same aggregate.

**Postgres `LISTEN/NOTIFY`:**

```ts
import { Client } from "pg";
import { PostgresNotifyWaker, createNotifyTriggerSql } from "@eventferry/postgres";

await pool.query(createNotifyTriggerSql("outbox", "outbox")); // table, channel

const relay = new Relay({
  store,
  publisher,
  pollIntervalMs: 5_000, // now only a safety net
  waker: new PostgresNotifyWaker({
    connect: () => new Client({ connectionString: process.env.DATABASE_URL }),
    channel: "outbox",
  }),
});
```

**Postgres WAL streaming:**

```ts
import { PostgresStore, PostgresStreamingRelay, createPublicationSql } from "@eventferry/postgres";

await pool.query(createPublicationSql("outbox", "outbox_pub"));

const relay = new PostgresStreamingRelay({
  store: new PostgresStore({ pool, claimFailedOnly: true }), // the stream owns pending rows
  publisher,
  replication: {
    connectionString: process.env.DATABASE_URL!,
    slot: "outbox_slot",
    publication: "outbox_pub",
    table: "outbox",
  },
  dlq: { topic: "orders.dlq" },
});
await relay.start();
```

> [!NOTE]
> A replication slot only sees commits made after it exists. When you switch a live outbox
> from polling to streaming, start the streaming relay first (it creates the slot), then drain
> the rows that were already `pending` with `new Relay({ store: new PostgresStore({ pool }), publisher }).tick()`
> until it returns `0`. Rows written during the drain may be published twice.

**MySQL binlog streaming:**

```ts
import { MysqlStore, MysqlBinlogRelay } from "@eventferry/mysql";

const relay = new MysqlBinlogRelay({
  store: new MysqlStore({ pool, claimFailedOnly: true }),
  publisher,
  binlog: {
    host: "localhost",
    user: "outbox_reader", // needs REPLICATION SLAVE, REPLICATION CLIENT
    password: process.env.MYSQL_READER_PASSWORD!,
    database: "shop",
    table: "outbox",
    ssl: { ca: fs.readFileSync("ca.pem") }, // recommended for caching_sha2_password
  },
});
await relay.start();
```

The binlog relay does not persist its position yet: without `startPosition` it starts at the
end of the binlog, so drain older `pending` rows with one polling pass after a restart. See the
[MySQL README](./packages/mysql#binlog-streaming-cdc-mode) for server settings and TLS options.

**SQL Server Service Broker:**

```ts
import { MssqlServiceBrokerWaker, createServiceBrokerSetupSql } from "@eventferry/mssql";

await pool.request().batch(createServiceBrokerSetupSql({ schema: "dbo", table: "outbox" }));

const relay = new Relay({
  store,
  publisher,
  waker: new MssqlServiceBrokerWaker({ pool: wakerPool, schema: "dbo", table: "outbox" }),
});
```

The waker parks on `WAITFOR (RECEIVE …)`, so give it its own small pool. Service Broker is not
available on Azure SQL Database; use polling or the CDC waker there. For CDC, see
[`@eventferry/mssql-cdc-relay`](./packages/mssql-cdc-relay).

### Retries, error kinds and the DLQ

When a publish fails, the publisher classifies the error into an **`errorKind`** and the relay
acts on it:

| `errorKind` | Typical cause | What the relay does |
| --- | --- | --- |
| `retriable` | broker unreachable, leader election, timeout (and any unclassified error) | retry with backoff; after `maxAttempts`, DLQ + `dead` |
| `backpressure` | the producer's local queue is full | requeue after `backpressureDelayMs` (1 s) **without** using up an attempt |
| `quota` | the broker is throttling the client | retry with backoff × `quotaMultiplier` (5) |
| `fatal` | authentication failure, ACL denied | DLQ + `dead` immediately |
| `poison` | oversized record, payload that cannot be serialized | DLQ + `dead` immediately |
| `fenced` | another producer took the same `transactionalId` | DLQ + `dead`, unless the publisher recovers first (`autoRecoverFromFence`) |

```ts
new Relay({
  store,
  publisher,
  retry: {
    maxAttempts: 8,
    strategy: "exponential", // "fixed" | "linear" | "exponential"
    baseMs: 500,
    maxMs: 60_000,
    jitter: true,
  },
  dlq: { topic: "outbox.dlq", includeStackTraces: true },
});
```

Dead records are published to the single `dlq.topic` with the original payload and key. If no
DLQ topic is set, they stay in the table with status `dead`. If the DLQ publish itself fails,
the record goes back to `failed` and is retried after `retry.maxMs`; it is never dropped.

DLQ messages keep the original headers and add:

| Header | Value |
| --- | --- |
| `dlq-reason` | the error message |
| `dlq-error-class` | the error class, for example `KafkaJSProtocolError`; handy for alert routing |
| `dlq-original-topic` | the topic the record was meant for |
| `dlq-original-aggregate-id` | the record's `aggregateId` |
| `dlq-original-message-id` | the record's `messageId` |
| `dlq-attempts` | how many publish attempts were made |
| `dlq-failed-at` | ISO-8601 timestamp |
| `dlq-error-stack` | truncated stack trace, only with `includeStackTraces: true` (max `maxStackBytes`, default 4096) |

### Kafka publisher

`KafkaPublisher` wraps `kafkajs` or `@confluentinc/kafka-javascript` behind one API and one set
of options.

```ts
import { KafkaPublisher } from "@eventferry/kafka";

const publisher = new KafkaPublisher({
  driver: "confluent", // or "kafkajs" (default)
  brokers: ["broker-1:9093", "broker-2:9093"],
  clientId: "orders-relay",
  ssl: true,
  sasl: { mechanism: "scram-sha-512", username: "relay", password: process.env.KAFKA_PASSWORD! },
  idempotent: true,
  compression: "zstd",
});

const health = await publisher.healthCheck({ timeoutMs: 2_000 }); // { ok, latencyMs, timestamp, error? }
```

**Exactly-once to the broker.** A transactional producer makes each batch land atomically:

```ts
new KafkaPublisher({
  brokers,
  idempotent: true,
  transactional: true,
  transactionalId: `orders-relay-${process.env.HOSTNAME}`, // stable and unique per relay instance
});
```

**AWS MSK IAM:**

```ts
import { createMskIamSasl } from "@eventferry/kafka-iam";

new KafkaPublisher({
  brokers: ["b-1.my-cluster.kafka.us-east-1.amazonaws.com:9098"],
  ssl: true,
  sasl: createMskIamSasl({ region: "us-east-1" }),
});
```

Tuning knobs (`lingerMs`, `batchSize`, `acks`, `maxInFlightRequests`…), raw driver config,
topic validation on connect, and the full auth matrix are in the
[`@eventferry/kafka` README](./packages/kafka).

### Schema Registry

Swap the default JSON serializer for the Confluent wire format:

```ts
import { SchemaRegistrySerializer } from "@eventferry/schema-registry";

const serializer = new SchemaRegistrySerializer({
  host: "http://localhost:8081",
  schemas: {
    "orders.created": { type: "AVRO", schema: orderCreatedAvsc }, // "AVRO" | "PROTOBUF" | "JSON"
  },
});

new Relay({ store, publisher, serializer }); // also works with the streaming relays
```

Subject naming strategies, key schemas, auto-registration and basic / bearer auth are covered
in the [`@eventferry/schema-registry` README](./packages/schema-registry).

### Tracing (W3C / OpenTelemetry)

eventferry depends on no tracing package. Give the store an `inject` function and it stores the
active `traceparent` / `tracestate` with the row at enqueue time. The context travels with the
message on every relay path, so consumers continue the producer's trace.

```ts
import { context, propagation } from "@opentelemetry/api";

const store = new PostgresStore({
  pool,
  tracing: { inject: (carrier) => propagation.inject(context.active(), carrier) },
});
```

On the publish side, `KafkaPublisher` accepts a `tracer` to wrap each publish in a span. On the
consumer side, `extractTraceContext(headers)` from `@eventferry/kafka/consume` parses the
headers (see [Consuming events](#consuming-events)).

### Observability

```ts
new Relay({
  store,
  publisher,
  logger, // any { debug, info, warn, error }; ConsoleLogger by default, NoopLogger to silence
  hooks: {
    onBatchClaimed: (count) => metrics.gauge("outbox.batch_size", count),
    onPublished: () => metrics.increment("outbox.published"),
    onFailed: (record, err, willRetry) => metrics.increment("outbox.failed", { willRetry }),
    onDead: (record, err) => alert(`outbox record ${record.id} is dead: ${err.message}`),
    onError: (err) => logger.error("relay loop error", { err }),
  },
});
```

`KafkaPublisher` has its own hooks (`onConnect`, `onPublish`, `onError`, `onTransactionAbort`,
`onProducerFenced`…) and, on the confluent driver, librdkafka statistics through `onStats`.

Every published message carries these headers, plus any you passed to `enqueue`:

| Header | Value |
| --- | --- |
| `message-id` | unique per record; use it to dedupe on the consumer side |
| `aggregate-type` | e.g. `order` |
| `aggregate-id` | e.g. `42` |
| `content-type` | the serializer's content type, e.g. `application/json` |
| `trace-id` | when a `traceId` was given at enqueue |
| `traceparent`, `tracestate` | when the store has `tracing` configured |

### Consuming events

eventferry only publishes; consume with any Kafka client you like. Three helpers make it easier:

- `decode(message, { decoder })` from `@eventferry/kafka/consume` normalizes the kafkajs and
  confluent message shapes (key, value, headers, offset, timestamp, partition). Decoders:
  `"json"` (default), `"utf8"`, `"none"`, or a function.
- `extractTraceContext(headers)` returns the producer's trace context, or `null`.
- `defineOutbox(registry).decode(topic, bytes)` parses and validates against the same registry
  the producer used.

```ts
import { Kafka } from "kafkajs";
import { decode, extractTraceContext } from "@eventferry/kafka/consume";
import { defineOutbox } from "@eventferry/core";
import { registry } from "./outbox-registry";

const events = defineOutbox(registry);
const consumer = new Kafka({ brokers }).consumer({ groupId: "billing" });
await consumer.connect();
await consumer.subscribe({ topic: "orders.created" });

await consumer.run({
  eachMessage: async ({ message }) => {
    const m = decode(message, { decoder: "none" });
    const trace = extractTraceContext(m.headers); // start a child span from it, if you trace
    if (await alreadyProcessed(m.headers["message-id"])) return; // at-least-once: dedupe
    const event = await events.decode("orders.created", message.value!);
    await chargeCustomer(event.orderId, event.total);
  },
});
```

### Retention

Published rows stay as `done`. Indexes exclude them, so claims stay fast, but the table grows.
Delete old ones from a scheduled job:

```ts
const deleted = await store.purgeDone({
  olderThanMs: 7 * 24 * 60 * 60 * 1000, // older than 7 days
  batchSize: 1_000, // rows per DELETE
  maxRows: 100_000, // cap per call
});
```

`createRetentionIndexSql(table)` adds an index that keeps purges cheap on large tables.

### Graceful shutdown

`relay.stop()` stops claiming, waits for the in-flight batch to finish, stops the waker,
disconnects the publisher and closes the store. Your database pool is yours to close afterwards.

```ts
process.on("SIGTERM", async () => {
  await relay.stop();
  await pool.end();
});
```

`relay.tick()` runs one claim-and-publish cycle and returns how many records it handled. It is
useful in tests, scripts and one-off drains.

## API reference

The tables below cover the common surface. Each package README lists every option.

### `new Relay(options)`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `store` | `OutboxStore` | required | `PostgresStore`, `MysqlStore`, `MssqlStore`, or your own. |
| `publisher` | `Publisher` | required | Usually a `KafkaPublisher`. |
| `batchSize` | `number` | `100` | Records claimed per cycle. |
| `pollIntervalMs` | `number` | `200` | Idle wait when a claim returns nothing. |
| `retry` | `Partial<RetryConfig>` | see below | Backoff policy. |
| `dlq` | `DlqConfig` | `{}` | Dead-letter routing. |
| `serializer` | `Serializer` | `JsonSerializer` | How payloads become bytes. |
| `logger` | `Logger` | `ConsoleLogger` | Structured logger. |
| `hooks` | `RelayHooks` | `{}` | `onBatchClaimed`, `onPublished`, `onFailed`, `onDead`, `onError`. |
| `waker` | `Waker` | none | Low-latency wake source (notify, Service Broker, CDC). |

Methods: `start()`, `stop()`, `tick()`.

### `RetryConfig`

| Field | Default | Description |
| --- | --- | --- |
| `maxAttempts` | `5` | Attempts before a record goes to the DLQ. |
| `strategy` | `"exponential"` | `"fixed"`, `"linear"` or `"exponential"`. |
| `baseMs` | `200` | Base delay. |
| `maxMs` | `30000` | Upper bound for one delay. |
| `jitter` | `true` | Adds 0–`baseMs` of random delay. |
| `backpressureDelayMs` | `1000` | Requeue delay for `backpressure` errors (no attempt used). |
| `quotaMultiplier` | `5` | Backoff multiplier for `quota` errors. |

### `DlqConfig`

| Field | Default | Description |
| --- | --- | --- |
| `topic` | none | DLQ topic. Without it, dead records are parked in the table. |
| `includeStackTraces` | `false` | Add a `dlq-error-stack` header. |
| `maxStackBytes` | `4096` | Stack header size limit. |

### `store.enqueue(tx, message)`

`tx` is your open transaction: a `pg` client, a `mysql2` connection, or an `mssql.Transaction`.

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `topic` | `string` | yes | Destination topic. |
| `aggregateType` | `string` | yes | Kind of entity, e.g. `"order"`. |
| `aggregateId` | `string` | yes | Entity id; the ordering scope and default Kafka key. |
| `payload` | `unknown` | yes | Event body, serialized by the relay's serializer. |
| `key` | `string` | no | Explicit Kafka key instead of `aggregateId`. |
| `headers` | `Record<string, string>` | no | Extra message headers. |
| `messageId` | `string` | no | Your own id for dedupe; generated when omitted. |
| `traceId` | `string` | no | Sent as the `trace-id` header. |

### Store options

| Option | Postgres | MySQL | SQL Server | Default | Description |
| --- | :---: | :---: | :---: | --- | --- |
| `pool` | ✓ | ✓ | ✓ | required | `pg.Pool`, `mysql2/promise` pool, or connected `mssql.ConnectionPool`. |
| `table` | ✓ | ✓ | ✓ | `"outbox"` | Outbox table name. |
| `schema` | | | ✓ | `"dbo"` | SQL Server schema. |
| `claimTimeoutMs` | ✓ | ✓ | ✓ | `60000` | Visibility timeout for orphaned claims. |
| `claimFailedOnly` | ✓ | ✓ | ✓ | `false` | Only claim retries; set it when a streaming relay owns `pending` rows. |
| `tracing` | ✓ | ✓ | ✓ | none | `{ inject(carrier) }` trace propagator. |
| `logger` | | | ✓ | `console` | Store-level diagnostics. |

On SQL Server 2025+ and current Azure SQL Database, `createMigrationSql("outbox", { useNativeJson: true })`
creates native `json` columns instead of `NVARCHAR(MAX)`.

All stores also provide `purgeDone(options)` and implement the `OutboxStore` interface
(`claimBatch`, `markDone`, `markFailed`, `requeue`).

### Extension points

eventferry is built on small interfaces in `@eventferry/core`, so you can plug in your own:

| Interface | Implement it to… |
| --- | --- |
| `OutboxStore` | support another database |
| `Publisher` | publish to something other than Kafka |
| `Serializer` | use another encoding (`serialize(record)` and a `contentType`) |
| `Waker` | wake the relay from another signal |
| `Logger` | route logs to your logger |

## Why eventferry?

Most outbox libraries lock you to one Kafka client, only poll, and skip ordering, idempotency
or crash recovery.

| Concern | eventferry | Typical outbox library |
| --- | --- | --- |
| Databases | PostgreSQL, MySQL / MariaDB, SQL Server behind one contract | usually one |
| Kafka client | `kafkajs` **and** confluent behind one API, plus MSK IAM | one, hard-coded |
| Delivery | idempotent, with optional transactional (EOS) producer | best effort |
| Ordering | strict per aggregate, across relays and retries | none, or global only |
| Retries and DLQ | backoff + jitter, DLQ, typed `errorKind` | basic or none |
| Crash recovery | visibility-timeout reclaim | rows can get stuck |
| Latency | polling, `LISTEN/NOTIFY`, WAL and binlog streaming, Service Broker, CDC | polling only |
| Type safety | typed, schema-validated payloads | `any` |
| Serialization | JSON or Schema Registry (Avro / Protobuf / JSON Schema) | JSON |
| Tracing | W3C / OpenTelemetry from producer to consumer | none |
| Footprint | zero-dependency core, pluggable storage and broker | varies |

### How does it compare?

| Alternative | What it is | When eventferry fits better |
| --- | --- | --- |
| **Debezium / Kafka Connect** | JVM-based CDC that tails the database log. | You want a Node.js library rather than a Connect cluster, and domain events from a typed registry rather than raw row changes. eventferry can still stream from the Postgres WAL or MySQL binlog. |
| **pg-boss / BullMQ** | Job queues on Postgres or Redis. | They run jobs; they don't publish to Kafka atomically with your business transaction. |
| **A hand-rolled outbox** | Your own table plus a polling worker. | You skip writing the parts that are easy to get wrong: concurrent claims, per-aggregate ordering, crash recovery, backoff, DLQ, Schema Registry, CDC. |
| **Publish after `COMMIT`** | `await db.commit(); await kafka.send()` | This is the dual-write problem itself: a crash between the two calls loses the event. |
| **Kafka transactions alone** | A transactional producer without an outbox. | Your database write is not part of the Kafka transaction, so you still need an outbox. |

### Use eventferry when

- You write to PostgreSQL, MySQL / MariaDB or SQL Server and publish to Kafka or Redpanda in the same business operation, and the two must not disagree.
- You need strict per-aggregate ordering, retries and a DLQ without building them yourself.
- You want a focused Node.js / TypeScript library instead of operating a JVM CDC platform.

### Look elsewhere when

- There is no database write to pair with the event; there is no dual write to solve.
- You only need in-process events within one service.
- You need exactly-once processing end to end; that needs idempotent consumers whatever you publish with.
- Debezium already runs well in your stack for the same path.

### What eventferry is not

- **Not a broker or queue.** It bridges your database to Kafka / Redpanda; the broker does delivery.
- **Not a consumer framework.** It publishes. You consume with your own client; eventferry offers decode and tracing helpers, not a subscription loop.
- **Not an ORM or migration tool.** You bring the pool and the migration runner; eventferry gives you the SQL.

## FAQ

<details>
<summary><b>Does it work with Prisma, TypeORM, Drizzle, Kysely or Knex?</b></summary>

Yes. eventferry needs the driver-level transaction handle (`pg` client, `mysql2` connection or
`mssql.Transaction`). Pass the one your ORM uses inside its transaction to `store.enqueue`, and
the event commits with your ORM's writes.

</details>

<details>
<summary><b>Why not publish to Kafka after <code>COMMIT</code>?</b></summary>

A crash, network blip or broker outage between the commit and the publish drops the event
silently: the database says the order exists, and nobody downstream hears about it. The outbox
closes that window by committing the intent to publish together with the data.

</details>

<details>
<summary><b>Is delivery exactly-once?</b></summary>

To the broker, it can be: enable the transactional producer and each batch lands atomically.
End to end it is at-least-once (a crash after publishing but before marking a row `done`
republishes it), so consumers should dedupe on the `message-id` header.

</details>

<details>
<summary><b>Does it work with Redpanda?</b></summary>

Yes. Redpanda speaks the Kafka protocol, and both drivers work unchanged. The integration
suite runs against Redpanda.

</details>

<details>
<summary><b>What about MongoDB or other databases?</b></summary>

The relay is database-agnostic; only the `OutboxStore` adapter is per database. MongoDB is next
on the [roadmap](./ROADMAP.md), followed by CockroachDB, SQLite, Oracle and DynamoDB. You can
also implement `OutboxStore` yourself.

</details>

<details>
<summary><b>How much does it add to operations?</b></summary>

One table, one relay (which can run inside your existing service), and a periodic
`purgeDone`. Relays scale horizontally with no coordination.

</details>

<details>
<summary><b>Is it production-ready?</b></summary>

eventferry has strict per-aggregate ordering, crash recovery, classified retries, DLQ routing,
Schema Registry support and end-to-end trace propagation. Beyond the unit tests, an
integration suite runs on every pull request against real PostgreSQL, MySQL, MariaDB, SQL
Server and Redpanda containers, including adversarial "bug hunt" suites for the Postgres and
MySQL stores.

</details>

## Roadmap

PostgreSQL, MySQL / MariaDB and SQL Server ship today. MongoDB is next, with CockroachDB,
SQLite, Oracle and DynamoDB further out. See [ROADMAP.md](./ROADMAP.md) for the plan and
per-database capability matrix, and the [Wiki](https://github.com/SametGoktepe/eventferry/wiki)
for ops guides, recipes and troubleshooting.

## Development

This is a pnpm monorepo.

```bash
pnpm install
pnpm build
pnpm typecheck
pnpm test:run          # unit tests, no infrastructure needed
pnpm test:integration  # real databases + Redpanda via Testcontainers (needs Docker)
```

## Contributing

Issues and pull requests are welcome. Before opening a PR, run `pnpm typecheck` and
`pnpm test:run`, and add a [changeset](https://github.com/changesets/changesets)
(`pnpm changeset`) for any user-facing change. Release steps are in [RELEASING.md](./RELEASING.md).

## License

[MIT](./LICENSE) © Samet GOKTEPE
