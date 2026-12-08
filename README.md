<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/brand/eventferry-readme-dark.png">
    <img src="./assets/brand/eventferry-readme.png" width="800" alt="Eventferry logo beside a puffin carrying an event parcel">
  </picture>
</h1>
<p align="center">
  Transactional outbox for <b>PostgreSQL, MySQL/MariaDB, SQL Server</b> + <b>Kafka/Redpanda</b> — reliable event publishing for Node.js &amp; TypeScript.<br>
  Write your data and your events in <b>one transaction</b>; eventferry ferries them to the broker — at&#8209;least&#8209;once, in order, with retries and dead&#8209;lettering.
</p>

<p align="center">
  <a href="https://github.com/SametGoktepe/eventferry/actions/workflows/ci.yml"><img src="https://github.com/SametGoktepe/eventferry/actions/workflows/ci.yml/badge.svg" alt="CI status"></a>
  <a href="https://www.npmjs.com/package/@eventferry/core"><img src="https://img.shields.io/npm/v/@eventferry/core.svg" alt="npm version"></a>
  <a href="https://www.npmjs.com/package/@eventferry/core"><img src="https://img.shields.io/npm/dm/@eventferry/core.svg" alt="npm downloads"></a>
  <img src="https://img.shields.io/badge/core%20deps-0-brightgreen.svg" alt="zero core dependencies">
  <img src="https://img.shields.io/badge/types-included-blue.svg" alt="types included">
  <a href="./LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT license"></a>
  <img src="https://img.shields.io/badge/node-%3E%3D18-brightgreen.svg" alt="node >=18">
</p>

```
┌─────────────┐   one TX     ┌────────────────────────┐   relay     ┌───────────────┐
│  your code  │ ───────────▶ │      outbox tbl        │ ──────────▶ │ Kafka/Redpanda│
│ (order svc) │   (atomic)   │ (Postgres / MySQL /    │   publish   │     topic     │
│             │              │   MariaDB / SQL Server)│             │               │
└─────────────┘              └────────────────────────┘             └───────────────┘
```

eventferry implements the **transactional outbox** pattern so you don't have to
hand-roll it. Instead of publishing to Kafka directly (which can lose events on a crash,
or publish events for data that rolled back), you write the event into an outbox table in
the **same database transaction** as your data. A background **relay** then reliably ships
those rows to the broker. The database is the source of truth; nothing is lost or invented.

## Features

* ✅ **Atomic** — your data and its event commit together, or not at all. No lost or phantom events.
* 🗄️ **Three shipped databases** — **PostgreSQL**, **MySQL / MariaDB**, and **SQL Server** behind one `OutboxStore` contract.
* 🔁 **At-least-once delivery** with idempotent producers (pair with idempotent consumers).
* 🔢 **Strict per-aggregate ordering** — events for the same entity arrive in order, even across many relays and retries.
* ♻️ **Retries** with fixed / linear / exponential backoff + jitter, and **dead-letter** routing for poison messages.
* 🏷️ **Typed `errorKind` taxonomy** — `retriable` / `fatal` / `poison` / `backpressure` / `quota` / `fenced` — so you can route DLQ records, alerts, and circuit-breakers without parsing error strings.
* 🛟 **Crash recovery** — work orphaned by a dead relay is reclaimed automatically (visibility timeout).
* ⚡ **Horizontal scale** — run any number of relays against one table, lock-free (`FOR UPDATE SKIP LOCKED` on Postgres/MySQL, `READPAST` on SQL Server).
* 🧷 **Type-safe, schema-validated events** (optional) — a bad payload can't reach the outbox. Any [Standard Schema](https://standardschema.dev) (Zod, Valibot, ArkType…).
* 🚀 **Low-latency modes** — Postgres `LISTEN/NOTIFY` or WAL streaming; SQL Server **Service Broker** waker for sub-second wake on-prem + Azure SQL Managed Instance; CDC relay as a separate package.
* 🧰 **Two Kafka clients** — `kafkajs` and `@confluentinc/kafka-javascript` behind one API, plus an AWS **MSK IAM** helper.
* 📦 **Schema Registry** — Avro / Protobuf / JSON Schema via Confluent Schema Registry.
* 🔭 **Observability** — metrics hooks + **W3C / OpenTelemetry trace propagation on both sides** (`publisher.tracer.inject` at enqueue, `extractTraceContext` for consumers).
* 🪶 **Zero runtime dependencies** in the core; everything else is an optional peer.

## Quick start

```bash
npm i @eventferry/core @eventferry/postgres @eventferry/kafka pg kafkajs
```

```ts
import { Relay } from "@eventferry/core";
import { PostgresStore, createMigrationSql } from "@eventferry/postgres";
import { KafkaPublisher } from "@eventferry/kafka";

// 1. Create the outbox table (idempotent — safe to run on boot).
await pool.query(createMigrationSql("outbox"));

const store = new PostgresStore({ pool });

// 2. Write side: enqueue the event in the SAME transaction as your data.
const client = await pool.connect();
try {
  await client.query("BEGIN");
  await client.query("INSERT INTO orders (...) VALUES (...)");
  await store.enqueue(client, {
    topic: "orders.created",
    aggregateType: "order",
    aggregateId: order.id, // → Kafka partition key (preserves per-entity order)
    payload: { orderId: order.id, total: order.total },
  });
  await client.query("COMMIT"); // order + event commit atomically
} catch (e) {
  await client.query("ROLLBACK");
  throw e;
} finally {
  client.release();
}

// 3. Publish side (a separate worker): drain the outbox to Kafka.
const relay = new Relay({
  store,
  publisher: new KafkaPublisher({ brokers: ["localhost:19092"], idempotent: true }),
  retry: { maxAttempts: 5, strategy: "exponential", baseMs: 200, maxMs: 30_000 },
  dlq: { topic: "orders.dlq" },
});
await relay.start();
process.on("SIGTERM", () => relay.stop());
```

That's the whole pattern. Everything below is optional power.

> **MySQL / MariaDB and SQL Server work the same way** — swap `PostgresStore` for
> `MySqlStore` from [`@eventferry/mysql`](./packages/mysql) or `MssqlStore` from
> [`@eventferry/mssql`](./packages/mssql). Same `enqueue` / `Relay` API, same ordering and
> crash-recovery semantics. See each package's README for the per-driver examples (`mysql2`
> for MySQL/MariaDB, `mssql` for SQL Server), and the
> **[23-page Wiki](https://github.com/SametGoktepe/eventferry/wiki)** for end-to-end
> recipes, ops guides, and the per-database capability matrix.

## Why eventferry?

Most outbox libraries lock you to one Kafka client, only poll, and skip ordering,
idempotency, or crash recovery. eventferry is a complete, production-grade toolkit:

| Concern | eventferry | Typical outbox lib |
| --- | --- | --- |
| Databases | **Postgres, MySQL/MariaDB, SQL Server** behind one contract | usually one |
| Kafka client | **kafkajs *and* confluent** behind one API (+ MSK IAM helper) | one, hard-coded |
| Delivery | idempotent + optional transactional (EOS) | best-effort |
| Ordering | **strict per-aggregate**, across relays & retries | none / global only |
| Retries & DLQ | backoff + jitter → dead-letter topic, typed `errorKind` taxonomy | basic / none |
| Crash recovery | visibility-timeout reaper | rows can get stuck |
| Latency | poll **+ LISTEN/NOTIFY + WAL streaming** (Postgres), **Service Broker waker + CDC relay** (SQL Server) | poll only |
| Type safety | typed + schema-validated payloads | `any` |
| Serialization | JSON + Schema Registry (Avro/Proto/JSON) | JSON |
| Tracing | **W3C / OpenTelemetry propagation on both producer and consumer** | none |
| Footprint | zero-dep core; storage/broker pluggable | varies |

## What eventferry is *not*

* **Not a message broker or queue** — it reliably bridges your DB to Kafka/Redpanda; the broker does delivery.
* **Not a consumer framework** — it *publishes* events. Consuming them is your job (a typed `decode` helper is provided, but no subscription loop).
* **Not an ORM or migration tool** — you bring your own `pg` pool and migration runner; eventferry hands you the SQL to run.
* **Not exactly-once end-to-end** — at-least-once by default (with an optional EOS producer for the broker hop). Make consumers idempotent.

## When should I use eventferry?

**Use eventferry when:**

* You write to **PostgreSQL, MySQL / MariaDB, or SQL Server** and publish to **Kafka or Redpanda** in the same business operation, and you can't afford the database and broker to disagree.
* You're building **microservices** with an **event-driven architecture** and need reliable event publishing without losing messages on crashes.
* You need **strict per-aggregate ordering** (e.g. all events for `order:42` published in the order they happened) — even with many relays running.
* You want **at-least-once delivery** with retries, backoff, jitter, and a dead-letter queue out of the box.
* You want a **Node.js / TypeScript** library and a small, focused dependency tree — not a JVM-heavy CDC platform.
* You need **CDC-style throughput** without operating Kafka Connect: eventferry can stream straight from Postgres WAL, and ships a separate SQL Server CDC relay (`@eventferry/mssql-cdc-relay`) for sub-second waking on SQL Server.

**Don't use eventferry when:**

* You only publish events from one service to itself — a plain in-process queue is simpler.
* You don't have a transactional database write — there's no dual-write to solve.
* You need exactly-once end-to-end semantics across consumers — that's an application-layer concern (make consumers idempotent).
* You're already running **Debezium / Kafka Connect** at scale and it fits your operations — eventferry overlaps for the Postgres → Kafka path.

## How does eventferry compare to alternatives?

| Alternative | What it is | When eventferry is better |
| --- | --- | --- |
| **Debezium / Kafka Connect** | JVM-based CDC platform that tails the database log and publishes changes to Kafka. | You want a **Node.js library** instead of a JVM cluster, no Kafka Connect to operate, and a typed event registry instead of raw row-change events. eventferry can still use Postgres WAL streaming or SQL Server CDC for similar throughput. |
| **pg-boss / BullMQ** | Background job queues backed by Postgres or Redis. | These are *job queues*, not outboxes — they're not designed for atomic dual-write with your business transaction or for publishing to Kafka. Use them for jobs, use eventferry for events. |
| **Custom outbox table** (DIY) | Hand-rolled outbox table + a cron / worker that polls and publishes. | You skip writing (and maintaining) the parts that are easy to get wrong: skip-locked claiming under concurrent relays, per-aggregate ordering, crash-recovery reaper, retry/backoff, DLQ routing, Schema Registry serialization, and CDC. |
| **Publishing to Kafka after DB commit** (naive) | `await db.commit(); await kafka.send(...)`. | This is exactly the **dual-write problem** eventferry exists to solve: a crash between the two calls drops the event. |
| **Transactional Kafka producer alone** | Kafka EOS without an outbox. | Doesn't help — your *database write* isn't inside the Kafka transaction. You still need an outbox to atomically persist the intent to publish. |

## Installation

eventferry is a small set of focused packages. **For everything in one shot**, install
the meta-package and your Kafka client:

```bash
npm i @eventferry/all pg kafkajs   # pulls in core + postgres + kafka + schema-registry
```

Or install only the pieces you use (smaller dependency tree) — the core, a storage
adapter, a broker adapter, and your chosen Kafka client:

```bash
# core engine + Kafka publisher + ONE storage adapter (pick the one you need):

# PostgreSQL:
npm i @eventferry/core @eventferry/postgres @eventferry/kafka pg

# MySQL / MariaDB:
npm i @eventferry/core @eventferry/mysql @eventferry/kafka mysql2

# SQL Server (on-prem, Azure SQL Managed Instance, or Azure SQL DB):
npm i @eventferry/core @eventferry/mssql @eventferry/kafka mssql

# pick ONE Kafka client (both are optional peers):
npm i kafkajs                          # pure JS, zero native deps
npm i @confluentinc/kafka-javascript   # librdkafka-backed, higher throughput

# optional add-ons:
npm i @eventferry/schema-registry @kafkajs/confluent-schema-registry  # Avro/Proto/JSON
npm i pg-logical-replication                                          # Postgres WAL streaming mode
npm i @eventferry/mssql-cdc-relay                                     # SQL Server CDC-driven sub-second waker
npm i @eventferry/kafka-iam aws-msk-iam-sasl-signer-js                # AWS MSK IAM auth helper
```

> **Note**
> Requires Node.js 18+, Kafka or Redpanda, and one of: PostgreSQL 13+, MySQL 8.0.1+ /
> MariaDB 10.6+, or SQL Server 2017+ (incl. Azure SQL DB and Managed Instance). The
> Postgres streaming relay also needs `wal_level = logical` on the server.

## Usage

### Create the outbox table

`createMigrationSql` returns idempotent DDL (table + indexes). Run it however you manage
schema — raw, Flyway, Prisma, node-pg-migrate, etc.

```ts
import { createMigrationSql } from "@eventferry/postgres/migrations";
await pool.query(createMigrationSql("outbox"));
```

### Type-safe events (`defineOutbox`)

Declare topics once — aggregate type + payload schema — and get a typed, validated
`enqueue` plus a `decode` consumers can reuse. The schema is any Standard Schema; there is
**no validator dependency** in the package.

```ts
import { z } from "zod";
import { defineOutbox } from "@eventferry/core";

const registry = {
  "orders.created": { aggregateType: "order", schema: z.object({ orderId: z.string(), total: z.number() }) },
  "orders.shipped": { aggregateType: "order", schema: z.object({ orderId: z.string(), carrier: z.string() }) },
} as const;

const outbox = defineOutbox(registry, { store });

// Typed + validated before the row is inserted; a bad payload throws and your TX rolls back.
await outbox.enqueue(client, "orders.created", {
  aggregateId: order.id,
  payload: { orderId: order.id, total: order.total }, // ✓ typed from the schema
});

// In a consumer (same registry, no store): decode back to the typed, validated payload.
const event = await defineOutbox(registry).decode("orders.created", message.value);
//    ^? { orderId: string; total: number }
```

### Ordering & crash recovery

The claim query only takes a row when it is the **head** of its aggregate (no earlier
unfinished row for the same `aggregateId`). So at most one message per aggregate is
in-flight, a failed message blocks its successors until retried, and the broker never
sees same-key messages out of order — even across concurrent relays.

Each claim stamps `claimed_at`; a row left in `processing` longer than `claimTimeoutMs`
is reclaimed (its relay is presumed dead):

```ts
new PostgresStore({ pool, claimTimeoutMs: 60_000 }); // default 60s
```

> **Warning**
> Set `claimTimeoutMs` above your worst-case publish latency. If it fires while a slow-
> but-alive relay is still in flight, the row is republished — a duplicate that idempotent
> consumers absorb (this is an at-least-once system).

### Scaling: run many relays

`claimBatch` uses `SELECT ... FOR UPDATE SKIP LOCKED`, so any number of relay instances
can run against the same table — each claims a disjoint set of rows, none block on the
others, and per-aggregate ordering still holds.

### Exactly-once to the broker (transactional producer)

```ts
new KafkaPublisher({
  driver: "confluent",
  brokers: ["localhost:19092"],
  idempotent: true,
  transactional: true,
  transactionalId: "eventferry-relay-1", // stable per relay instance
});
```

### Kafka drivers

`kafkajs` and `@confluentinc/kafka-javascript` are interchangeable behind one
`KafkaPublisher` — same options, same behavior. Pass a `customDriver` for testing or
unsupported clients.

```ts
new KafkaPublisher({ driver: "kafkajs", brokers });   // easy to deploy
new KafkaPublisher({ driver: "confluent", brokers });  // higher throughput
```

### Low latency: notify & streaming

Polling adds up to one `pollIntervalMs` of delay. Two faster modes:

**Notify-driven (`LISTEN/NOTIFY`)** — claims the instant a row commits; polling stays on
as a safety net. No extra dependency.

```ts
import { createNotifyTriggerSql } from "@eventferry/postgres/migrations";
import { PostgresNotifyWaker } from "@eventferry/postgres";
import { Client } from "pg";

await pool.query(createNotifyTriggerSql("outbox", "outbox")); // one-time trigger

new Relay({
  store, publisher,
  pollIntervalMs: 5_000, // now just a safety net
  waker: new PostgresNotifyWaker({ connect: () => new Client(connStr), channel: "outbox" }),
});
```

**Streaming (logical replication)** — publishes straight from the WAL with
`PostgresStreamingRelay`, with no claim query on the happy path (lower DB load). Failures
fall back to the claim-based retry/DLQ loop, so those guarantees are reused.

```ts
import { createPublicationSql } from "@eventferry/postgres/migrations";
import { PostgresStreamingRelay } from "@eventferry/postgres";

await pool.query(createPublicationSql("outbox", "outbox_pub"));

await new PostgresStreamingRelay({
  store: new PostgresStore({ pool, claimFailedOnly: true }),
  publisher,
  replication: { connectionString: connStr, slot: "outbox_slot", publication: "outbox_pub", table: "outbox" },
  dlq: { topic: "orders.dlq" },
}).start();
```

> **Note**
> Streaming is **best-effort** per-aggregate ordering (a retried failure can land after
> later same-aggregate rows). Use the polling relay if you need the strict guarantee.
>
> The replication slot only sees commits made after it exists. When switching a live
> outbox from polling to streaming, start the streaming relay first (it creates the slot),
> then drain the rows that were already `pending` with one more polling pass
> (`new Relay({ store: new PostgresStore({ pool }), publisher }).tick()` until it returns 0;
> rows inserted during the drain can be published twice).
> On an error or a failed batch the relay reopens the stream from the slot's last
> acknowledged position, so nothing after the failure is skipped (re-published rows are
> duplicates, as with any at-least-once relay).
>
> Per-aggregate order follows `id` order. Two transactions on the same aggregate that
> commit out of id order can be published out of commit order; serialise writes per
> aggregate if that matters.

### Schema Registry (Avro / Protobuf / JSON Schema)

Encode payloads in the Confluent wire format instead of JSON — a drop-in `serializer`:

```ts
import { SchemaRegistrySerializer } from "@eventferry/schema-registry";

const serializer = new SchemaRegistrySerializer({
  host: "http://localhost:8081",
  schemas: { "orders.created": { type: "AVRO", schema: orderCreatedAvsc } },
});

new Relay({ store, publisher, serializer }); // also works with PostgresStreamingRelay
```

### Tracing (W3C / OpenTelemetry)

End-to-end W3C trace propagation works on **both** sides without pulling a tracing package
into eventferry itself:

- **Producer side** — a `traceparent` captured at enqueue rides to the published message
  on every path (polling relay, notify-driven, streaming, SQL Server Service Broker /
  CDC). You wire it in via `publisher.tracer.inject` or the store's `tracing.inject`.
- **Consumer side** — `extractTraceContext(headers)` from `@eventferry/kafka/consume`
  parses the `traceparent` / `tracestate` headers your relay wrote, so a CONSUMER span
  can be started as the child of the producer's span.

```ts
import { propagation, context } from "@opentelemetry/api";

new PostgresStore({
  pool,
  tracing: { inject: (carrier) => propagation.inject(context.active(), carrier) },
});
```

### Consuming what eventferry produced

eventferry is publisher-only — your consumer is whatever you already use (kafkajs, `@confluentinc/kafka-javascript`, KafkaJS rebroadcast, Faust, …). Two helpers make the consumer side ergonomic:

- `decode(message, { decoder })` from `@eventferry/kafka/consume` normalizes the raw message shape (key, value, headers, offset, timestamp, partition) both kafkajs and confluent deliver. Built-in decoders: `json` (default), `utf8`, `none`, or a custom `(bytes) => V`.
- `extractTraceContext(headers)` parses the W3C `traceparent` / `tracestate` headers your relay's tracing wrote at enqueue, so you can start a CONSUMER span as the child of the producer's span.
- `defineOutbox(registry).decode(topic, bytes)` from `@eventferry/core` — the **same registry** you used to enqueue, used in reverse: JSON-parse + validate + return the typed payload. Throws `OutboxValidationError` if the topic is unknown or the payload doesn't match the schema. Use this when the consumer lives in the same monorepo as the producer.

```ts
import { Kafka } from "kafkajs";
import { decode, extractTraceContext } from "@eventferry/kafka/consume";
import { defineOutbox } from "@eventferry/core";
import { registry } from "./outbox-registry";

const events = defineOutbox(registry);                // no store — consumer side
const consumer = new Kafka({ brokers }).consumer({ groupId: "orders-worker" });
await consumer.connect();
await consumer.subscribe({ topic: "orders.created" });

await consumer.run({
  eachMessage: async ({ message }) => {
    // 1) Normalize the raw kafkajs/confluent shape.
    const m = decode(message, { decoder: "utf8" });
    // 2) Continue the W3C trace context the producer wrote (optional).
    const trace = extractTraceContext(message.headers);
    if (trace) startConsumerSpan(trace.traceId, trace.spanId);
    // 3) Typed + validated payload via the same registry as the producer.
    const event = await events.decode("orders.created", m.value!);
    //    ^? { orderId: string; total: number }
    await handle(event);
  },
});
```

### Consuming the DLQ

When a record exhausts `retry.maxAttempts` (or hits a `fatal` / `poison` / `fenced` error, or its payload fails to serialize), the relay calls `publishToDlq` and the message lands on `${topic}.dlq` (or your configured DLQ topic). The relay classifies every failure into a typed **`errorKind`** — one of `retriable`, `fatal`, `poison`, `backpressure`, `quota`, or `fenced` — which drives retry vs. DLQ vs. circuit-break decisions and lands on the DLQ headers. If the DLQ publish itself fails, the record stays `failed` and is retried after `retry.maxMs` rather than being marked `dead`. The DLQ message carries enriched headers:

- `dlq-reason` — `error.message`
- `dlq-error-class` — `KafkaJSProtocolError`, `RecordTooLargeException`, …
- `dlq-error-class` is good for **alert routing** without parsing the reason string
- `dlq-original-topic` — the topic this record was originally destined for
- `dlq-failed-at` — ISO timestamp
- `dlq-attempts` — how many tries the relay made before giving up
- `dlq-stack` (optional, opt-in) — truncated UTF-8 stack

Minimal DLQ consumer:

```ts
const dlqConsumer = new Kafka({ brokers }).consumer({ groupId: "dlq-handler" });
await dlqConsumer.subscribe({ topic: "orders.created.dlq" });

await dlqConsumer.run({
  eachMessage: async ({ message }) => {
    const m = decode(message);
    const reason = m.headers["dlq-reason"];
    const errClass = m.headers["dlq-error-class"];
    const failedAt = m.headers["dlq-failed-at"];

    // Route poison records to a human queue; quota / transient to a retry queue, etc.
    if (errClass === "KafkaJSProtocolError" && reason?.includes("MESSAGE_TOO_LARGE")) {
      await ticket.create({ title: `Oversized DLQ record from ${m.headers["dlq-original-topic"]}`, body: reason });
    } else {
      await retryQueue.put({ payload: m.value, attemptsSoFar: Number(m.headers["dlq-attempts"] ?? "0") });
    }
  },
});
```

### Observability

```ts
new Relay({
  hooks: {
    onBatchClaimed: (n) => metrics.gauge("outbox.batch", n),
    onPublished: (r) => metrics.increment("outbox.published"),
    onDead: (rec, err) => alert(`dead message ${rec.id}: ${err.message}`),
  },
});
```

Each published message carries `message-id`, `aggregate-type`, `aggregate-id`,
`content-type`, and (when present) `trace-id` headers.

### Retention

Published rows accumulate as `done`. Indexes exclude them so queries stay fast, but the
table grows; `purgeDone` batch-deletes old ones (run from your own cron):

```ts
await store.purgeDone({ olderThanMs: 7 * 24 * 60 * 60 * 1000 }); // older than 7 days
```

## Packages

| Package | What it is |
| --- | --- |
| [`@eventferry/core`](./packages/core) | DB- and broker-agnostic engine: relay loop, backoff, serializer, typed registry, `errorKind` taxonomy. Zero runtime deps. |
| [`@eventferry/postgres`](./packages/postgres) | PostgreSQL store, migration/trigger/publication SQL, `LISTEN/NOTIFY` waker, WAL streaming relay, retention. |
| [`@eventferry/mysql`](./packages/mysql) | MySQL 8.0.1+ / MariaDB 10.6+ store with `SKIP LOCKED` claim, strict per-aggregate ordering, and reaper. |
| [`@eventferry/mssql`](./packages/mssql) | SQL Server 2017+ / Azure SQL DB & Managed Instance store with `READPAST` claim, **Service Broker waker** for sub-second wake on-prem + Managed Instance, and reaper. |
| [`@eventferry/mssql-cdc-relay`](./packages/mssql-cdc-relay) | Optional sub-second waker for SQL Server driven by **Change Data Capture** — shipped as a separate package so the core MSSQL store stays CDC-free. |
| [`@eventferry/kafka`](./packages/kafka) | Kafka/Redpanda publisher over `kafkajs` and `confluent` drivers, with DLQ routing, typed auth, and a cheap `healthCheck()` reachability probe. |
| [`@eventferry/kafka-iam`](./packages/kafka-iam) | **AWS MSK IAM** helper — SASL/OAUTHBEARER auth provider you wire into the publisher when running against Amazon MSK. |
| [`@eventferry/schema-registry`](./packages/schema-registry) | Confluent Schema Registry serializer (Avro / Protobuf / JSON Schema), with typed basic + bearer auth. |
| [`@eventferry/all`](./packages/all) | Meta-package — installs & re-exports all of the above. `npm i @eventferry/all` for everything in one import. |

## FAQ

### Does eventferry work with Prisma, TypeORM, Drizzle, or Kysely?

Yes. eventferry takes a `pg` pool / client; it doesn't replace your ORM. Pass the underlying `pg.Client` your ORM is using inside its transaction to `store.enqueue(client, ...)` — the event is written in the same transaction as your ORM's writes.

### Why not just publish to Kafka after `db.commit()`?

That's the **dual-write problem**: a crash, a network blip, or a Kafka outage between the commit and the publish drops the event silently. The database thinks the order was placed; downstream services never hear about it. The outbox pattern (and eventferry) closes that window by writing the *intent to publish* atomically with the business data.

### How is this different from Debezium?

Debezium is a JVM-based CDC platform that tails the database log and publishes row changes to Kafka via Kafka Connect. It's powerful but operationally heavy: you run a Connect cluster, your events are row-level (not domain-level), and integration with Node.js services is indirect. eventferry is a **Node.js library** with a typed event registry — you publish *domain events* you define, no Kafka Connect to operate. For high throughput, eventferry can stream directly from Postgres WAL just like Debezium does.

### Does eventferry support exactly-once delivery?

To the broker, yes — you can enable a transactional (EOS) producer so a batch lands atomically in Kafka. End-to-end exactly-once is impossible without idempotent consumers: design consumers to dedupe on `messageId`.

### Can I use it with Redpanda instead of Kafka?

Yes. Redpanda is wire-compatible with the Kafka protocol; both `kafkajs` and `@confluentinc/kafka-javascript` drivers work unchanged.

### What about MySQL, SQL Server, or MongoDB?

The relay is database-agnostic — only the `OutboxStore` adapter is per-database. **PostgreSQL, MySQL / MariaDB, and SQL Server ship today** ([`@eventferry/postgres`](./packages/postgres), [`@eventferry/mysql`](./packages/mysql), [`@eventferry/mssql`](./packages/mssql)). **MongoDB** is the next adapter on the [roadmap](./ROADMAP.md), followed by CockroachDB, SQLite, Oracle, and DynamoDB.

### How much operational overhead does eventferry add?

One database table (`outbox`), one background process (the relay — runs in your existing Node.js service, no extra deployment), and a periodic retention job. The relay is horizontally scalable: run N instances, lock-free claim guarantees no double-publish.

### Is it production-ready?

Yes. eventferry ships with strict per-aggregate ordering, a crash-recovery reaper, retries with backoff + jitter, DLQ routing with a typed `errorKind` taxonomy, Schema Registry support, W3C trace propagation on both producer and consumer sides, and an integration test suite running against real **PostgreSQL, MySQL, MariaDB, SQL Server, and Redpanda** via Testcontainers — including an adversarial bug-hunt suite for the Postgres + MySQL stores. It is MIT-licensed and used in production.

## Roadmap

eventferry is built around a small, database-agnostic `OutboxStore` contract, so
every new database is just a new adapter. **PostgreSQL ✅**, **MySQL / MariaDB ✅**,
and **SQL Server ✅** ship today; **MongoDB** is next-up, with CockroachDB, SQLite,
Oracle, and DynamoDB on the horizon.

See **[ROADMAP.md](./ROADMAP.md)** for the full plan — architecture diagrams, the
per-database capability matrix, and phase-by-phase checklists — and the
**[23-page Wiki](https://github.com/SametGoktepe/eventferry/wiki)** for ops guides,
end-to-end recipes, and per-database tuning notes.

## Development

```bash
pnpm install
pnpm build
pnpm typecheck
pnpm test:run          # unit tests (fakes, no infra)
pnpm test:integration  # real Postgres / MySQL / MariaDB / SQL Server + Redpanda via Testcontainers (needs Docker)
```

## Contributing

Issues and pull requests are welcome. Run `pnpm test:run` and `pnpm typecheck` before
opening a PR; add a [changeset](https://github.com/changesets/changesets) for any
user-facing change.

## License

[MIT](./LICENSE) © Samet GOKTEPE
