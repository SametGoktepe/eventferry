---
title: "Transactional outbox in Node.js"
description: "Implement the transactional outbox pattern in Node.js and TypeScript with eventferry: the dual-write problem, relay, ordering and crash recovery."
---

# Transactional outbox in Node.js

eventferry implements the transactional outbox pattern for Node.js and TypeScript on PostgreSQL, MySQL / MariaDB and SQL Server, publishing to Kafka or Redpanda. This page explains the problem the pattern solves, the moving parts, and the invariants eventferry upholds. Read it once before the other pages: they assume you know which actor owns which step.

---

## The dual-write problem

You have a database transaction that changes business state (`INSERT INTO orders`). You also need to publish an event about that change (`orders.created` on Kafka). The naive approach, commit and then publish, has a real failure mode: the process can die between the two, and the broker never hears about an order that happened. The reverse, publish first and then commit, has the opposite failure: the broker hears about an order that the database then rejects.

The outbox pattern fixes this by writing the event **into the same database transaction** as the business change, into a dedicated table. Either both rows commit, or neither does. A separate process (the relay) reads the outbox table and publishes its rows to the broker, marking them as delivered when the broker acknowledges. If the relay dies mid-batch, rows it did not finish stay claimable and another instance picks them up after a visibility timeout.

The database is the source of truth: an event exists if and only if its transaction committed. Delivery from the outbox to the broker is **at-least-once**, with strict ordering per aggregate. See [Delivery guarantees](/delivery-guarantees) for the full contract.

---

## The moving parts

eventferry splits the work across a few roles. Each has a small surface and can be swapped independently.

| Part | Role | Built-in implementations |
| --- | --- | --- |
| **Store** | Owns the outbox table: enqueue inside your transaction, the claim query, and marking rows done, failed or dead. | `PostgresStore`, `MysqlStore`, `MssqlStore` |
| **Relay** | Orchestrates: claims a batch, hands it to the publisher, writes back the result. | `Relay` (core, polling), `PostgresStreamingRelay`, `MysqlBinlogRelay` |
| **Publisher** | Talks to the broker. Classifies errors and routes dead-lettered messages. | `KafkaPublisher` (over `kafkajs` or `@confluentinc/kafka-javascript`) |
| **Waker** | Optional. Tells the polling relay to claim now instead of waiting out the poll interval. | `PostgresNotifyWaker`, `MssqlServiceBrokerWaker`, `MssqlCdcWaker` |

The flow, in order:

1. Your application calls `store.enqueue(tx, { topic, aggregateType, aggregateId, payload })` inside its business transaction.
2. The outbox row commits together with the business change.
3. The relay claims due rows (`claimBatch`), serializes them, and calls `publisher.publish(messages)`.
4. On broker acknowledgement the relay calls `markDone`. On failure it calls `markFailed` with the next retry time, or `requeue` on producer backpressure.

### Store

Knows the SQL dialect, the schema, the indexes, and the claim query that survives concurrent relays without double-claiming. Anything that satisfies the `OutboxStore` interface from `@eventferry/core` drops in. The store does only persistence: it does not publish and it does not retry.

### Relay

The orchestrator. The core `Relay` polls every `pollIntervalMs` (default 200 ms) when idle and claims up to `batchSize` rows (default 100) per cycle. It knows nothing about Kafka: it sees a `Publisher` interface. Lower-latency options exist per database:

- **`Relay` + a waker.** `PostgresNotifyWaker` (`LISTEN/NOTIFY`), `MssqlServiceBrokerWaker` and `MssqlCdcWaker` wake the polling relay on insert. Polling stays on as a safety net and strict per-aggregate ordering is kept.
- **`PostgresStreamingRelay`.** Driven by logical replication (WAL). Lowest database load, but ordering is best effort when a retried failure lands after later rows of the same aggregate.
- **`MysqlBinlogRelay`.** The MySQL equivalent, driven by the row-based binlog, with the same ordering trade-off.

See [Postgres to Kafka](/postgres-to-kafka), [MySQL to Kafka](/mysql-binlog-to-kafka) and [SQL Server to Kafka](/sql-server-cdc-to-kafka) for each database.

### Publisher

`KafkaPublisher` wraps either `kafkajs` (pure JS) or `@confluentinc/kafka-javascript` (librdkafka). It classifies errors into an `errorKind` (`retriable`, `fatal`, `poison`, `backpressure`, `quota`, `fenced`), routes dead-lettered messages to your DLQ topic with enriched headers, and exposes hooks for tracing, logging and health checks. See [Kafka publisher](/kafka-publisher).

---

## Quick start in Node.js (PostgreSQL)

The pattern has three steps: create the table, enqueue inside your transaction, run a relay. For MySQL, SQL Server, installation and a runnable Docker example, see [Getting started](/getting-started).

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

If the `INSERT` fails or you `ROLLBACK`, the outbox row vanishes too. If the `COMMIT` succeeds, the event is durable: whatever happens to the relay next, it will reach Kafka at least once.

---

## Record lifecycle

Every outbox row moves through five states:

| Status | Meaning |
| --- | --- |
| `pending` | Committed, waiting for its first publish. |
| `processing` | Claimed by a relay; the publish is in flight. |
| `done` | Published and acknowledged by the broker. |
| `failed` | Publish failed; `next_retry_at` says when it is due again. |
| `dead` | Out of retries or failed terminally; routed to the DLQ topic if one is configured, otherwise parked in the table. |

Transitions:

- `pending` becomes `processing` when a relay claims it.
- `processing` becomes `done` when the broker acknowledges, or `failed` when the publish fails and a retry is scheduled.
- `failed` becomes `processing` again once the retry is due.
- `processing` rows whose relay died are claimable again after `claimTimeoutMs`.
- `processing` or `failed` becomes `dead` when retries are exhausted or the error is terminal (`fatal`, `poison`, `fenced`).
- `done` rows are removed later by `purgeDone` (you schedule it; `dead` rows are left in place).

Status codes are integers in the database (`pending=0, processing=1, done=2, failed=3, dead=4`); the TypeScript layer maps them to string literals.

---

## Per-aggregate ordering

A row is claimable only when it is the **head of its aggregate**: no earlier row (lower `id`) for the same `aggregateId` is still `pending`, `processing` or `failed`. In practice:

- At most one message per aggregate is in flight at a time, across all relays.
- A failed message holds back its successors until it succeeds or goes `dead`. `done` and `dead` rows do not block, so a poison message sent to the DLQ does not stall its aggregate forever.
- The `aggregateId` is the default Kafka message key (override it with `key`), so all events of one aggregate land on one partition.

Across different aggregates the relay parallelizes freely, so you can run many relay instances against one table.

---

## Crash recovery

Each claim stamps `claimed_at`. A row left in `processing` for longer than `claimTimeoutMs` (default 60 000 ms, on all three stores) is presumed orphaned by a dead relay and becomes claimable again. The reaper is part of the claim query itself, and the cutoff is computed on the database server, so application clock skew does not matter.

```ts
new PostgresStore({ pool, claimTimeoutMs: 120_000 });
```

> [!WARNING]
> Set `claimTimeoutMs` above your worst-case publish latency. If it expires while a slow but healthy relay is still publishing, the row is published twice. This is an at-least-once system, so consumers must be idempotent anyway (dedupe on the `message-id` header).

---

## Scaling

Claims use `SELECT ... FOR UPDATE SKIP LOCKED` (PostgreSQL, MySQL / MariaDB) or `READPAST` (SQL Server), so any number of relay instances can share one table. Each claims a disjoint set of rows without blocking the others, and per-aggregate ordering still holds.

---

## Delivery contract in short

Delivery from outbox to broker is at-least-once. The idempotent producer removes wire-level duplicates from producer retries, and an opt-in transactional producer (`transactional: true`) makes the broker hop atomic per batch (see [Transactions and EOS](/transactions-and-eos)). Neither makes the pipeline exactly-once end to end: duplicates remain possible after a claim timeout or a crash between broker ack and `markDone`, so consumers must deduplicate. Records that can never be published (`poison`, `fatal`) go to the dead-letter topic.

---

## Where next

- [Getting started](/getting-started): install, create the table, enqueue, run the relay
- [Delivery guarantees](/delivery-guarantees): the end-to-end contract
- [Postgres to Kafka](/postgres-to-kafka), [MySQL to Kafka](/mysql-binlog-to-kafka), [SQL Server to Kafka](/sql-server-cdc-to-kafka): per-database setup
- [Kafka publisher](/kafka-publisher): drivers, producer tuning, partitioning
- [Type-safe events](/type-safe-events): validated, typed enqueue and decode
- [Retries, backoff and Kafka error handling](/reliability-and-error-handling) and [Dead-letter queues](/dead-letter-queue)
- [Operations guide](/operations-guide): running multiple relays in production
