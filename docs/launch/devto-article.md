---
title: Transactional outbox in Node.js without Debezium
published: false
description: The dual-write problem, the outbox pattern, and how to run it from a Node.js process with eventferry, with no Kafka Connect cluster.
tags: node, typescript, kafka, postgres
cover_image: [PLACEHOLDER: cover image URL, e.g. https://sametgoktepe.github.io/eventferry/og-image.png]
canonical_url: [PLACEHOLDER: remove this line, or set it if you publish on your own blog first]
---

<!--
Draft for dev.to / Hashnode. Not posted. Before publishing:
- [ ] Replace every [PLACEHOLDER] in this file (front matter included).
- [ ] dev.to front matter: keep `published: false` until you have proofread the rendered preview.
- [ ] Hashnode: paste the body without the front matter and set the same tags. If you post on both,
      set one as canonical (canonical_url) so search engines don't split the ranking.
- [ ] Every claim below comes from README.md, ROADMAP.md or website/*.md. If you add numbers
      (latency, throughput, users), they must come from a measurement you ran.
-->

Here is a bug that a lot of Node.js services ship with:

```ts
await db.query("INSERT INTO orders (id, total) VALUES ($1, $2)", [id, total]);
await producer.send({ topic: "orders.created", messages: [{ key: id, value: JSON.stringify({ id, total }) }] });
```

It works in every test. Then one day the process is killed between those two lines: a deploy, an OOM, a broker that is down for an hour. The order is in the database, and nobody downstream ever hears about it. Shipping doesn't ship, billing doesn't bill, and nothing logs an error, because nothing failed. The event just never existed.

This post walks through why that happens, the pattern that fixes it (the transactional outbox), and how to run that pattern from a plain Node.js process. I'll use [eventferry](https://github.com/SametGoktepe/eventferry), an MIT library I wrote for this, but the first half applies whatever you end up using.

## The dual-write problem

The code above writes to two systems, your database and Kafka, and there is no transaction that spans both. Every ordering of the two writes has a failure mode:

- **Commit, then publish.** If the process dies (or the publish fails) after `COMMIT`, the database says the order exists and the event is lost.
- **Publish, then commit.** If the transaction rolls back after the publish, you've announced an order that never happened.

The usual first fixes don't close the gap:

- **`try/catch` and retry in memory.** The retry state lives in the process that just died. A broker outage that outlasts your retries, or a restart, still loses the event.
- **Kafka transactions.** A transactional producer makes a batch of Kafka writes atomic, but your `INSERT` isn't part of that transaction. You're back to two systems.

This is the **dual-write problem**: two writes that must agree, with no shared transaction.

## The transactional outbox

The fix is to stop writing to two systems in the request path. Instead, you write the event **into your database, in the same transaction** as the business change, into a dedicated `outbox` table. Either both rows commit or neither does.

A separate process, the **relay**, reads committed outbox rows and publishes them to Kafka, marking each one done when the broker acknowledges it. If the relay crashes mid-batch, the rows it didn't finish are still in the table, and it (or another instance) picks them up again.

The database becomes the source of truth: an event exists if and only if its transaction committed. Delivery from the outbox to Kafka is **at-least-once**, so consumers must tolerate duplicates (more on that below).

## The usual answer: Debezium

If you search for "transactional outbox Kafka", most results point at [Debezium](https://debezium.io/). Debezium reads the database's replication log (the Postgres WAL, the MySQL binlog, SQL Server CDC tables) and turns row changes into Kafka messages. It ships an outbox event router, so your service writes to an outbox table and Debezium publishes those rows.

It's a good tool. It also runs on Kafka Connect, a JVM service you deploy, configure and operate next to your brokers. If your team already runs Connect, that cost is paid. If you're a Node.js team with a Postgres database and a Kafka cluster, it's a whole platform to adopt for one table.

## The other usual answer: roll your own

The first version of a hand-rolled outbox is about 30 lines: a table, a `setInterval`, a `SELECT ... WHERE status = 'pending'`, a `producer.send`, an `UPDATE`. The trouble is everything the first version doesn't handle:

- **Concurrent relays.** Run two instances and both pick up the same rows. You need `SELECT ... FOR UPDATE SKIP LOCKED` (or the equivalent) so each relay claims a disjoint set.
- **Ordering.** With concurrent relays and retries, `order.created` for one order can be published after `order.cancelled` for the same order. You need a rule that keeps one aggregate's events in sequence without serializing the whole table.
- **Crash recovery.** A relay that dies after claiming rows leaves them "in progress" forever unless something reclaims them.
- **Retries and poison messages.** A broker blip should be retried with backoff. A message that can never be published (too large, rejected by the broker) shouldn't be retried forever, and shouldn't block everything behind it.

None of these is hard alone. Together they're the part people get wrong, usually in production.

## Doing it from Node.js with eventferry

eventferry is a set of npm packages: a database- and broker-agnostic core, a store per database (PostgreSQL, MySQL / MariaDB, SQL Server), and a Kafka publisher. Here is the PostgreSQL version end to end.

```bash
npm i @eventferry/core @eventferry/postgres @eventferry/kafka pg kafkajs
```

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

If the `INSERT` fails or you `ROLLBACK`, the outbox row disappears with it. If the `COMMIT` succeeds, the event is durable in the database: whatever happens to the relay next, it is published at least once, or dead-lettered if it can never be published.

If you'd rather run it than read it, [`examples/postgres-kafka`](https://github.com/SametGoktepe/eventferry/tree/main/examples/postgres-kafka) starts Postgres and Redpanda with Docker: `docker compose up -d --wait && npm install && npm start` (needs Docker and Node.js 18+).

If you use an ORM (Prisma, TypeORM, Drizzle, Kysely, Knex), pass the driver-level transaction handle it uses to `store.enqueue`, and the event commits with your ORM's writes.

### What the relay does about the hard parts

Going back to the list above:

- **Concurrent relays.** Claims use `FOR UPDATE SKIP LOCKED`, so any number of relay instances can share one table without blocking each other or double-claiming.
- **Ordering.** A row is claimable only when it is the *head of its aggregate*: no earlier row for the same `aggregateId` is still pending, in flight or failed. At most one message per aggregate is in flight across all relays, and different aggregates still publish in parallel. The `aggregateId` is the default Kafka key, so one aggregate's events land on one partition.
- **Crash recovery.** Each claim stamps `claimed_at`. A row stuck in `processing` longer than `claimTimeoutMs` (default 60 s) is presumed orphaned and becomes claimable again. The cutoff is computed on the database server, so application clock skew doesn't matter.
- **Retries and poison messages.** The publisher classifies each failure into an `errorKind` (`retriable`, `fatal`, `poison`, `backpressure`, `quota`, `fenced`). Retriable errors back off (fixed, linear or exponential, with jitter). Fatal, poison and fenced records, and records out of retries, go to the dead-letter topic with `dlq-*` headers that say why. A dead row stops blocking its aggregate, so one bad message doesn't stall an order forever.

### Lower latency without Debezium

The default relay polls every 200 ms when idle. If that's too slow, there are two faster options on Postgres:

- **`LISTEN/NOTIFY` waker.** A trigger fires a `NOTIFY` on insert and the relay claims immediately. Polling stays on as a safety net, and strict per-aggregate ordering is kept. No server configuration beyond the trigger.
- **WAL streaming** (`PostgresStreamingRelay`). Reads the outbox table from the WAL through logical replication, the log Debezium reads too. It needs `wal_level = logical` and a publication, and it lowers database load, but ordering becomes best effort when a retried failure lands after later rows of the same aggregate.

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

MySQL has a binlog streaming relay, and SQL Server has Service Broker and CDC wakers. The docs have a guide per database: [PostgreSQL](https://sametgoktepe.github.io/eventferry/postgres-to-kafka), [MySQL](https://sametgoktepe.github.io/eventferry/mysql-binlog-to-kafka) and [SQL Server](https://sametgoktepe.github.io/eventferry/sql-server-cdc-to-kafka).

### Typed events

Optionally, declare each topic once with a [Standard Schema](https://standardschema.dev) validator (Zod, Valibot, ArkType). You get a typed `enqueue` for producers and a typed `decode` for consumers from the same registry:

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

await events.enqueue(client, "orders.created", {
  aggregateId: order.id,
  payload: { orderId: order.id, total: order.total },
});
```

A payload that fails validation throws inside your transaction, so it rolls back and nothing bad reaches the outbox.

### The consumer side

At-least-once means a consumer can see the same event twice: for example, if the relay publishes a batch and crashes before marking the rows done. eventferry sets a `message-id` header on every message; dedupe on it, or make the handler naturally idempotent. The optional transactional producer (`transactional: true`) makes each batch land atomically on the broker, but it can't make the database side exactly-once, so the consumer rule doesn't change.

eventferry doesn't own your consumer loop. You consume with your own Kafka client; `@eventferry/kafka/consume` has `decode` and trace-context helpers.

## When to use this instead of Debezium

Pick **Debezium** when:

- you need change data from many tables you don't control, not just events your service chooses to emit;
- your team is polyglot and wants one CDC platform for every service;
- Kafka Connect already runs well in your stack.

Pick **an in-process outbox library like eventferry** when:

- a Node.js / TypeScript service owns both the write and the event;
- you want domain events from a typed registry rather than raw row changes;
- you'd rather add an npm dependency and one table than operate a JVM service.

## When not to use it

Just as important:

- **There's no database write to pair with the event.** No dual write, no outbox needed. Publish directly.
- **The events never leave the process.** An in-process event emitter is enough.
- **You need exactly-once processing end to end.** No publisher can give you that; it takes idempotent consumers, whatever you publish with.
- **Debezium already does this job for you.** Don't run two systems for the same path.
- **Your database isn't PostgreSQL, MySQL / MariaDB or SQL Server.** MongoDB is next on the [roadmap](https://github.com/SametGoktepe/eventferry/blob/main/ROADMAP.md) but doesn't ship yet.
- **Your broker isn't Kafka or Redpanda.** The publisher is Kafka-protocol only.

## Wrapping up

The outbox pattern is small: one extra `INSERT` in your transaction and a process that drains a table. The work is in the edges: claiming under concurrency, ordering, crash recovery, retries and dead letters. Whether you use eventferry, Debezium or your own code, those are the questions to ask of it.

- Docs: https://sametgoktepe.github.io/eventferry/
- Repo: https://github.com/SametGoktepe/eventferry
- Comparison with Debezium and other options: https://sametgoktepe.github.io/eventferry/eventferry-vs-debezium

It's a young project, and I'd love feedback, especially from anyone who has run an outbox in production: [PLACEHOLDER: one sentence on what feedback you want most, e.g. "what did yours get wrong first?"].
