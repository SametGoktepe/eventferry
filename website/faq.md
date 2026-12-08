---
title: Transactional outbox FAQ
description: "Transactional outbox FAQ for eventferry: ORMs, publishing after COMMIT, exactly-once delivery, Redpanda, MongoDB, operations cost and production readiness."
---

# Transactional outbox FAQ

Common questions about eventferry: what it is, what it isn't, how it compares to alternatives, and recurring "should I…" judgment calls.

---

## What problem does eventferry solve?

The **dual-write problem**. You want to change business state in a database and emit an event about that change. Doing both naively (`commit; publish` or `publish; commit`) has a real failure mode: one side succeeds, the other doesn't, and your system becomes inconsistent.

eventferry implements the **transactional outbox pattern**: the event row commits with the business change inside the same transaction, and a separate relay publishes from the outbox table to Kafka or Redpanda. Either both rows commit, or neither does. Delivery to the broker is **at-least-once**, so consumers should be idempotent (see the exactly-once question below). The underlying pattern is explained in [Transactional Outbox in Node.js](/transactional-outbox-nodejs).

---

## When should I use eventferry?

You're a good fit if any of these are true:

- You write to PostgreSQL, MySQL / MariaDB or SQL Server and publish to Kafka or Redpanda in the same business operation, and the two must not disagree.
- You're already hitting the dual-write problem (lost events on crash).
- You want **strict per-aggregate ordering** without sharding or partition-assignment glue.
- You want **type-safe, validated payloads** from a registry shared by producer and consumer (see [Type-Safe Events](/type-safe-events)).
- You want a focused Node.js / TypeScript library instead of operating a JVM CDC platform.

Look elsewhere when:

- There is no database write to pair with the event, so there is no dual write to solve.
- You only need in-process events within one service.
- Your sink is something other than Kafka / Redpanda. The `Publisher` interface is pluggable, but only `@eventferry/kafka` ships today.
- You need exactly-once processing end to end. That needs idempotent consumers whatever you publish with.
- Debezium already runs well in your stack for the same path.

eventferry is publisher-only: it is not a broker, not a consumer framework, and not an ORM or migration tool.

---

## How is this different from Debezium?

Debezium reads the database's binlog/WAL with no application coupling, so your code doesn't know an event was emitted. eventferry's `enqueue` is an **explicit** call in your business handler: you choose what becomes an event and shape its payload.

| | eventferry | Debezium |
|---|---|---|
| Coupling to your code | Explicit `enqueue` call | None (reads the database log) |
| Payload shape | Whatever you write | Whatever the row looks like |
| Operational surface | A library inside your own process | A Kafka Connect cluster |
| Scaling unit | Run more relays | Run more Connect tasks |

Use Debezium when you want CDC of an existing schema unchanged. Use eventferry when you want to design domain events as a first-class concept. eventferry can still wake from the Postgres WAL or MySQL binlog for low latency. More detail: [eventferry vs Debezium](/eventferry-vs-debezium).

---

## Does it work with Prisma, TypeORM, Drizzle, Kysely or Knex?

Yes, provided your ORM lets you reach the driver-level transaction handle. `store.enqueue(tx, message)` needs the handle of the transaction your business writes run in:

- **PostgreSQL:** any object with `query(text, values)` that resolves to `{ rows }`, such as a `pg` client.
- **MySQL:** a `mysql2` connection (`query(sql, values)`).
- **SQL Server:** an `mssql.Transaction`.

Pass the one your ORM uses inside its transaction, and the event commits with your ORM's writes. If your ORM hides the raw driver handle, run the transaction on the driver directly, or wrap the ORM's raw-query function in a small object with that shape. There are no ORM-specific adapter packages.

---

## Why not just publish to Kafka after `COMMIT`?

A crash, network blip or broker outage between the commit and the publish drops the event silently: the database says the order exists, and nobody downstream hears about it. Publishing before the commit has the mirror problem: the broker can hear about a change that then fails to commit.

The outbox closes that window by committing the intent to publish together with the data.

---

## Is delivery exactly-once?

To the broker, it can be: enable the transactional producer (`transactional: true` with a stable `transactionalId`) and each batch lands atomically. See [Transactions and EOS](/transactions-and-eos).

End to end it is **at-least-once**. A crash after publishing but before a row is marked `done` republishes it, and a publish slower than `claimTimeoutMs` can be reclaimed and published twice. Consumers should dedupe on the `message-id` header. See [Delivery Guarantees](/delivery-guarantees).

---

## Does it work with Redpanda?

Yes. Redpanda speaks the Kafka protocol, and both drivers work unchanged. The integration suite runs against Redpanda.

---

## What about MongoDB or other databases?

The relay is database-agnostic; only the `OutboxStore` adapter is per database. PostgreSQL, MySQL / MariaDB and SQL Server ship today. MongoDB is next on the [roadmap](/roadmap), followed by CockroachDB, SQLite, Oracle and DynamoDB. You can also implement `OutboxStore` yourself.

---

## How much does it add to operations?

One table, one relay (which can run inside your existing service), and a periodic `purgeDone`. Relays scale horizontally with no coordination. See [Running the outbox relay in production](/operations-guide).

---

## Is it production-ready?

eventferry has strict per-aggregate ordering, crash recovery, classified retries, DLQ routing, Schema Registry support and end-to-end trace propagation. Beyond the unit tests, an integration suite runs on every pull request against real PostgreSQL, MySQL, MariaDB, SQL Server and Redpanda containers, including adversarial "bug hunt" suites for the Postgres and MySQL stores. Judge fit against your own requirements: the [operations guide](/operations-guide) has a pre-launch checklist.

---

## Can I have multiple outbox tables in the same database?

Yes. Pass any table name to `createMigrationSql` and to the store's `table` option:

```ts
const ordersStore = new PostgresStore({ pool, table: "outbox_orders" });
const usersStore = new PostgresStore({ pool, table: "outbox_users" });
```

Each gets its own relay. See [Running the outbox relay in production](/operations-guide) for the sharding pattern.

---

## Should I run the relay in the same process as my API, or separately?

Either works. **In-process** is simpler: your service starts, the relay starts, lifecycle is shared. Every replica can run a relay, because the stores' lock-free claims (`SKIP LOCKED` / `READPAST`) partition the work. A **separate process** isolates the publish load and lets you scale relays independently.

---

## Why so many `@eventferry/*` packages?

To match what you actually use. On Postgres with kafkajs you don't need `@eventferry/mysql`, the native `@confluentinc/kafka-javascript` client or the AWS signer. Peer dependencies and independent SemVer let you install only what you reach for. For prototyping, [`@eventferry/all`](https://www.npmjs.com/package/@eventferry/all) pulls everything in one shot. See [eventferry packages](/packages).

---

## Does it work with managed services (Aurora, Cloud SQL, RDS, MSK, Confluent Cloud)?

The relay only needs a normal database connection and a Kafka-protocol broker, so managed services work. The low-latency modes need extra configuration:

- **PostgreSQL:** `PostgresStreamingRelay` needs `wal_level=logical`, which on managed services is a parameter-group or flag change. `PostgresNotifyWaker` needs no cluster configuration.
- **MySQL:** `MysqlBinlogRelay` needs binlog enabled with `ROW` format and `FULL` row image.
- **MSK:** IAM auth via [AWS MSK IAM](/aws-msk-iam). Use `validateTopicsOnConnect` or provisioned topics to catch missing topics at startup.
- **Confluent Cloud:** SASL with an API key (see [Authentication and TLS](/authentication-and-tls)); use `autoRegister: false` with Schema Registry in production.

---

## Is the table schema versioned?

The outbox table schema ships with the package that creates it. [Migrations and Upgrades](/migrations-and-upgrades) lists schema changes between releases.

Your event payload schemas (the ones in `defineOutbox(registry)`) are versioned by **you**: eventferry doesn't enforce evolution rules. For registry-enforced compatibility, use [Schema Registry](/schema-registry).

---

## Why is the table called `outbox` by default?

It is the conventional name in the pattern's literature ([Pat Helland's "Life Beyond Distributed Transactions"](https://queue.acm.org/detail.cfm?id=3025012), Chris Richardson's [Microservices Patterns](https://microservices.io/patterns/data/transactional-outbox.html)). Pass `{ table: "your_name" }` to the migration helper and the store to change it.

---

## Where's the changelog?

Each package ships a `CHANGELOG.md` in its npm tarball and in the repository, for example [`packages/kafka/CHANGELOG.md`](https://github.com/SametGoktepe/eventferry/blob/main/packages/kafka/CHANGELOG.md). Releases are cut through Changesets.

---

## Can I use this from plain JavaScript?

Yes. The packages are TypeScript-first and ship compiled ESM and CommonJS builds. JS consumers work fine; you only lose compile-time type checking of your event schemas. Consumers in other languages (Go, Java, Python) are a good case for [Schema Registry](/schema-registry).

---

## Are there examples I can copy?

There is a runnable [PostgreSQL to Kafka example](https://github.com/SametGoktepe/eventferry/tree/main/examples/postgres-kafka) in the repository, and [Getting Started](/getting-started) walks through a setup step by step. The [integration test suite](https://github.com/SametGoktepe/eventferry/tree/main/packages/integration) exercises each supported database and broker against real containers; it needs Docker (`pnpm test:integration`).
