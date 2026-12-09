---
title: eventferry vs Debezium vs other outbox libraries
description: "Compare eventferry with Debezium, pg-transactional-outbox, pg-boss, BullMQ, a hand-rolled outbox and publish-after-commit, and see when each fits a Node.js service."
---

# eventferry vs Debezium vs other outbox libraries

There are several reasonable ways to get events from your database to Kafka. This page lays out what each one is, and when eventferry fits better or worse.

## The short version

| Alternative | What it is | When eventferry fits better |
| --- | --- | --- |
| **Debezium / Kafka Connect** | JVM-based change data capture (CDC) that tails the database log. | You want a Node.js library rather than a Connect cluster, and domain events from a typed registry rather than raw row changes. eventferry can still stream from the Postgres WAL or MySQL binlog. |
| **pg-transactional-outbox** | Outbox and inbox library for PostgreSQL; you write the publisher. | You publish to Kafka or Redpanda, run MySQL or SQL Server, or want the Kafka publisher, DLQ and Schema Registry included. |
| **pg-boss / BullMQ** | Job queues on Postgres or Redis. | They run jobs; they don't publish to Kafka atomically with your business transaction. |
| **A hand-rolled outbox** | Your own table plus a polling worker. | You skip writing the parts that are easy to get wrong: concurrent claims, per-aggregate ordering, crash recovery, backoff, DLQ, Schema Registry, CDC. |
| **Publish after `COMMIT`** | `await db.commit(); await kafka.send()` | This is the dual-write problem itself: a crash between the two calls loses the event. |
| **Kafka transactions alone** | A transactional producer without an outbox. | Your database write is not part of the Kafka transaction, so you still need an outbox. |

## eventferry vs Debezium

Debezium reads the database's replication log (the Postgres WAL, the MySQL binlog, SQL Server CDC tables) and turns row changes into Kafka messages. It runs on Kafka Connect, a JVM service you deploy and operate next to your brokers. Debezium also ships an outbox event router, so you can run the outbox pattern on top of it: your service writes to an outbox table and Debezium publishes those rows.

eventferry does the same job from inside your Node.js process:

- **Where it runs.** eventferry is a set of npm packages. The relay can run inside your existing service or as a small worker; there is no Connect cluster to run.
- **What it publishes.** Your service enqueues domain events, optionally validated against a typed registry ([type-safe events](/type-safe-events)). eventferry does not capture changes to arbitrary tables; it publishes what you put in the outbox.
- **How it reads.** The default relay polls the outbox table with `FOR UPDATE SKIP LOCKED` (PostgreSQL, MySQL) or `READPAST` (SQL Server). For lower latency it can wake on Postgres `LISTEN/NOTIFY`, stream from the Postgres WAL or the MySQL binlog, or wake on SQL Server Service Broker or CDC. See [PostgreSQL to Kafka without Debezium](/postgres-to-kafka), [MySQL binlog to Kafka](/mysql-binlog-to-kafka) and [SQL Server CDC to Kafka](/sql-server-cdc-to-kafka).
- **Ordering.** The polling relay keeps strict per-aggregate order across any number of relays and retries. The streaming relays give that up when a retried failure lands after later rows of the same aggregate ([delivery guarantees](/delivery-guarantees)).

Pick Debezium when you need change data from many tables you don't control, your team is polyglot, or Kafka Connect already runs well in your stack. Pick eventferry when a Node.js / TypeScript service owns both the write and the event, and you'd rather ship a library than operate a JVM CDC platform.

## eventferry vs a typical outbox library

Most outbox libraries lock you to one Kafka client, only poll, and skip ordering, idempotency or crash recovery.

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

## eventferry vs pg-transactional-outbox

[pg-transactional-outbox](https://github.com/Zehelein/pg-transactional-outbox) is an established Node.js library for the outbox **and the inbox** pattern on PostgreSQL. It is broker-agnostic: you write the publisher (its example uses RabbitMQ), and it reads the outbox with a polling listener or a logical replication listener.

| | pg-transactional-outbox | eventferry |
| --- | --- | --- |
| Databases | PostgreSQL | PostgreSQL, MySQL / MariaDB, SQL Server |
| Broker | any; you write the publisher | Kafka / Redpanda; publisher included |
| Patterns | outbox and inbox | outbox only |
| Reading the table | polling, or logical replication | polling, plus `LISTEN/NOTIFY`, WAL or binlog streaming, Service Broker or CDC wakers |
| Ordering | replication listener: commit order by default, or per-segment or parallel controllers; one instance per slot | strict per aggregate across polling relays and retries |
| Failures | max attempts and poisonous-message protection; messages marked abandoned | typed `errorKind`, backoff with jitter, DLQ topic |
| Kafka features | none built in | EOS producer, Schema Registry, MSK IAM, trace headers |

Pick pg-transactional-outbox when you also want an inbox on the consuming side, your broker isn't Kafka, or you're on PostgreSQL only and prefer the more widely used package. Pick eventferry when you publish to Kafka or Redpanda, run MySQL or SQL Server, or want strict per-aggregate ordering with several relays on one table.

## eventferry vs pg-boss and BullMQ

pg-boss (on Postgres) and BullMQ (on Redis) are job queues: they schedule and run work, with retries. They are a good fit for background jobs. They don't publish to Kafka, and a BullMQ job written to Redis is not part of your SQL transaction, so it reintroduces the dual write. If what you need is "this event reaches Kafka if and only if my transaction committed", that is an outbox.

## Use eventferry when

- You write to PostgreSQL, MySQL / MariaDB or SQL Server and publish to Kafka or Redpanda in the same business operation, and the two must not disagree.
- You need strict per-aggregate ordering, retries and a DLQ without building them yourself.
- You want a focused Node.js / TypeScript library instead of operating a JVM CDC platform.

## Look elsewhere when

- There is no database write to pair with the event; there is no dual write to solve.
- You only need in-process events within one service.
- You need exactly-once processing end to end; that needs idempotent consumers whatever you publish with.
- Debezium already runs well in your stack for the same path.

## What eventferry is not

- **Not a broker or queue.** It bridges your database to Kafka / Redpanda; the broker does delivery.
- **Not a consumer framework.** It publishes. You consume with your own client; eventferry offers decode and tracing helpers, not a subscription loop. See [consuming events](/consuming-events).
- **Not an ORM or migration tool.** You bring the pool and the migration runner; eventferry gives you the SQL.

Ready to try it? [Getting started](/getting-started) has the install commands and a quick start for each database.
