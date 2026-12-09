# eventferry vs pg-transactional-outbox

A short, fair comparison for launch threads and the docs. Sources:

- pg-transactional-outbox: its [library README](https://github.com/Zehelein/pg-transactional-outbox/blob/master/lib/README.md) and [root README](https://github.com/Zehelein/pg-transactional-outbox), its `lib/package.json`, and the npm registry and downloads API, all read on 2026-12-09.
- eventferry: this repo's `README.md` and `website/*.md`.

Numbers below are a snapshot from 2026-12-09. They go stale fast, so re-check them before quoting.

| | pg-transactional-outbox | eventferry |
| --- | --- | --- |
| npm weekly downloads (2026-12-01 to 12-07) | 6,047 | 10-41 per package (`@eventferry/core`: 35) |
| GitHub stars | 36 | 3 |
| First published | January 2023 (63 versions, latest 0.6.7, October 2026) | repo created June 2026 |
| License | MIT | MIT |

pg-transactional-outbox is the more established package by a wide margin. Say so if anyone asks.

## What each one is

**pg-transactional-outbox** implements both the **transactional outbox** and the **transactional inbox** pattern on PostgreSQL. Its README frames the goal as exactly-once *processing* with at-least-once *delivery*: the outbox stores outgoing messages in your transaction, and the inbox stores incoming messages exactly once so your handler marks them done only when it succeeds. It is **broker-agnostic**: you supply the message publisher, and the repo's example uses RabbitMQ. Per its README, the publisher you write is responsible for guaranteeing at-least-once delivery to the broker.

**eventferry** implements the **outbox side only**, on PostgreSQL, MySQL / MariaDB and SQL Server, and ships the publisher: a Kafka / Redpanda publisher over `kafkajs` or `@confluentinc/kafka-javascript`. It does not implement an inbox; consumers deduplicate on the `message-id` header themselves.

## Side by side

| | pg-transactional-outbox | eventferry |
| --- | --- | --- |
| Databases | PostgreSQL only (tested from 14; README says likely 12+) | PostgreSQL 13+, MySQL 8.0.1+ / MariaDB 10.6+, SQL Server 2016 SP1+ / Azure SQL |
| Broker | any; you write the publisher (RabbitMQ example) | Kafka / Redpanda only; publisher included |
| Patterns | outbox **and** inbox | outbox only |
| How it reads the table | polling listener, or a logical replication listener (`pgoutput`) | polling (`FOR UPDATE SKIP LOCKED`), plus a `LISTEN/NOTIFY` waker or a WAL streaming relay on Postgres; binlog streaming on MySQL; Service Broker / CDC wakers on SQL Server |
| Scaling | polling: many instances; replication: one instance per replication slot | polling: many relays on one table; streaming relays publish from the log and use the claim loop only for retries |
| Ordering | replication listener: sequential in commit order by default (a global mutex), on one instance per slot, with optional controllers to relax it (per-`segment` mutex, semaphore, full concurrency, or a mix per message); polling: its README notes order is by `created_at`, "which may not be unique" | polling relay: strict per-aggregate order across relays and retries (a row is claimable only when it heads its aggregate); streaming relays: best effort after a retried failure |
| Retries | max attempts, plus poisonous-message protection (counts started vs. finished attempts); both off by default for the outbox. Exponential backoff is described as an extension you add in the error handler | fixed / linear / exponential backoff with jitter, driven by a typed `errorKind` per failure |
| Dead letters | messages are marked abandoned in the table | rows go `dead` in the table and, if a DLQ topic is configured, are published to it with `dlq-*` headers |
| Cleanup | built-in scheduled cleanup of processed / abandoned / old messages | `purgeDone`, which you schedule |
| Setup | a CLI that generates SQL and `.env` files, or a `DatabaseSetup` helper; recommends separate DB roles for handler and listener | `createMigrationSql()` returns idempotent DDL you run yourself |
| Configuration | config objects or `TRX_*` environment variables | constructor options |
| Kafka-specific features | none built in | idempotent and opt-in transactional (EOS) producer, Confluent Schema Registry (Avro / Protobuf / JSON Schema), AWS MSK IAM, W3C trace headers |
| Typed payloads | message has `payload: object` plus `messageType`, `aggregateType`, `segment`, `concurrency` | optional typed registry validated with any Standard Schema library |
| Runtime dependencies | `pg`, `pino`, `async-mutex`, `pg-logical-replication` | core has none; drivers and Kafka client are peer dependencies |
| Integration tests | Testcontainers PostgreSQL, including resilience tests that stop and restart the container | Testcontainers PostgreSQL, MySQL, MariaDB, SQL Server and Redpanda, including adversarial suites for the Postgres and MySQL stores |

## When to pick which

Pick **pg-transactional-outbox** when:

- you want the **inbox** side too, so consuming services process each message exactly once against their own Postgres;
- your broker isn't Kafka (RabbitMQ, or anything you can write a publisher for);
- you're on PostgreSQL only, and want the more widely used, longer-lived package;
- you want per-message concurrency control on the replication listener.

Pick **eventferry** when:

- you publish to **Kafka or Redpanda** and want the publisher, retries, DLQ routing and Schema Registry handled rather than written;
- you're on **MySQL / MariaDB or SQL Server**, or several of the three;
- you want strict per-aggregate ordering while running **several polling relays** on one table;
- you need Kafka transactions (EOS) or MSK IAM.

## Wording for threads

If someone asks "why not pg-transactional-outbox?", something like:

> It's a good library, more established than mine, and it also does the inbox side, which eventferry doesn't. It's Postgres-only and broker-agnostic: you write the publisher. eventferry is narrower on the broker side (Kafka / Redpanda only) and broader on databases (Postgres, MySQL, SQL Server), and it ships the Kafka publisher with error classification, a DLQ, Schema Registry and EOS. If you're on Postgres and RabbitMQ, or want an inbox, use pg-transactional-outbox.
