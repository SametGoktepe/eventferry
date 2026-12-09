---
title: "Packages: PostgreSQL, MySQL, SQL Server and Kafka adapters"
description: "Guide to the nine eventferry packages for a Node.js transactional outbox: core, Postgres, MySQL, SQL Server, CDC relay, Kafka, MSK IAM, Schema Registry."
---

# eventferry packages

eventferry is a small monorepo of focused packages, each on **independent SemVer**. Pick the ones you need. Every database driver and Kafka client (`pg`, `mysql2`, `mssql`, `kafkajs`, `@confluentinc/kafka-javascript`, `@kafkajs/confluent-schema-registry`, `aws-msk-iam-sasl-signer-js`) is a **peer dependency**, so your install footprint matches what you actually use. Current versions are on [npm](https://www.npmjs.com/org/eventferry).

---

## At-a-glance matrix

| Package | Role | Peer dependencies |
|---|---|---|
| [`@eventferry/core`](#eventferrycore) | Database- and broker-agnostic engine: `Relay`, types, `defineOutbox`, error taxonomy | none |
| [`@eventferry/postgres`](#eventferrypostgres) | `PostgresStore`, migration SQL, `LISTEN/NOTIFY` waker, WAL streaming relay | `pg` ^8; optional `pg-logical-replication` ^2 |
| [`@eventferry/mysql`](#eventferrymysql) | `MysqlStore`, migration SQL, binlog streaming relay | `mysql2` ^3; optional `@vlasky/zongji` ^0.6 |
| [`@eventferry/mssql`](#eventferrymssql) | `MssqlStore` (`READPAST` claims), migration SQL, Service Broker waker | `mssql` >=10 <13 |
| [`@eventferry/mssql-cdc-relay`](#eventferrymssql-cdc-relay) | Optional SQL Server waker driven by Change Data Capture | `@eventferry/core`, `@eventferry/mssql`, `mssql` >=10 <13 |
| [`@eventferry/kafka`](#eventferrykafka) | `KafkaPublisher`, admin, consume subpath, producer tuning | `kafkajs` ^2 and/or `@confluentinc/kafka-javascript` ^1 (both optional; install the one you use) |
| [`@eventferry/schema-registry`](#eventferryschema-registry) | Confluent Schema Registry serializer (Avro / Protobuf / JSON Schema) | optional `@kafkajs/confluent-schema-registry` ^3 |
| [`@eventferry/kafka-iam`](#eventferrykafka-iam) | AWS MSK IAM SASL/OAUTHBEARER helper | optional `aws-msk-iam-sasl-signer-js` ^1 |
| [`@eventferry/all`](#eventferryall) | Meta-package that re-exports everything above | none |

---

## `@eventferry/core`

The **DB-and-broker-agnostic** primitives. Everything else builds on this.

```bash
npm i @eventferry/core
```

**What you get:**
- `Relay` — the orchestrator. Claims a batch with `store.claimBatch`, publishes it with `publisher.publish`, then calls `store.markDone` / `markFailed` / `requeue`. Polls, and can also be woken by a `Waker`.
- `defineOutbox(registry)` — Standard Schema-based typed event registry. Same registry on producer + consumer sides.
- `OutboxStore`, `Publisher`, `Serializer`, `Waker`, `Logger` interfaces — what an adapter must satisfy.
- `PublishErrorKind` taxonomy — `retriable | fatal | poison | backpressure | quota | fenced`.
- `OutboxValidationError`, `OutboxRecord`, `PublishableMessage`, `PublishResult` types.
- `JsonSerializer` (the default), `ConsoleLogger`, `NoopLogger`.

**It comes with every adapter.** Zero runtime dependencies, pure JS / TS, runs anywhere Node 18+ runs.

**When NOT to use alone:** core has no store and no publisher. Pair it with a database adapter (`@eventferry/postgres`, `@eventferry/mysql` or `@eventferry/mssql`) and a publisher (`@eventferry/kafka`).

---

## `@eventferry/postgres`

PostgreSQL 13+ store and migration helpers.

```bash
npm i @eventferry/postgres pg
# Optional, for the streaming relay:
npm i pg-logical-replication
```

**What you get:**
- `PostgresStore` — the `OutboxStore` implementation. Batch claim via `FOR UPDATE SKIP LOCKED`, server-side-clock reaper for orphaned claims, `JSONB` payload / headers, `BIGINT` ids, `purgeDone`.
- `createMigrationSql(table)` — the table + indexes as a single SQL string. Run it via your existing migration tool (or just `pool.query`). Also `createNotifyTriggerSql`, `createPublicationSql` and `createRetentionIndexSql`.
- `PostgresStreamingRelay` — wakes on `INSERT` via `pgoutput` logical replication. Requires `wal_level=logical` on the cluster.
- `PostgresNotifyWaker` — middle ground: `LISTEN/NOTIFY` wakes the polling `Relay` so you skip the poll interval when nothing's pending. No cluster config required.

**When to use:**
- You're on PostgreSQL 13 or newer.
- You want lower event-to-broker latency than polling → `PostgresStreamingRelay` or `PostgresNotifyWaker`.

**When NOT:**
- Your DB is MySQL/MariaDB → use `@eventferry/mysql`; SQL Server → `@eventferry/mssql`.
- You're on a managed Postgres without the privileges for logical replication and want `PostgresStreamingRelay` → check what your provider allows first, or use `PostgresNotifyWaker`.

---

## `@eventferry/mysql`

MySQL 8.0.1+ / MariaDB 10.6+ store.

```bash
npm i @eventferry/mysql mysql2
# Optional, for the binlog relay:
npm i @vlasky/zongji
```

**What you get:**
- `MysqlStore` — batch claim via `SELECT ... FOR UPDATE SKIP LOCKED`, server-side-clock reaper for orphaned claims, `JSON` columns for payload / headers, `BIGINT AUTO_INCREMENT` ids, `purgeDone`.
- `createMigrationSql(table)` — DDL string, drop into your migration runner. Also `createRetentionIndexSql`.
- `MysqlBinlogRelay` — wakes from the ROW-mode binlog. Requires `binlog_format=ROW`, `binlog_row_image=FULL`, and `REPLICATION SLAVE` + `REPLICATION CLIENT` grants on the relay user. It does not persist its binlog position, so pass `startPosition` if you need to resume. See the [MySQL guide](/mysql-binlog-to-kafka).

**When to use:**
- You're on MySQL 8.0.1+ or MariaDB 10.6+ (both support `SKIP LOCKED`; older versions can't run the batch claim).
- You want a binlog-driven low-latency relay without setting up Debezium.

**When NOT:**
- Older MySQL (5.7, 8.0.0) or MariaDB <10.6 → no `SKIP LOCKED`. Consider upgrading first.
- You want full CDC of arbitrary tables → look at Debezium + Kafka Connect; eventferry's binlog relay only wakes on outbox inserts and is intentionally lighter weight (no Connect cluster). See [eventferry vs Debezium](/eventferry-vs-debezium).

---

## `@eventferry/mssql`

SQL Server 2016 SP1+, Azure SQL Database and Azure SQL Managed Instance store.

```bash
npm i @eventferry/mssql mssql
```

**What you get:**
- `MssqlStore` — batch claim with `READPAST`, strict per-aggregate ordering, visibility-timeout reaper, `purgeDone`.
- `createMigrationSql(table, { schema, useNativeJson })` — schema-qualified DDL. `useNativeJson: true` creates native `json` columns on SQL Server 2025+ and current Azure SQL Database.
- `createRetentionIndexSql` and `createServiceBrokerSetupSql` — retention index and Service Broker setup DDL.
- `MssqlServiceBrokerWaker` — low-latency wake from SQL Server Service Broker; no CDC required.

**When to use:** your application database is SQL Server. Full guide: [SQL Server to Kafka](/sql-server-cdc-to-kafka).

---

## `@eventferry/mssql-cdc-relay`

Optional SQL Server waker driven by Change Data Capture. A separate package so the core SQL Server store stays CDC-free.

```bash
npm i @eventferry/mssql-cdc-relay @eventferry/mssql mssql
```

**What you get:**
- `MssqlCdcWaker` — a `Waker` that tails the outbox's CDC change table and fires the relay's claim loop on each new LSN.
- `MssqlCdcRelay` — thin sugar over `new Relay({ store, publisher, waker })` that wires the CDC waker for you.
- `createCdcEnablementSql` — idempotent DDL to enable CDC and create the watermark table.
- LSN helpers (`compareLsn`, `lsnToHex`, `lsnFromHex`, `ZERO_LSN`) and the typed errors the waker raises (`MssqlCdcRetentionOverrunError`, `MssqlCdcCaptureDisabledError`, `MssqlCdcWatermarkMissingError`, `MssqlCdcUnsupportedEngineError`, `MssqlCdcReadOnlyReplicaError`, `MssqlCdcStuckError`; exported since 2.1.0).

**When NOT:** Azure SQL Database does not support this waker (see the [package README](https://github.com/SametGoktepe/eventferry/tree/main/packages/mssql-cdc-relay)). It also needs SQL Server Agent running. Use `MssqlServiceBrokerWaker` or plain polling there.

---

## `@eventferry/kafka`

The Kafka / Redpanda publisher.

```bash
npm i @eventferry/kafka

# Pick a driver:
npm i kafkajs                              # pure JS, zero native deps
# or:
npm i @confluentinc/kafka-javascript       # librdkafka, fine-grained tuning
```

**What you get:**
- `KafkaPublisher` — the `Publisher` interface implementation. Idempotent producer plus optional transactional (EOS) mode, error classification, DLQ enrichment, tracing hook, lifecycle hooks.
- Two drivers via the same surface — switch with `driver: "kafkajs" | "confluent"`. Options a driver cannot honour (e.g. `lingerMs` on kafkajs) log a one-time warning.
- `publisher.admin()`, `publisher.ensureTopics(specs, { growPartitions })`, and the `validateTopicsOnConnect` option.
- `publisher.healthCheck({ timeoutMs })` — cheap reachability probe for `/healthz` / `/readyz`.
- `@eventferry/kafka/consume` subpath — `decode(message, { decoder })`, `decodeHeaders` and `extractTraceContext(headers)` for the consumer side. A separate entry point, so importing it does not load the producer drivers.
- Power-user escape hatches: `rawProducerConfig` (librdkafka), `rawKafkaJsProducerConfig` (kafkajs), `customPartitioner`, `compressionLevel`.
- Producer-fenced restart with the optional `autoRecoverFromFence` flag.
- librdkafka stats hook (`onStats`, confluent driver).

**When to use:**
- Any time you want eventferry's outbox rows to land on a Kafka or Redpanda topic. Same package handles both — Redpanda speaks the Kafka protocol.

**Driver choice rule of thumb:**
- **`kafkajs`** — pure JS, no native build step, fine in Docker / Lambda / Alpine. Limited tuning surface (no `lingerMs`, `batchSize` etc.).
- **`confluent`** — pick when you need librdkafka tuning (queue buffer, compression level, stats). It wraps the native librdkafka client.

---

## `@eventferry/schema-registry`

Confluent Schema Registry serializer — Avro / Protobuf / JSON Schema in the Confluent wire format.

```bash
npm i @eventferry/schema-registry @kafkajs/confluent-schema-registry
```

**What you get:**
- `SchemaRegistrySerializer` — drop-in replacement for the default JSON serializer. Plug into `new Relay({ serializer })`.
- `subjectStrategy`: `TopicNameStrategy` (default) | `RecordNameStrategy` | `TopicRecordNameStrategy`.
- `schemas` / `keySchemas` — per-topic schema registration with idempotent caching.
- `serializeKey(record)` — Avro-encoded message keys when you configure `keySchemas` (call it from your own publish glue, not the relay).
- `autoRegister: false` — production registries where schemas are managed out-of-band (the equivalent of the Confluent client's `auto.register.schemas=false`).
- Auth: `{ type: "basic", username, password }` or `{ type: "bearer", token }` (`token` may be a function for rotation).

**When to use:**
- You're consuming with the Confluent JVM stack, kafka-streams, kafka-connect, or any client that expects the magic-byte + schema-id wire format.
- You want schema evolution checks (backwards / forwards compatibility) enforced by the registry.

**When NOT:**
- Your consumers read plain JSON. `defineOutbox(registry)` gives you typed payloads without a registry — see [Type-Safe Events](/type-safe-events).
- A non-Confluent registry (Apicurio, AWS Glue). Those need separate adapters; the wire format differs.

---

## `@eventferry/kafka-iam`

AWS MSK IAM (SASL/OAUTHBEARER over SigV4) helper. **Separate package** so the core Kafka surface stays AWS-free.

```bash
npm i @eventferry/kafka-iam aws-msk-iam-sasl-signer-js
```

**What you get:**
- `createMskIamSasl({ region })` returns a ready-to-use `sasl` block for `KafkaPublisher`.
- Process-local token cache with a configurable refresh-ahead window (`refreshAheadMs`, default 60 s on the 15-minute token lifetime).
- Concurrent refreshes share one in-flight signer call.
- After a transient signer failure, the next call retries cleanly.
- Custom `signer` injection for tests.
- Named profile (`awsProfile`) or assumed-role (`awsRoleArn`, `awsRoleSessionName`) credentials; the two are mutually exclusive.

**When to use:**
- AWS MSK with IAM auth enabled.

**When NOT:**
- Any non-MSK Kafka — MSK IAM is AWS-specific. For other OAuth setups, supply a `SaslOauthbearerConfig` with your own token provider. See [AWS MSK IAM](/aws-msk-iam).

---

## `@eventferry/all`

Meta-package. Installs and re-exports `core`, `postgres`, `mysql`, `mssql`, `mssql-cdc-relay`, `kafka`, `kafka-iam` and `schema-registry` from one import.

```bash
npm i @eventferry/all
```

**Naming.** Postgres and Kafka exports are re-exported flat. MySQL and SQL Server collide on names, so `@eventferry/all` renames them with a prefix:

| In `@eventferry/postgres` (flat) | MySQL | SQL Server |
|---|---|---|
| `createMigrationSql` | `createMysqlMigrationSql` | `createMssqlMigrationSql` |
| `createRetentionIndexSql` | `createMysqlRetentionIndexSql` | `createMssqlRetentionIndexSql` |
| `PurgeDoneOptions` | `MysqlPurgeDoneOptions` | `MssqlPurgeDoneOptions` |

`MysqlStore`, `MysqlBinlogRelay`, `MssqlStore` and `MssqlServiceBrokerWaker` keep their names. Import from the individual package if you want the unprefixed names.

**When to use:**
- Getting started, prototyping, or a single-service app where one `import { ... } from "@eventferry/all"` keeps things tidy.

**When NOT:**
- Production services that use a single database. Installing `@eventferry/all` adds every adapter to your dependency tree. Prefer the individual packages.

---

## Version compatibility

Every package follows **independent SemVer**, so a minor on `@eventferry/kafka` doesn't force a bump on `@eventferry/postgres`. Compatibility is encoded in each package's `package.json`:

- The adapters depend on `@eventferry/core` directly, and `@eventferry/kafka-iam` depends on `@eventferry/kafka`. Your package manager installs matching versions for you.
- `@eventferry/mssql-cdc-relay` lists `@eventferry/core` and `@eventferry/mssql` as peer dependencies, so install them alongside it.
- Native clients (`pg`, `mysql2`, `kafkajs`, ...) are peer dependencies. Optional ones are marked in `peerDependenciesMeta`, so you only install what you use.

Keep all `@eventferry/*` packages on the same major version, and treat npm / pnpm peer warnings as real: fix the alignment, don't ignore them. See [Migrations and Upgrades](/migrations-and-upgrades) when moving between majors.

---

## What's next

- **Configure your store** → [Postgres](/postgres-to-kafka), [MySQL](/mysql-binlog-to-kafka) or [SQL Server](/sql-server-cdc-to-kafka)
- **Configure the publisher** → [Kafka Publisher](/kafka-publisher)
- **Stitch them together with type safety** → [Type-Safe Events](/type-safe-events)
