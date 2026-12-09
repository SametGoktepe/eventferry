# @eventferry/mysql

## 3.4.2

### Patch Changes

- a919240: The repository moved to the Eventferry organization. The package metadata now points to the new repository and docs site: `homepage` is https://eventferry.github.io/eventferry/, and `repository` and `bugs` point to https://github.com/Eventferry/eventferry. The previous docs address returns 404. The code is unchanged.
- Updated dependencies [a919240]
  - @eventferry/core@3.4.3

## 3.4.1

### Patch Changes

- 3066032: Make eventferry findable on npm: every package description now says "transactional outbox", and the new unscoped `eventferry` package re-exports `@eventferry/all` so `npm i eventferry` works. Also fixes two export names in the `@eventferry/all` README that did not exist (`createListenNotifyWaker` → `PostgresNotifyWaker`, `MysqlPollingWaker` → `MysqlBinlogRelay`).
- Updated dependencies [3066032]
  - @eventferry/core@3.4.2

## 3.4.0

### Minor Changes

- 208abf6: `MysqlBinlogRelay`: add `ssl` and `allowPublicKeyRetrieval` to `BinlogReplicationConfig`, both forwarded to the binlog connections. Since mysql2 3.23.1, a MySQL 8 `caching_sha2_password` user on plain TCP fails to connect with "...needs the server's RSA public key..." whenever the server's auth cache is cold. Connect over TLS with `ssl` (recommended), or opt in with `allowPublicKeyRetrieval: true` on a trusted network. Defaults are unchanged: no TLS, no key retrieval.

## 3.3.6

### Patch Changes

- f637125: `MysqlBinlogRelay` now honours `binlog.serverId` (and the pid-derived default). It was passed to the zongji constructor, which hands it to mysql2 as an ignored connection option, so every reader registered as replica server-id 1 and two readers on one MySQL server disconnected each other. It is now passed to `zongji.start()`, where zongji reads it.

## 3.3.5

### Patch Changes

- 6970756: Fix the high and medium findings from the full-repo review:

  - **core (relay):** `fatal`, `poison` and `fenced` errors are terminal (dead-lettered at once), as documented. A record whose payload fails to serialize is dead-lettered instead of failing the whole batch. If the DLQ publish itself fails, the record stays `failed` and is retried after `retry.maxMs` instead of being marked dead. A throwing or rejecting hook no longer breaks the tick. A failed `start()` stops the waker and disconnects the publisher, and a concurrent `start()` shares its outcome. `stop()` always runs every teardown step. A record no serializer can encode is marked dead instead of being retried as a DLQ outage.
  - **kafka:**
    - The kafkajs classifier unwraps `KafkaJSNumberOfRetriesExceeded`, treats connection, timeout and lock errors as retriable and SASL failures as fatal, and fixes several broker-code mappings.
    - The Confluent classifier treats `-188` and `ERR__UNKNOWN_TOPIC` as retriable.
    - kafkajs compression is sent as the codec number kafkajs expects.
    - The Confluent driver sends each topic separately, so one bad topic fails only its own messages.
    - `connect()` is idempotent and leaves no half-connected producer behind. Overlapping calls share one producer, so they cannot fence each other's transactional id.
    - Confluent results come back in input order.
    - A throwing tracer can no longer fail a publish.
    - After a failed fence recovery, the next `publish()` reconnects first.
    - Poison messages in a batch are isolated.
  - **kafka-iam:** `awsProfile` and `awsRoleArn` are honoured through the signer's profile and role functions; setting both throws. The OAUTHBEARER token lifetime is the absolute expiry in epoch ms, which librdkafka requires. `awsStsRegion` is deprecated and ignored.
  - **schema-registry:** a schema configured for the topic is used when no subject-level schema matches. Schema ids are cached separately for keys and values.
  - **postgres:**
    - The streaming relay restarts the replication stream after a failed batch or stream error, so unacknowledged commits are re-delivered instead of skipped.
    - A record that fails to serialize is handed to the retry loop, which dead-letters it, instead of failing and replaying its whole commit.
    - The NOTIFY waker reconnects after a dropped connection and wakes the relay once it is listening again. A connection whose `LISTEN` failed is closed.
    - Publication and channel names are case-folded, as Postgres does.
    - `markFailed` and `requeue` no longer touch rows that are already `done` or `dead`.
  - **mysql:** JSON columns are read as text and parsed once, so a JSON-string payload survives the round trip. Retry times are computed server-side, so they no longer depend on the client time zone. `markFailed` and `requeue` only touch live rows. A failed binlog batch is demoted to the polling retry path instead of being lost, and the demotion is retried with backoff through a database outage. zongji is asked for JSON text (`jsonStrings`), so 0.7+ works too.
  - **mssql:**
    - `enqueue` rejects values longer than their column instead of letting the driver silently truncate them.
    - `markFailed` and `requeue` only touch live rows.
    - `createServiceBrokerSetupSql` validates the service, contract and message-type names.
    - It enables the broker `WITH NO_WAIT` instead of `WITH ROLLBACK IMMEDIATE`. On a busy database the script now stops before creating anything; enable the broker in a maintenance window and re-run it.
  - **mssql-cdc-relay:** the waker no longer takes a session-owned `sp_getapplock`. A lock leaked by an error or cancel stayed on the pooled connection and silenced every other waker; the compare-and-set watermark update already settles races. `stop()` clears its shutdown timer, so the process can exit right away.

- Updated dependencies [6970756]
  - @eventferry/core@3.4.1

## 3.3.4

### Patch Changes

- 4c9ff9e: Fix five critical defects found in a full-repo review:

  - **kafka (Confluent driver):** `acks` / `compression` moved from every `send()` to the producer config. The `@confluentinc/kafka-javascript` compat layer rejects them on `send()` with `ERR__INVALID_ARG`, so the Confluent driver could not publish at all.
  - **mysql (binlog relay):** without `startPosition` the relay now really tails from end-of-log (`startAtEnd`); before, it dumped from the oldest binlog and republished every historical outbox INSERT. `start()` now resolves only once zongji has pinned its position, and ROTATE events update the filename (`binlogName`, not `nextBinlog`).
  - **mssql-cdc-relay:** `createCdcEnablementSql` now provisions exactly what `MssqlCdcWaker` reads — `[eventferry].[cdc_watermark] (capture_instance, last_lsn, updated_at)`, creating the schema and seeding the row at the capture instance's min LSN. Retention-overrun recovery now clamps the stored watermark, so the waker resumes instead of erroring every cycle. Peer ranges on `@eventferry/core` / `@eventferry/mssql` are now `^` instead of exact pins.
  - **mssql:** `mssql` is a required peer (it is imported statically), so npm 7+ / pnpm 8+ install it and `@eventferry/all` no longer crashes on import without it.
  - **postgres (streaming relay):** server keepalives are answered, so `wal_sender_timeout` no longer drops the connection; while idle the keepalive LSN is confirmed so the slot stops retaining WAL.

## 3.3.3

### Patch Changes

- 51e5359: MariaDB parity fix: `MysqlStore.rowToRecord` now defensively `JSON.parse`s `payload` and `headers` when the driver returns them as strings. MySQL 8 has a native JSON type and the `mysql2` driver auto-parses it; MariaDB exposes JSON as a `LONGTEXT` alias with a CHECK constraint, so the driver returns the raw string. Without the parse, consumers would see `payload: '{"x":1}'` (string) instead of `payload: { x: 1 }` (object). Belt and suspenders — works the same on both engines, and on any future engine that parses or doesn't.

  Caught by parametrizing the `mysql-store` integration suite over both MySQL 8 and MariaDB 10.11 — three previously-passing tests failed on MariaDB until the fix landed. Suite now passes on both.

  The package README gains a "Running on an older engine" section documenting the `UPDATE ... ORDER BY id LIMIT n` + claim-token fallback for shops stuck on MySQL 5.7 / MariaDB <10.6 (no `SKIP LOCKED`). Schema addition + full claim path with caveats. Not bundled because the throughput floor is lower than the SKIP LOCKED path; documented as an explicit workaround for legacy engines.

## 3.3.2

### Patch Changes

- Updated dependencies [715523f]
- Updated dependencies [fb0549d]
  - @eventferry/core@3.4.0

## 3.3.1

### Patch Changes

- 3c33f71: **chore: ship `CHANGELOG.md` inside the npm tarball**

  Previously, each package's `files` allowlist contained only `"dist"` (and `"sql"` for `@eventferry/postgres`), so the auto-generated `CHANGELOG.md` was never published. Users browsing the package on npmjs.com or unpacking the tarball couldn't see release notes — they had to navigate to the GitHub repo.

  This release adds `"CHANGELOG.md"` to the `files` array of every publishable package. Starting with this version, the per-version release notes are accessible:

  - Directly in `node_modules/@eventferry/<pkg>/CHANGELOG.md` after `npm install`
  - In the file listing on npmjs.com (under the "Code" / "Files" tab, depending on the npm UI)
  - Inside the tarball downloaded from `https://registry.npmjs.org/...`

  No code or API surface changes.

- Updated dependencies [3c33f71]
  - @eventferry/core@3.3.1

## 3.3.0

### Minor Changes

- cdc20cf: **feat: DLQ enrichment + backpressure runtime + quota multiplier — Tier 1 of the reliability gap closed**

  ### DLQ enrichment

  Records routed to the dead-letter queue now carry the full context an operator needs to triage:

  | Header                      | Set by    | Note                                                                                             |
  | --------------------------- | --------- | ------------------------------------------------------------------------------------------------ |
  | `original-topic`            | relay     | already existed                                                                                  |
  | `dlq-reason`                | publisher | already existed (`error.message`)                                                                |
  | `dlq-failed-at`             | publisher | already existed (ISO timestamp)                                                                  |
  | `dlq-error-class`           | publisher | **new** — `error.name` / constructor name                                                        |
  | `dlq-attempts`              | relay     | **new** — string-encoded `attempts` count                                                        |
  | `dlq-original-aggregate-id` | relay     | **new** — for joining with business state                                                        |
  | `dlq-original-message-id`   | relay     | **new** — for dedup / idempotency lookups                                                        |
  | `dlq-error-stack`           | relay     | **new** — opt-in via `DlqConfig.includeStackTraces`, truncated to `maxStackBytes` (default 4 KB) |

  ```ts
  new Relay({
    store,
    publisher,
    dlq: { topic: "orders.dlq", includeStackTraces: true, maxStackBytes: 4096 },
  });
  ```

  ### Backpressure runtime behavior

  When the driver classifies a failure as `errorKind: "backpressure"` (client-side producer queue full), the relay no longer treats it like a regular retriable failure. Instead:

  - The record is re-queued via the new `OutboxStore.requeue(id, retryAt)` method,
  - `attempts` is **not incremented** — the buffer being full is a "slow down" signal, not the record's fault,
  - The retry is scheduled `RetryConfig.backpressureDelayMs` ms ahead (default 1000 ms).

  Stores that don't implement `requeue` fall back to `markFailed` (with attempts++); both `@eventferry/postgres` and `@eventferry/mysql` ship a real implementation.

  ### Quota multiplier

  When the driver classifies a failure as `errorKind: "quota"` (broker `THROTTLING_QUOTA_EXCEEDED`), the scheduled retry delay is multiplied by `RetryConfig.quotaMultiplier` (default 5) so the producer gives the broker breathing room. Quota failures DO count as attempts — after the budget is exhausted the record routes to DLQ + `dead`.

  ### New / changed types

  - `RetryConfig` gains `backpressureDelayMs?` and `quotaMultiplier?`.
  - `DlqConfig` gains `includeStackTraces?` and `maxStackBytes?`.
  - `OutboxStore.requeue?(recordId, retryAt)` is a new **optional** method. Stores without it fall through to `markFailed`.

  ### Backward compatibility

  Pure-additive everywhere. Default behavior matches the prior release:

  - A `RetryConfig` without `backpressureDelayMs` uses 1000 ms (sensible default).
  - A `DlqConfig` without `includeStackTraces` keeps DLQ messages small (default off).
  - An `OutboxStore` without `requeue` falls back to `markFailed` — same as before, just with a documented quirk.

  This closes the last three Tier 1 items in `docs/kafka-gap-analysis/reliability.md`. Phase A reliability surface is now ~100% complete.

### Patch Changes

- Updated dependencies [cdc20cf]
  - @eventferry/core@3.3.0

## 3.2.1

### Patch Changes

- 9beb3e2: **chore: migrate to independent versioning (Astro pattern)**

  Fixes the major-version inflation that produced four consecutive surprise majors (`1.0.4 → 2.0.0`, `2.0.0 → 3.0.0`, `3.0.0 → 4.0.0 corrected to 3.1.0`, `3.1.0 → 4.0.0 corrected to 3.2.0`) from changesets whose frontmatter only asked for `minor`.

  **Root cause** (cited in [changesets/changesets#1759](https://github.com/changesets/changesets/issues/1759) and [docs/decisions.md](https://github.com/changesets/changesets/blob/main/docs/decisions.md)): the adapters listed `@eventferry/core` as a `peerDependency` with `workspace:*`. Changesets' documented rule is that an internal bump of a peer forces a major bump on the dependent — and the `fixed: [["@eventferry/*"]]` group reconciler then propagated that major across every package in the group.

  **Fix** (exactly the [Astro config](https://github.com/withastro/astro/blob/main/.changeset/config.json)):

  1. `.changeset/config.json` — drop `fixed`, set `linked: []`, enable
     `___experimentalUnsafeOptions_WILL_CHANGE_IN_PATCH.onlyUpdatePeerDependentsWhenOutOfRange: true`.
  2. Move `@eventferry/core` from `peerDependencies` to `dependencies` in
     `@eventferry/postgres`, `@eventferry/mysql`, `@eventferry/kafka`, and
     `@eventferry/schema-registry`. External user-facing peers (`pg`,
     `mysql2`, `kafkajs`, `@confluentinc/kafka-javascript`,
     `@kafkajs/confluent-schema-registry`) stay unchanged.

  **Effect on releases.** Packages now evolve at independent semver tempos: a `core: minor` changeset produces `core@3.3.0` alongside `postgres@3.2.1` (patch, from "Updated dependencies"). No more major surprises. No more manual force-push corrections.

  **Effect on consumers.** Pure-additive at the install boundary: `npm i @eventferry/kafka` now resolves `@eventferry/core` automatically (it's a regular dep). Previously consumers had to install it themselves as a peer; the typical flow already did this. No source-code changes required.

- Updated dependencies [9beb3e2]
  - @eventferry/core@3.2.1

## 3.2.0

### Patch Changes

- @eventferry/core@3.2.0

## 3.1.0

### Patch Changes

- Updated dependencies [da39b08]
  - @eventferry/core@3.1.0

## 3.0.0

### Patch Changes

- Updated dependencies [f0c7483]
  - @eventferry/core@3.0.0

## 2.0.0

### Minor Changes

- 0085bb1: **feat: MySQL & MariaDB support — `@eventferry/mysql`**

  eventferry now ships with first-class MySQL support, in lockstep parity with the Postgres adapter. If you write to MySQL and publish to Kafka/Redpanda, you can stop hand-rolling the dual-write fix.

  **What you get**

  - **`MysqlStore`** — the same `OutboxStore` contract as `@eventferry/postgres`, ported to MySQL **8.0.1+** and MariaDB **10.6+**. Lock-free claim via `SELECT … FOR UPDATE SKIP LOCKED`, **strict per-aggregate ordering** under concurrent relays (same NOT-EXISTS head guard as Postgres), and a **crash-recovery reaper** so a relay crash between claim and ack never orphans rows.
  - **`createMigrationSql`** — idempotent DDL for the outbox table (InnoDB + utf8mb4 + `DATETIME(3)` + native `JSON` columns). One call, you're set.
  - **`MysqlBinlogRelay`** — a CDC streaming relay that tails the MySQL **binary log** (row-based) via the optional `@vlasky/zongji` peer dep. This is the MySQL analogue of `PostgresStreamingRelay` over WAL, and the same mechanism Debezium uses — but as a Node.js library, not a JVM cluster. Drops latency from "one poll interval" to a few milliseconds and lets you go after high-throughput workloads.
  - **`purgeDone`** — batched retention of published rows, same shape as the Postgres adapter (`DELETE … ORDER BY id LIMIT`).

  **Quick start**

  ```bash
  npm i @eventferry/mysql @eventferry/core mysql2
  ```

  ```ts
  import mysql from "mysql2/promise";
  import { MysqlStore, createMigrationSql } from "@eventferry/mysql";

  const pool = mysql.createPool({ host, user, password, database });
  await pool.query(createMigrationSql("outbox"));

  const store = new MysqlStore({ pool });

  // Inside your business transaction:
  await store.enqueue(conn, {
    topic: "orders.created",
    aggregateType: "order",
    aggregateId: order.id,
    payload: { orderId: order.id, total: order.total },
  });
  ```

  Hand the store to the core `Relay` and you have at-least-once event publishing with retries, DLQ routing, and strict per-aggregate ordering. For CDC mode (binlog), see the binlog section in [`@eventferry/mysql` README](./packages/mysql/README.md).

  **Caveats (be honest)**

  - **No native low-latency waker** — MySQL has no `LISTEN/NOTIFY` analogue. Either use the binlog relay, or tune the poll interval down (e.g. 100ms).
  - **`@vlasky/zongji` is an optional peer** — only required if you actually use `MysqlBinlogRelay`. You'll get a clear runtime error if you forget it.
  - **Older MySQL versions are not supported** — `FOR UPDATE SKIP LOCKED` is hard-required; pre-8.0.1 / pre-MariaDB-10.6 would serialize on every claim.
  - **Binlog server config** is the user's responsibility — `binlog_format=ROW`, `binlog_row_image=FULL`, and a user with `REPLICATION SLAVE` + `REPLICATION CLIENT` grants. README has the full snippet.

  **Roadmap status**

  This closes the **MySQL / MariaDB** row on [ROADMAP.md](./ROADMAP.md) (Phase 1). Next up: SQL Server, then MongoDB.

### Patch Changes

- @eventferry/core@2.0.0
