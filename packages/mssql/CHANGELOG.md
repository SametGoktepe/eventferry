# @eventferry/mssql

## 1.2.6

### Patch Changes

- a919240: The repository moved to the Eventferry organization. The package metadata now points to the new repository and docs site: `homepage` is https://eventferry.github.io/eventferry/, and `repository` and `bugs` point to https://github.com/Eventferry/eventferry. The previous docs address returns 404. The code is unchanged.
- Updated dependencies [a919240]
  - @eventferry/core@3.4.3

## 1.2.5

### Patch Changes

- bb09be7: Fix the ESM builds under plain Node. `mssql` is CommonJS, so `import * as mssql` gave a namespace without `Request`, `ConnectionPool` or the type helpers, and `MssqlStore.enqueue` threw `mssql.Request is not a constructor` (likewise `MssqlCdcWaker` and `MssqlServiceBrokerWaker`). Both packages now use the default import, which works in the ESM and CJS builds. CommonJS consumers were not affected.

## 1.2.4

### Patch Changes

- c416e9d: Fix SQL Server deadlocks (error 1205) when several relays share one outbox table. Before this, concurrent relays regularly had `claimBatch` or `markDone` chosen as the deadlock victim. A failed `markDone` left a published row in `processing`, and the reaper later published it again.

  - `claimBatch` now updates its claim CTE directly. The join back to the table read rows with `UPDLOCK` but without `READPAST`, so two claimers waited on each other's rows.
  - `markDone` now seeks the acked ids (`FORCESEEK`) instead of scanning the table, so it no longer waits on rows that a concurrent `claimBatch` holds.

  The shared conformance kit in `@eventferry/integration` found both deadlocks, and it now runs eight concurrent relays against SQL Server 2022.

## 1.2.3

### Patch Changes

- 3066032: Make eventferry findable on npm: every package description now says "transactional outbox", and the new unscoped `eventferry` package re-exports `@eventferry/all` so `npm i eventferry` works. Also fixes two export names in the `@eventferry/all` README that did not exist (`createListenNotifyWaker` → `PostgresNotifyWaker`, `MysqlPollingWaker` → `MysqlBinlogRelay`).
- Updated dependencies [3066032]
  - @eventferry/core@3.4.2

## 1.2.2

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

## 1.2.1

### Patch Changes

- 4c9ff9e: Fix five critical defects found in a full-repo review:

  - **kafka (Confluent driver):** `acks` / `compression` moved from every `send()` to the producer config. The `@confluentinc/kafka-javascript` compat layer rejects them on `send()` with `ERR__INVALID_ARG`, so the Confluent driver could not publish at all.
  - **mysql (binlog relay):** without `startPosition` the relay now really tails from end-of-log (`startAtEnd`); before, it dumped from the oldest binlog and republished every historical outbox INSERT. `start()` now resolves only once zongji has pinned its position, and ROTATE events update the filename (`binlogName`, not `nextBinlog`).
  - **mssql-cdc-relay:** `createCdcEnablementSql` now provisions exactly what `MssqlCdcWaker` reads — `[eventferry].[cdc_watermark] (capture_instance, last_lsn, updated_at)`, creating the schema and seeding the row at the capture instance's min LSN. Retention-overrun recovery now clamps the stored watermark, so the waker resumes instead of erroring every cycle. Peer ranges on `@eventferry/core` / `@eventferry/mssql` are now `^` instead of exact pins.
  - **mssql:** `mssql` is a required peer (it is imported statically), so npm 7+ / pnpm 8+ install it and `@eventferry/all` no longer crashes on import without it.
  - **postgres (streaming relay):** server keepalives are answered, so `wal_sender_timeout` no longer drops the connection; while idle the keepalive LSN is confirmed so the slot stops retaining WAL.

## 1.2.0

### Minor Changes

- cca1747: Two previously-deferred SQL Server features land in PR #41:

  **`MssqlServiceBrokerWaker` + `createServiceBrokerSetupSql`** in `@eventferry/mssql` — Service Broker-driven sub-second wake for the polling Relay. Opt-in (the core polling path is unchanged). Setup SQL is idempotent and refuses to run on Azure SQL Database (`EngineEdition = 5`) where Service Broker is unsupported per Microsoft Learn — the waker constructor auto-probes the engine at start and throws a clear error pointing operators to the polling fallback. The waker uses a DEDICATED `mssql.ConnectionPool` so the main pool never blocks on `WAITFOR (RECEIVE ...)`. The setup helper provisions the initiator + target queues, the activation-procedure-driven cleanup that prevents `sys.conversation_endpoints` from growing unbounded (Rusanu's leak fix), and the AFTER INSERT trigger that drops a wakeup per statement (not per row).

  **New package `@eventferry/mssql-cdc-relay`** at 0.1.0 — Change Data Capture-driven `Waker`. Reads `sys.fn_cdc_get_max_lsn()` on a small poll loop and wakes the core Relay when the LSN advances past the persisted watermark. Watermark is stored in a tiny table (`<schema>.<watermarkTable>`) keyed by `capture_instance`, holding the last-processed `BINARY(10)` LSN. `createCdcEnablementSql({ table, schema, captureInstance, watermarkSchema, watermarkTable })` emits the idempotent `EXEC sys.sp_cdc_enable_db` + `EXEC sys.sp_cdc_enable_table` + watermark table DDL. Failure modes surface as typed errors (`CdcNotEnabledError`, `CdcRetentionExceededError`, `WatermarkBelowMinLsnError`, `CdcCaptureJobStoppedError`) — the waker NEVER throws into the relay's claim loop. **Azure SQL Database is unsupported** (CDC requires SQL Server Agent, unavailable there); Azure SQL Managed Instance and on-prem SQL Server 2008+ work.

  **`@eventferry/all`** meta-package now installs and re-exports **every** `@eventferry/*` package — adding `@eventferry/mssql-cdc-relay` and `@eventferry/kafka-iam` alongside the prior set (core + postgres + mysql + mssql + kafka + schema-registry). Cross-adapter name collisions resolve via the existing `Mysql*` / `Mssql*` prefix convention. The optional native peers (`pg`, `mysql2`, `mssql`, `kafkajs` or `@confluentinc/kafka-javascript`, `@kafkajs/confluent-schema-registry`, `aws-msk-iam-sasl-signer-js`) remain optional — install only the ones for the engines and brokers you use.

  The Phase A design (3 lenses: correctness, concurrency, edge-cases) caught **45 bugs across 17+12+16** issues that were folded into the final implementation. The integration suite still uses the original 17 MSSQL tests from PR #41 — broker waker + CDC integration testing requires special container configuration (Service Broker enabled, SQL Server Agent running) and is tracked as a follow-up.

## 1.1.0

### Minor Changes

- 4c6b0d0: New `@eventferry/mssql` package: a Microsoft SQL Server outbox store for SQL Server 2016 SP1+ (Azure SQL Database, Azure SQL Managed Instance, and on-prem), bringing the same transactional outbox semantics the Postgres and MySQL stores ship with to the SQL Server family. The claim path is the canonical `READCOMMITTEDLOCK + READPAST + UPDLOCK + ROWLOCK` hint stack — concurrent workers skip rows already locked by a peer rather than blocking, and strict head-of-aggregate ordering is preserved so a per-`aggregate_id` stream never reorders under contention; the server-side reaper uses `DATEADD`/`SYSUTCDATETIME` so claim-expiry math runs on the database clock rather than the caller's. `createMigrationSql` accepts a schema qualifier (default `dbo`) and a `useNativeJson` opt-in that switches the payload column to the native `json` type on SQL Server 2025+ while keeping `nvarchar(max)` as the safe default for older targets. `BIGINT` ids are returned as strings to match the tedious driver's convention and avoid the JS-number precision cliff at 2^53. One bug worth calling out from the integration suite: `markFailed(null, 'failed')` would `TypeError` on the lease-clear path and a retry loop would instantly re-claim the same row — fixed before the first tag. v1 ships polling only; a CDC streaming relay is deferred to a separate package so this one stays a drop-in peer of the existing SQL stores. Covered by 38 unit tests plus the integration suite running against a real SQL Server 2022 container via testcontainers.
