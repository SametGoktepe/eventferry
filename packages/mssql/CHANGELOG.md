# @eventferry/mssql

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
