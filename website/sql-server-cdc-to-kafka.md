---
title: SQL Server CDC to Kafka in Node.js
description: Publish SQL Server and Azure SQL outbox events to Kafka from Node.js, with READPAST claims and low-latency Service Broker or CDC wake-ups.
---

# SQL Server CDC to Kafka in Node.js

If you are searching for "SQL Server CDC to Kafka", here is what eventferry does and does not do. It is a **transactional outbox**: your application writes an event row to an outbox table in the same SQL Server transaction as the business change, and a relay publishes those rows to Kafka or Redpanda. It is not a generic change-capture tool: it does not stream arbitrary tables' row changes the way Debezium does.

- **`MssqlStore`** in `@eventferry/mssql` is the outbox store. It works on SQL Server 2016 SP1+, Azure SQL Database and Azure SQL Managed Instance, and claims rows with `READPAST` so several relays can run side by side.
- **`MssqlServiceBrokerWaker`** (also in `@eventferry/mssql`) wakes the relay with sub-second latency using Service Broker.
- **`MssqlCdcWaker`** in `@eventferry/mssql-cdc-relay` wakes the relay using SQL Server **Change Data Capture** on the outbox table. CDC is only a wake signal here. The outbox table stays the source of truth, and polling stays on as a safety net.

Delivery is at-least-once end to end. See [Delivery Guarantees](/delivery-guarantees). The rest of this page covers the store first, then the [CDC waker](#cdc-waker-mssql-cdc-relay).

---

## Install

```bash
npm i @eventferry/mssql @eventferry/core mssql
```

`mssql` (`^10 || ^11 || ^12`) is a peer dependency. You create and connect your own pool and hand it to the store. Node.js 18+.

---

## Why SQL Server 2016 SP1+ specifically

The adapter targets **SQL Server 2016 SP1 at compatibility level 130, or any current Azure SQL Database / Managed Instance**. It relies on these features:

- **`OPENJSON`** — `markDone` acks a whole batch with a single `UPDATE` against a JSON array of ids parsed by `OPENJSON`.
- **Filtered indexes** — the claim index (`IX_<table>_claim_ready`) is filtered on `status IN (0, 1, 3)`, so the planner only walks open rows and not retained `done` rows.
- **`ISJSON` CHECK constraints** — `payload` and `headers` are `NVARCHAR(MAX)` with `CHECK (ISJSON(col) = 1)`. The engine rejects malformed JSON at write time, so a bad call site fails the business transaction instead of poisoning the outbox.
- **`DATETIME2` + `SYSUTCDATETIME()`** — timestamps are `DATETIME2(3)` and the reaper cutoff is computed server-side with `DATEADD(MILLISECOND, …, SYSUTCDATETIME())`, so application clock skew is not in the loop.

---

## Migration

```ts
import { createMigrationSql } from "@eventferry/mssql";

await pool.request().batch(createMigrationSql("outbox"));
```

Signature:

```ts
createMigrationSql(
  table = "outbox",
  opts?: { schema?: string; useNativeJson?: boolean },
): string;
```

The batch has independently guarded blocks: `IF OBJECT_ID(N'[schema].[table]', N'U') IS NULL` guards `CREATE TABLE`, and each index (`IX_<table>_agg_id_id`, `IX_<table>_claim_ready`, `IX_<table>_done_processed_at`) is guarded by its own `sys.indexes` check.

**Idempotency.** Each object is guarded independently, so a partial deployment (table created by a DBA script, indexes missed) is repaired by re-running the migration. There are no `2714 object already exists` errors and no dropped data.

### `schema` option (default `"dbo"`)

The `OBJECT_ID` guard and every `CREATE` are fully `[schema].[table]`-qualified. Without qualification, a non-`dbo` default schema (Azure AD logins, contained DB users) would make the guard inspect `dbo.outbox` while `CREATE` lands in the connection's default schema.

`schema` and `table` are validated by `assertIdent` (`/^[a-zA-Z_][a-zA-Z0-9_]{0,99}$/`) before interpolation into brackets. The 100-character cap leaves room for embedded constraint names such as `CK_<table>_payload_json` inside SQL Server's 128-character object name limit.

```ts
// Default: table "outbox" in schema "dbo".
createMigrationSql();

// Non-default schema, NVARCHAR(MAX) + ISJSON CHECK columns (the default).
createMigrationSql("outbox", { schema: "messaging" });

// SQL Server 2025+ native json column type, opt-in.
createMigrationSql("outbox", { schema: "messaging", useNativeJson: true });
```

### `useNativeJson` opt-in (default `false`)

| Flag              | Payload / headers type | CHECK constraint                 | Engine support                              |
| ----------------- | ---------------------- | -------------------------------- | ------------------------------------------- |
| `false` (default) | `NVARCHAR(MAX)`        | `CHECK (ISJSON(col) = 1)`        | SQL Server **2016 SP1+**, Azure SQL DB, MI  |
| `true`            | `json`                 | **omitted** (rejected on `json`) | SQL Server **2025+**, current Azure SQL DB  |

The wire behaviour is identical either way: the store does `JSON.stringify` on write and `JSON.parse` on read. Enable `useNativeJson: true` only when **all** of your environments (dev, CI, staging, prod, DR) support the native type. Changing the column type later requires downtime.

---

## What the table looks like

| Column           | SQL type                                       | Purpose                                                                                      |
| ---------------- | ---------------------------------------------- | -------------------------------------------------------------------------------------------- |
| `id`             | `BIGINT IDENTITY(1,1)`, clustered primary key  | Monotonic per-row id. Returned to JS as a **string** (see below).                            |
| `message_id`     | `NVARCHAR(64) NOT NULL`, unique                | Idempotency key for the broker side.                                                         |
| `aggregate_type` | `NVARCHAR(128) NOT NULL`                       | Aggregate kind, e.g. `"order"`.                                                              |
| `aggregate_id`   | `NVARCHAR(128) NOT NULL`                       | Strict ordering key. Claims are head-of-aggregate.                                           |
| `topic`          | `NVARCHAR(256) NOT NULL`                       | Destination topic.                                                                           |
| `key`            | `NVARCHAR(256) NULL`                           | Kafka message key.                                                                           |
| `payload`        | `NVARCHAR(MAX)` or `json`                      | Event body. `ISJSON = 1` CHECK on `NVARCHAR(MAX)`.                                           |
| `headers`        | `NVARCHAR(MAX)` or `json`, default `N'{}'`     | Wire headers. Same CHECK.                                                                    |
| `trace_id`       | `NVARCHAR(64) NULL`                            | Trace id captured at enqueue time.                                                           |
| `status`         | `TINYINT NOT NULL DEFAULT 0`                   | `0 = pending`, `1 = processing`, `2 = done`, `3 = failed`, `4 = dead`.                       |
| `attempts`       | `INT NOT NULL DEFAULT 0`                       | Retry counter.                                                                               |
| `next_retry_at`  | `DATETIME2(3) NULL`                            | Re-claim eligibility for failed rows.                                                        |
| `claimed_at`     | `DATETIME2(3) NULL`                            | Visibility-timeout anchor. A CHECK guarantees it is set whenever `status = 1`.               |
| `created_at`     | `DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME()` | Enqueue timestamp (UTC, server clock).                                                     |
| `processed_at`   | `DATETIME2(3) NULL`                            | Drives the retention index.                                                                  |

Indexes:

- **`IX_<table>_agg_id_id`** on `(aggregate_id, id)`, including `status`. Serves the head-of-aggregate `NOT EXISTS` probe.
- **`IX_<table>_claim_ready`** on `(status, next_retry_at, id)`, filtered on `WHERE status IN (0, 1, 3)`. Serves the claim scan over open rows.
- **`IX_<table>_done_processed_at`** on `(processed_at, id)`, filtered on `WHERE status = 2`. Serves the retention scan in `purgeDone`.

The clustered B-tree primary key is part of the design. Do not replace it with a clustered columnstore index (see below).

---

## `MssqlStore`

```ts
import { MssqlStore } from "@eventferry/mssql";

const store = new MssqlStore({
  pool,                       // mssql ConnectionPool, already connected
  table: "outbox",            // default
  schema: "dbo",              // default
  claimTimeoutMs: 60_000,     // default
});
```

Other options: `claimFailedOnly` (default `false`; only claims retry-due and timed-out rows), `tracing`, `useNativeJson`, and `logger`.

The pool must be a **connected** `mssql.ConnectionPool`. The store does not call `.connect()` or `.close()` on it, and it does not own the pool lifecycle. Two things to do before constructing the store:

### 1. Attach `pool.on("error", …)` first

```ts
// Attach BEFORE constructing the store.
pool.on("error", (err) => {
  // wire to your logger / metrics
  console.error("[mssql pool]", err);
});

const store = new MssqlStore({ pool });
```

`mssql` emits `error` for connection-level failures such as TDS resets, transient Azure SQL drops and mid-query disconnects. Without a listener, Node's default behaviour for an unhandled emitter `error` is to crash the process. The store deliberately does not attach this listener, because the pool lifecycle belongs to you.

### 2. Set `requestTimeout` above your expected claim latency

```ts
const pool = await new sql.ConnectionPool({
  // …connection fields…
  requestTimeout: 30_000,   // comfortably above your worst claim p99
}).connect();
```

The `mssql` default `requestTimeout` is **15 seconds**. The claim runs as one multi-statement `BEGIN TRY / BEGIN TRAN / … / COMMIT` batch with a `TABLE` variable, the head-of-aggregate `NOT EXISTS` probe and an `OUTPUT INTO @claimed` write. Under contention on large outboxes it can take longer than 15 seconds. If the timeout fires mid-claim, the client gets an abort error and the relay claims again on the next tick. Rule of thumb: `requestTimeout >= 2 × observed claim p99`; 30 to 60 seconds is a reasonable starting point.

---

## Enqueue inside your transaction

```ts
import * as sql from "mssql";

const tx = new sql.Transaction(pool);
await tx.begin();
try {
  // …business changes on `tx`…
  await new sql.Request(tx)
    .input("id", sql.NVarChar(64), order.id)
    .input("total", sql.Decimal(18, 2), order.total)
    .query("INSERT INTO orders (id, total) VALUES (@id, @total)");

  await store.enqueue(tx, {
    topic: "orders.created",
    aggregateType: "order",
    aggregateId: order.id,
    payload: { orderId: order.id, total: order.total },
    headers: { "x-tenant": tenantId },
    key: order.customerId,
  });

  await tx.commit();
} catch (err) {
  await tx.rollback();
  throw err;
}
```

The `tx` you pass to `enqueue` is **your own `mssql.Transaction`**, and it must already have begun. The outbox row commits or rolls back atomically with the business change. The store enforces this by requiring a begun transaction at the `enqueue` boundary and throwing a `TypeError` otherwise.

---

## The claim query

Simplified from the store's source (the `@claimed` table variable and column list are trimmed):

```sql
;WITH claimable AS (
  SELECT TOP (@batchSize) o.id
  FROM   [schema].[outbox] AS o WITH (READCOMMITTEDLOCK, READPAST, UPDLOCK, ROWLOCK)
  WHERE  (
            (o.status = 0 AND (o.next_retry_at IS NULL OR o.next_retry_at <= SYSUTCDATETIME()))
         OR (o.status = 3 AND (o.next_retry_at IS NULL OR o.next_retry_at <= SYSUTCDATETIME()))
         OR (o.status = 1 AND o.claimed_at IS NOT NULL
               AND o.claimed_at < DATEADD(MILLISECOND, -@claimTimeoutMs, SYSUTCDATETIME()))
         )
    AND NOT EXISTS (
      SELECT 1
      FROM   [schema].[outbox] AS e WITH (READCOMMITTEDLOCK)
      WHERE  e.aggregate_id = o.aggregate_id
        AND  e.id < o.id
        AND  e.status IN (0, 1, 3)
    )
  ORDER BY o.id
)
UPDATE outer_o
SET    status     = 1,
       claimed_at = SYSUTCDATETIME(),
       attempts   = CASE WHEN outer_o.status = 1 THEN outer_o.attempts + 1 ELSE outer_o.attempts END
OUTPUT inserted.id, inserted.message_id, … INTO @claimed
FROM   [schema].[outbox] AS outer_o WITH (READCOMMITTEDLOCK, ROWLOCK, UPDLOCK)
JOIN   claimable c ON outer_o.id = c.id
OPTION (MAXDOP 1);
```

A row is claimable when it is pending, failed with its retry time reached, or stuck in `processing` past the visibility timeout (the reaper path, which also counts as an attempt). Each hint on the outer scan is load-bearing:

| Hint                | Why it's there                                                                                                                                                                  |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `READCOMMITTEDLOCK` | On an **RCSI** database (`READ_COMMITTED_SNAPSHOT ON`, the Azure SQL DB default), `READ COMMITTED` is snapshot-based and `READPAST`/`UPDLOCK` are silently no-ops. This hint re-asserts locking semantics for the statement. |
| `READPAST`          | Skip rows another claimer currently holds a lock on, so concurrent relays do not serialize.                                                                                     |
| `UPDLOCK`           | Take a U-lock at scan time, converted to X at update time, closing the race between the CTE's `SELECT` and the `UPDATE`.                                                         |
| `ROWLOCK`           | Avoid lock escalation. Needed with `READPAST`: page locks make `READPAST` degrade and concurrent relays serialize.                                                               |

**Why the inner `NOT EXISTS` deliberately does not carry `READPAST`.** If it did, sibling claimers would skip each other's locked earlier rows, the probe would wrongly return `TRUE`, and a later row of the same aggregate could be claimed while an earlier one is still in flight. Plain `READCOMMITTEDLOCK` makes the probe briefly block on a competitor's `UPDLOCK` and then see the committed status.

**Why server-side `DATEADD(MILLISECOND, …, SYSUTCDATETIME())`.** The reaper cutoff is computed by the database against its own clock. Application clock skew (NTP drift, container drift, multi-region replicas) cannot stall the reaper or trigger it too eagerly.

### Do not use clustered columnstore on the outbox table

`ROWLOCK` is not compatible with clustered columnstore indexes, which are row-group based. With a CCI, the claim's locking degrades to row-group level and `READPAST` no longer skips correctly. The default `PRIMARY KEY CLUSTERED (id)` B-tree the migration emits is what this design requires.

### Do not override session isolation

Do not set `SERIALIZABLE` or `REPEATABLE READ` at the session level for connections the store uses. The `READCOMMITTEDLOCK` hint gives the right semantics on both locking-RC and RCSI databases. Stronger isolation layers key-range locks on top, which serializes the claim path and defeats `READPAST`.

---

## `BIGINT id` is a string: never `Number(record.id)`

The `tedious` driver underneath `mssql` returns SQL `BIGINT` columns as JavaScript strings, because a JS `number` is only safe up to `2^53 - 1`. `MssqlStore` keeps `OutboxRecord.id` as a `string` end to end.

- Never `Number(record.id)` in hooks, logs or metric labels. Compare ids as strings.
- Never bind it as `sql.Int`. Bind as `sql.BigInt` or a string type.

`message_id` is `NVARCHAR(64)` and reads as a normal string.

---

## `claimTimeoutMs`: default 60s, clamped at 24h

Visibility timeout for claimed rows. After this many milliseconds without an ack, the reaper treats the row as stuck (relay crashed, connection died mid-publish) and reclaims it. It must be comfortably larger than your worst-case publish latency, otherwise a slow but alive relay's in-flight rows get re-claimed and published twice.

- **Default:** `60_000` ms.
- **Ceiling:** `86_400_000` ms (24h). Larger values are clamped to the ceiling and a warning goes to your `logger` (or `console`). A non-positive or non-finite value throws a `TypeError`.

The cap exists because the parameter binds as `sql.Int` (signed 32-bit, about 24.85 days in milliseconds), and anything beyond 24h is almost always a misconfiguration.

---

## `markFailed(id, null, "failed")` throws `TypeError`

`markFailed(id, null, "failed")` throws. That combination would set `status = 3` with a `NULL` `next_retry_at`, which the claim predicate treats as due now, producing an instant-redrive hot loop until `maxAttempts`. `markFailed(id, null, "dead")` is allowed, because dead rows are never reclaimed.

---

## Wake-ups: polling, Service Broker, or CDC

The relay polls the store by default (the core `Relay` default `pollIntervalMs` is 200 ms). When you need lower latency than polling gives you, pass a `waker` to the `Relay`. Polling stays on as a safety net either way.

| Mode                      | Package                      | Works on                                          | Does not work on                    |
| ------------------------- | ---------------------------- | ------------------------------------------------- | ----------------------------------- |
| Polling (default)         | `@eventferry/mssql`          | Everything                                        | -                                   |
| `MssqlServiceBrokerWaker` | `@eventferry/mssql`          | On-prem SQL Server, Azure SQL Managed Instance    | Azure SQL Database                  |
| `MssqlCdcWaker`           | `@eventferry/mssql-cdc-relay`| SQL Server with SQL Server Agent                  | Azure SQL Database, Express edition |

### Service Broker waker

`MssqlServiceBrokerWaker` waits on a Service Broker queue that an `AFTER INSERT` trigger on the outbox table pings. It is only a wake signal. Setup is one idempotent script:

```ts
import { createServiceBrokerSetupSql } from "@eventferry/mssql";

await pool.request().batch(
  createServiceBrokerSetupSql({ schema: "dbo", table: "outbox" }),
);
```

If Service Broker is off, the script enables it with `ALTER DATABASE … SET ENABLE_BROKER WITH NO_WAIT`, which needs exclusive access to the database, so run it in a maintenance window. `start()` probes `SERVERPROPERTY('EngineEdition')` and refuses to run on Azure SQL Database (edition 5).

The waker needs its own dedicated pool, because `WAITFOR (RECEIVE …)` holds a connection while it waits. Sharing the store's pool would starve `claimBatch` and `enqueue`.

```ts
import { Relay } from "@eventferry/core";
import { MssqlStore, MssqlServiceBrokerWaker } from "@eventferry/mssql";

const wakerPool = await new sql.ConnectionPool({
  /* same connection settings */
  pool: { min: 1, max: 1 },
}).connect();
wakerPool.on("error", (err) => console.error("[mssql waker pool]", err));

const waker = new MssqlServiceBrokerWaker({ pool: wakerPool, schema: "dbo", table: "outbox" });
const relay = new Relay({ store, publisher, waker });
await relay.start();
```

On shutdown, call `relay.stop()` then `waker.stop()`, and close both pools. Full details are in the [package README](https://github.com/SametGoktepe/eventferry/tree/main/packages/mssql).

---

## CDC waker (`@eventferry/mssql-cdc-relay`)

`MssqlCdcWaker` is a `Waker` that tails the CDC change table of the outbox (`cdc.dbo_outbox_CT` for the default capture instance) and fires the relay's claim loop as soon as new LSNs appear. It does **not** publish anything itself. The claim, publish and ack path is the same `MssqlStore` + `Relay` described above, so the guarantees do not change. If the waker fails, polling still drains the outbox.

Choose it over Service Broker when you already run CDC for analytics or replication, or when the Service Broker trigger is not an option. Install:

```bash
npm i @eventferry/mssql-cdc-relay @eventferry/mssql @eventferry/core mssql
```

### Requirements

- **SQL Server Agent must be running.** CDC is built on the capture and cleanup jobs. If the capture job stops, the change table stops receiving rows and the waker goes quiet (polling keeps delivering).
- **Azure SQL Database is not supported.** It has no SQL Server Agent. `createCdcEnablementSql` raises an error there (it checks `EngineEdition = 5`) so nothing is partially provisioned. Use polling instead.
- **SQL Server Express is not supported.** `MssqlCdcWaker.start()` throws `MssqlCdcUnsupportedEngineError` on engine edition 4.
- The package README lists SQL Server on-prem, SQL Server 2017+ on Linux and Azure SQL Managed Instance as targets. On Linux, SQL Agent is off by default and must be enabled.
- **Permissions:** the one-time setup needs `db_owner` (`sys.sp_cdc_enable_db` and `sys.sp_cdc_enable_table`). The runtime login needs read access to the change table and `cdc.lsn_time_mapping`, and should not be `db_owner`.
- The waker must be pointed at the **primary**. On a read-only database `start()` throws `MssqlCdcReadOnlyReplicaError`.

### Setup SQL

```ts
import { createCdcEnablementSql } from "@eventferry/mssql-cdc-relay";

await pool.request().batch(
  createCdcEnablementSql({ table: "outbox", schema: "dbo" }),
);
```

The script is idempotent. It enables CDC on the database if needed (`sys.sp_cdc_enable_db`), enables CDC on the outbox table with capture instance `<schema>_<table>` (`dbo_outbox` by default, via `sys.sp_cdc_enable_table`), creates the watermark table `eventferry.cdc_watermark`, and seeds it at the capture instance's minimum LSN. Options: `table`, `schema`, `captureInstance`, `roleName` (default `null`, which leaves access ungated), `supportsNetChanges` (default `false`), `indexName`, `watermarkTable` and `watermarkSchema`.

### Wiring it into the relay

```ts
import { Relay } from "@eventferry/core";
import { MssqlStore } from "@eventferry/mssql";
import { MssqlCdcWaker } from "@eventferry/mssql-cdc-relay";

const cdcPool = await new sql.ConnectionPool(config).connect(); // separate from the store pool
cdcPool.on("error", (err) => console.error("[mssql cdc pool]", err));

const store = new MssqlStore({ pool });
const waker = new MssqlCdcWaker({
  pool: cdcPool,
  storePool: pool,        // lets the waker assert it is not sharing the store's pool
  captureInstance: "dbo_outbox",
  pollIntervalMs: 250,    // how often the change table is probed (default 1000)
  onError: (err) => console.error("[cdc waker]", err.name, err.message),
});

const relay = new Relay({ store, publisher, waker, dlq: { topic: "orders.dlq" } });
await relay.start();
```

`MssqlCdcRelay` is a thin wrapper that builds the `Relay` and the waker for you (`new MssqlCdcRelay({ store, publisher, cdc: { pool: cdcPool, … } })`). Its engine-level `pollIntervalMs` safety net defaults to 2000 ms.

Waker options (all optional except `pool`): `captureInstance` (`"dbo_outbox"`), `watermarkSchema` (`"eventferry"`), `watermarkTable` (`"cdc_watermark"`), `pollIntervalMs` (`1000`, range 100 to 60000), `batchSize` (`500`), `stickyWakeCycles` (`5`), `shutdownTimeoutMs` (`5000`), `onError`, `metrics` and `logger`.

### Latency

Latency is bounded by the CDC capture job, not by the waker. The capture job reads the log on its own schedule (`pollinginterval`, 5 seconds by default per the package README). To tighten it, lower it with `sys.sp_cdc_change_job @job_type = 'capture', @pollinginterval = 1`. Treat any sub-second figure as depending on that setting and your hardware, and measure it yourself.

### Watermark

`eventferry.cdc_watermark` holds one row per capture instance with `last_lsn BINARY(10)`, the next LSN to read. After each batch the waker advances it with a compare-and-set. Persisting it lets a restarted relay resume without re-scanning the whole change table. If the row is missing, `start()` throws `MssqlCdcWatermarkMissingError`. Re-run `createCdcEnablementSql` to re-seed it.

### Failure modes

The waker reports structural failures through `onError`, and a few conditions make `start()` throw. Since `@eventferry/mssql-cdc-relay` 2.1.0, all six classes are exported from the package root (and from `@eventferry/all`), so match them with `instanceof`. Each also sets `err.name` to its class name, for logs and metrics:

| Error                              | Where                | Meaning                                                                                                                  |
| ---------------------------------- | -------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `MssqlCdcWatermarkMissingError`    | `start()` throws     | No watermark row for the capture instance. Re-run `createCdcEnablementSql`.                                              |
| `MssqlCdcUnsupportedEngineError`   | `start()` throws     | Engine edition 4 (Express).                                                                                              |
| `MssqlCdcReadOnlyReplicaError`     | `start()` throws     | The database is read-only. Point the pool at the primary.                                                                |
| `MssqlCdcRetentionOverrunError`    | `onError`            | The watermark fell below the CDC minimum LSN (the cleanup job ran past it). The waker salvages what is still visible and wakes for it; wakes for the missed range are lost. |
| `MssqlCdcCaptureDisabledError`     | `onError`            | CDC was disabled for the capture instance. The waker idles and polling continues. Re-enable with `sys.sp_cdc_enable_table`. |
| `MssqlCdcStuckError`               | `onError`            | Five consecutive cycle errors.                                                                                            |

Because the outbox rows themselves are never lost, every one of these degrades latency, not correctness: the relay's polling safety net keeps draining the outbox. CDC's default retention is 72 hours, so a relay that is down longer than that will see a retention overrun on restart.

```ts
import { MssqlCdcRetentionOverrunError, MssqlCdcStuckError } from "@eventferry/mssql-cdc-relay";

const onError = (err: Error) => {
  if (err instanceof MssqlCdcRetentionOverrunError) alert("CDC retention overrun", err.minLsnHex);
  else if (err instanceof MssqlCdcStuckError) alert("CDC waker stuck", err.lastUnderlyingMessage);
};
```

The package also exports `CdcNotEnabledError`, `CdcRetentionExceededError`, `WatermarkBelowMinLsnError`, `CdcCaptureJobStoppedError` and their base class `CdcRelayError`. Nothing throws them, so `instanceof` checks against them never match. They are deprecated and will be removed in the next major version. Use `MssqlCdcCaptureDisabledError` and `MssqlCdcRetentionOverrunError` instead. On releases before 2.1.0, the `MssqlCdc*` classes are not exported: match on `err.name` there.

---

## `purgeDone` retention

```ts
// 7 days
await store.purgeDone({ olderThanMs: 7 * 24 * 60 * 60 * 1000 });

// 30 days, soft-capped at 100k rows per invocation
await store.purgeDone({
  olderThanMs: 30 * 24 * 60 * 60 * 1000,
  batchSize: 1_000,   // default 1000, max 10000
  maxRows: 100_000,
});
```

The cutoff is computed in TypeScript as `new Date(Date.now() - opts.olderThanMs)` and bound as `sql.DateTime2(3)`. This avoids `sql.Int` + `DATEADD(MILLISECOND, …)`, which overflows at about 24.85 days, exactly where 30/60/90-day retention windows sit.

`maxRows` is a soft cap: the loop stops after the iteration that crosses it, so deletion may exceed `maxRows` by up to `batchSize - 1`. Schedule `purgeDone` from cron or a sidecar.

---

## Observability

Same `Logger` and hook interface as the other adapters:

```ts
const relay = new Relay({
  store,
  publisher,
  logger,
  hooks: {
    onBatchClaimed: (n) => metrics.gauge("outbox.claim_size", n),
    onFailed: (record, err, willRetry) =>
      metrics.counter("outbox.failed", 1, { willRetry }),
  },
});
```

Full coverage in [Observability](/observability).

---

## What's next

- **The Postgres equivalent for comparison** → [Postgres Adapter](/postgres-to-kafka)
- **The MySQL equivalent for comparison** → [MySQL Adapter](/mysql-binlog-to-kafka)
- **Conceptual model: claim, head-of-aggregate, reaper** → [Core Concepts](/transactional-outbox-nodejs)
- **Configure the publisher** → [Kafka Publisher](/kafka-publisher)
- **Production tuning, retention, alerting** → [Operations Guide](/operations-guide)
- **Failure modes and recovery** → [Reliability and Error Handling](/reliability-and-error-handling)
