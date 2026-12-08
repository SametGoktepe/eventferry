# @eventferry/mssql-cdc-relay

[![npm](https://img.shields.io/npm/v/@eventferry/mssql-cdc-relay.svg)](https://www.npmjs.com/package/@eventferry/mssql-cdc-relay)

SQL Server **Change Data Capture** waker for [`@eventferry/mssql`](https://www.npmjs.com/package/@eventferry/mssql) — sub-second outbox latency without polling.

Provides:

- `MssqlCdcWaker` — a `Waker` implementation that streams committed outbox
  inserts off the `cdc.dbo_<outbox>_CT` change table and fires the relay's
  claim loop on each new LSN, **without** a busy-polling `pollIntervalMs`.
- `createCdcEnablementSql` — idempotent DDL to enable CDC on the database,
  enable CDC on the outbox table, create the watermark table, and grant the
  runtime role `db_datareader` on the change table.
- `MssqlCdcRelay` — thin sugar over `new Relay({ store, publisher, waker })`
  that wires the CDC waker for you.

## WHY: CDC vs polling

The default `@eventferry/mssql` relay is a polling loop — it scans the outbox
on a `pollIntervalMs` interval (default 250ms) looking for new claimable rows.
That floor sets your **publish latency**: `p50 ≈ pollIntervalMs / 2`,
`p99 ≈ pollIntervalMs`. Driving it below 100ms means hammering the outbox
table with empty claims under low write load — a real DBA conversation.

This package replaces the poll loop with a **log-tail of the CDC change table**.
SQL Server's CDC capture job tails the transaction log asynchronously (~5s
default capture cadence; tunable to 1s) and writes one row to
`cdc.dbo_<outbox>_CT` per committed outbox insert. `MssqlCdcWaker` polls
that change table (not the outbox) on a tight interval, calls
`waker.onChange()` the moment new LSNs appear, and the relay's claim loop
fires immediately.

End-to-end latency drops to **sub-second** (typically 100–500ms, dominated by
the CDC capture cadence) without the polling-cost / latency trade-off.

## Requirements

- **SQL Server 2008+** on-prem, **SQL Server on Linux 2017+** in containers,
  or **Azure SQL Managed Instance**. (Azure SQL Database is **not** supported
  — see [NOT FOR](#not-for) below.)
- **SQL Server Agent must be running** — CDC is built on the capture job
  (`cdc.<db>_capture`) and the cleanup job (`cdc.<db>_cleanup`), both
  scheduled by SQL Agent. If Agent is stopped, the change table stops
  receiving rows and `MssqlCdcWaker` stops firing, without raising an error
  (see [Failure modes](#capture-job-stopped-no-error)).
- **Permissions**:
  - **Setup** (one-time, via `createCdcEnablementSql`): `db_owner` —
    `sys.sp_cdc_enable_db` and `sys.sp_cdc_enable_table` both require it.
  - **Runtime** (the role/login your app connects with): `db_datareader` on
    `cdc.dbo_<outbox>_CT` and `SELECT` on `cdc.lsn_time_mapping`. The setup
    SQL grants these to a role you specify; do **not** run the runtime
    connection as `db_owner`.
- **Node.js 18+**
- **`mssql` ^10 || ^11 || ^12** as a peer dep (same driver `@eventferry/mssql` uses).
- **`@eventferry/mssql`** for the underlying store and migration.

## NOT FOR

**Azure SQL Database** (the single-DB serverless / vCore PaaS offering — not
Managed Instance) does not run SQL Server Agent. CDC depends on the capture
job, which depends on Agent, so **CDC is unavailable on Azure SQL Database**.
`sys.sp_cdc_enable_db` returns an error there.

On Azure SQL Database you have two options:

- Use the default **polling relay** from `@eventferry/mssql` — tune
  `pollIntervalMs` down (100–250ms is fine).
- Wait for the planned **`MssqlServiceBrokerWaker`** (Service Broker is
  available on Azure SQL DB and gives a notification-driven waker without CDC).

The script from `createCdcEnablementSql` refuses to run on Azure SQL Database
(it checks `EngineEdition = 5` and raises an error before changing anything).
`MssqlCdcWaker` itself has no Azure SQL Database check, so run the setup
script in your bootstrap to fail fast.

## Install

```bash
npm i @eventferry/mssql-cdc-relay @eventferry/mssql @eventferry/core mssql
```

## Quick start

```ts
import * as sql from "mssql";
import { MssqlStore, createMigrationSql } from "@eventferry/mssql";
import {
  MssqlCdcWaker,
  createCdcEnablementSql,
} from "@eventferry/mssql-cdc-relay";
import { Relay } from "@eventferry/core";
import { KafkaPublisher } from "@eventferry/kafka";

// 1) Build and connect the pools: one for the store, one for the waker.
const config: sql.config = {
  server: "localhost",
  user: "sa",
  password: "...",
  database: "shop",
  options: { encrypt: true, trustServerCertificate: false },
  requestTimeout: 30_000,
};
const pool = await new sql.ConnectionPool(config).connect();
const cdcPool = await new sql.ConnectionPool(config).connect();

pool.on("error", (err) => console.error("[mssql pool]", err));
cdcPool.on("error", (err) => console.error("[mssql cdc pool]", err));

// 2) Apply the outbox migration (idempotent).
await pool.request().batch(createMigrationSql("outbox"));

// 3) Apply the CDC enablement migration (idempotent; requires db_owner ONCE).
//    - Enables CDC on the database.
//    - Enables CDC on dbo.outbox with capture_instance = 'dbo_outbox'.
//    - Creates eventferry.cdc_watermark and seeds the 'dbo_outbox' row
//      at the capture instance's min LSN (the waker refuses to start without it).
await pool.request().batch(
  createCdcEnablementSql({ table: "outbox", schema: "dbo" }),
);

// 4) Construct the store + waker. The waker needs its OWN pool (it asserts
//    it is not the store's pool) and reads eventferry.cdc_watermark by default.
const store = new MssqlStore({ pool });
const waker = new MssqlCdcWaker({
  pool: cdcPool,
  storePool: pool,
  captureInstance: "dbo_outbox", // default
  // Optional: how often to probe cdc.fn_cdc_get_all_changes (default 1000ms).
  // The CDC capture job itself runs every ~5s by default; you can tune the
  // capture cadence to 1s via sys.sp_cdc_change_job for tighter latency.
  pollIntervalMs: 250,
});

// 5) Hand both to the Relay.
const publisher = new KafkaPublisher({
  driver: "kafkajs",
  brokers: ["localhost:19092"],
  idempotent: true,
});

const relay = new Relay({
  store,
  publisher,
  waker, // <-- this is the only difference from the polling setup
  dlq: { topic: "orders.dlq" },
});

await relay.start();
process.on("SIGTERM", async () => {
  await relay.stop();
  await waker.stop();
});
```

The `enqueue` path is unchanged from `@eventferry/mssql` — you still call
`store.enqueue(tx, msg)` inside your business transaction, and the row commits
to `dbo.outbox` exactly as before. CDC picks it up asynchronously and the
waker fires the relay.

## Watermark table

`createCdcEnablementSql` creates `eventferry.cdc_watermark` (one row per
capture instance: `capture_instance`, `last_lsn BINARY(10)`, `updated_at`)
and seeds the row at `sys.fn_cdc_get_min_lsn(<capture instance>)`. These are
the `MssqlCdcWaker` defaults (`watermarkSchema` / `watermarkTable` override
both sides). `last_lsn` is the **next** LSN to read: each cycle the waker calls
`cdc.fn_cdc_get_all_changes_dbo_outbox(last_lsn, sys.fn_cdc_get_max_lsn(), 'all')`
and on success stores `sys.fn_cdc_increment_lsn(<highest LSN seen>)` with a
compare-and-set.

**Why a watermark table and not in-memory state?** Relays restart, deploy,
crash. If the waker only tracked the last LSN in memory, every restart would
either replay every CDC row since the retention floor (idempotent at the
publisher layer, but expensive) or skip rows committed between
`sys.fn_cdc_get_max_lsn()` at startup and the next outbox commit. The
watermark gives you exactly-once **wake-up** semantics across restarts.

**When to truncate the watermark.** Almost never. The legitimate cases:

- You've manually purged old outbox rows and reset the CDC capture instance
  (rare — usually you just let CDC retention handle it).
- You're migrating capture instances (e.g. schema change) and want the new
  one to start from "now".
- You've nuked and recreated the outbox table during a destructive migration.

**What happens if you delete (or truncate) the watermark.** `start()` throws
`MssqlCdcWatermarkMissingError`; a running waker stops firing wakes. Outbox
rows are still delivered by the relay's backstop poll (the waker is a latency
optimization, not a correctness one). Re-run `createCdcEnablementSql` to
re-seed the row.

**Why `BINARY(10)`?** SQL Server LSNs are 10-byte values (`0x0000xxxxxx…`).
Storing as `BINARY(10)` matches the `cdc.fn_cdc_*` parameter types exactly
and lets the engine do range comparisons without conversion.

## Failure modes

`MssqlCdcWaker` raises six error classes. All are exported from the package
root (and from `@eventferry/all`), so you can match them with `instanceof`.
Each also sets `err.name` to its class name, for logs and metrics. Three are
thrown by `start()`. The other three go to `onError` while the waker keeps
running. Outbox rows are never lost in any of these cases: the relay's
polling backstop keeps draining the outbox, so the cost is latency, not
correctness.

```ts
import {
  MssqlCdcWaker,
  MssqlCdcRetentionOverrunError,
  MssqlCdcStuckError,
} from "@eventferry/mssql-cdc-relay";

const waker = new MssqlCdcWaker({
  pool: cdcPool,
  onError: (err) => {
    if (err instanceof MssqlCdcRetentionOverrunError) {
      logger.error("CDC retention overrun", { minLsn: err.minLsnHex });
    } else if (err instanceof MssqlCdcStuckError) {
      logger.error("CDC waker stuck", { last: err.lastUnderlyingMessage });
    }
  },
});
```

| Error                            | Raised by        | Extra fields                                     |
| -------------------------------- | ---------------- | ------------------------------------------------ |
| `MssqlCdcUnsupportedEngineError` | `start()` throws | `engineEdition`                                  |
| `MssqlCdcReadOnlyReplicaError`   | `start()` throws | none                                             |
| `MssqlCdcWatermarkMissingError`  | `start()` throws | `captureInstance`                                |
| `MssqlCdcRetentionOverrunError`  | `onError`        | `captureInstance`, `watermarkHex`, `minLsnHex`   |
| `MssqlCdcCaptureDisabledError`   | `onError`        | `captureInstance`                                |
| `MssqlCdcStuckError`             | `onError`        | `consecutiveFailures`, `lastUnderlyingMessage`   |

### `MssqlCdcUnsupportedEngineError`

Thrown by `start()` on engine edition 4 (SQL Server Express), which has no
SQL Server Agent and so no CDC. Use the polling relay from
`@eventferry/mssql`. Azure SQL Database (edition 5) is refused earlier, by
the `createCdcEnablementSql` script.

### `MssqlCdcReadOnlyReplicaError`

Thrown by `start()` when the database is `READ_ONLY`: an Always On readable
secondary, a log-shipping standby, or `RESTORE WITH STANDBY`. The waker
writes its watermark, so point the pool at the writable primary.

### `MssqlCdcWatermarkMissingError`

Thrown by `start()` when the watermark table has no row for the capture
instance. Re-run `createCdcEnablementSql` to re-seed it. The waker does not
create the row itself, because seeding it at "now" could skip a backlog.

### `MssqlCdcRetentionOverrunError`

Passed to `onError` when the watermark's `last_lsn` is older than
`sys.fn_cdc_get_min_lsn(<capture instance>)`. CDC keeps changes for a
retention window (default 72h), and the cleanup job deletes older rows from
the change table. If the relay was down longer than that, the watermark
points at an LSN that no longer exists.

The waker does not stop. In the same cycle it moves the watermark up to
`min_lsn` and wakes for the changes still in `[min_lsn, max_lsn]`. Wakes for
the missed range are lost, but the rows themselves are still in the outbox
table and the polling backstop delivers them.

**What to do.** Alert on it, then find out why the relay was down longer
than CDC retention. Either retention is too short for your deploy cadence
(`EXEC sys.sp_cdc_change_job @job_type = 'cleanup', @retention = 4320` sets
72h, in minutes) or the outage ran long.

### `MssqlCdcCaptureDisabledError`

Passed to `onError` when `sys.fn_cdc_get_min_lsn(<capture instance>)` or
`sys.fn_cdc_get_max_lsn()` returns `NULL`, which the waker treats as CDC
being disabled (for example after `sys.sp_cdc_disable_table` or
`sys.sp_cdc_disable_db`). The waker goes idle and stops
firing wakes, and polling keeps draining the outbox. It reports once per
disable, not every cycle.

**What to do.** Re-run `createCdcEnablementSql` as a `db_owner` principal.
The waker resumes on its next cycle without a restart.

### `MssqlCdcStuckError`

Passed to `onError` after 5 consecutive failed poll cycles (dropped
connections, missing permissions, a dropped watermark table and so on). The
waker keeps retrying with exponential backoff and jitter, capped at 30s. It
reports once per failure streak, and the count resets on the first
successful cycle. `lastUnderlyingMessage` holds the last cycle's error.

### Capture job stopped (no error)

If SQL Server Agent or the `cdc.<db>_capture` job stops, the change table
stops receiving rows and the waker sees nothing new. The waker raises no
error for this. Wakes stop, and latency falls back to the relay's
`pollIntervalMs`. Check Agent (`SELECT * FROM msdb.dbo.sysjobs WHERE name
LIKE 'cdc.%_capture'`) and `sys.dm_cdc_log_scan_sessions`, then restart the
job with `EXEC sys.sp_cdc_start_job @job_type = 'capture'`. The waker picks
up again once `max_lsn` advances.

### Deprecated error classes

`CdcRelayError`, `CdcNotEnabledError`, `CdcRetentionExceededError`,
`WatermarkBelowMinLsnError` and `CdcCaptureJobStoppedError` are still
exported so existing imports compile, but nothing in this package throws
them, so code that catches them never matches. They are deprecated and will
be removed in the next major version. Use `MssqlCdcCaptureDisabledError`
instead of `CdcNotEnabledError`, and `MssqlCdcRetentionOverrunError` instead
of `CdcRetentionExceededError` or `WatermarkBelowMinLsnError`. There is no
replacement for `CdcCaptureJobStoppedError` (see above).

## Running outside Azure

### On-prem SQL Server (2008+)

- **SQL Agent must be running and set to start automatically.** Default-
  installed Express editions ship with Agent disabled — CDC needs Standard
  or higher anyway, but on Developer / Standard installs verify Agent is
  enabled in `services.msc`.
- **Capture cadence is tunable.** Default is `pollingInterval = 5` (seconds),
  which is the CDC capture job's loop sleep, not anything to do with our
  waker. Tune it down with:

  ```sql
  EXEC sys.sp_cdc_change_job
    @job_type     = 'capture',
    @pollinginterval = 1;        -- seconds; 0..86400
  ```

  Sub-second waker latency is **floor-limited by this value** — the change
  table doesn't get rows until the capture job runs.
- **Retention.** Default is 72h (`@retention = 4320` minutes). If you do
  rolling deploys with multi-hour blast doors, raise it.

### Azure SQL Managed Instance

- **CDC is enabled by default at the instance level** — but you still need
  to enable it per-database (`sys.sp_cdc_enable_db`) and per-table
  (`sys.sp_cdc_enable_table`). `createCdcEnablementSql` does both.
- **SQL Agent is built in and always running** on MI — you don't need to
  start it, but you do need to verify the capture job exists after enablement
  (`SELECT * FROM msdb.dbo.sysjobs WHERE name LIKE 'cdc.%_capture'`).
- **Permissions are stricter on MI.** The runtime login should be a contained
  database user mapped to an Azure AD principal where possible; the
  `roleName` gate in `createCdcEnablementSql` works the same way as
  on-prem.

### SQL Server on Linux containers (2017+)

- **CDC is fully supported on Linux from SQL Server 2017 onwards.** Earlier
  releases (`mssql-server-linux:2016`) do **not** support CDC — the engine
  was missing the change-table machinery.
- **SQL Agent is enabled differently on Linux.** It's a separate `mssql-conf`
  setting (`sudo /opt/mssql/bin/mssql-conf set sqlagent.enabled true`,
  then `systemctl restart mssql-server`). In Docker, set the env var
  `MSSQL_AGENT_ENABLED=true` on the container.
- **The official `mcr.microsoft.com/mssql/server:2022-latest` image ships
  Agent disabled by default** — every team trips on this once. Verify with
  `SELECT @@SERVICENAME, SERVERPROPERTY('IsHadrEnabled')` and check Agent
  status via `EXEC msdb.dbo.sp_help_job`.

## License

MIT
