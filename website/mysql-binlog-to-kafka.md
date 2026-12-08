---
title: MySQL binlog to Kafka in Node.js
description: Publish MySQL and MariaDB outbox events to Kafka from Node.js using SKIP LOCKED polling or a row-based binlog relay, with no Kafka Connect or JVM.
---

# MySQL binlog to Kafka in Node.js

`@eventferry/mysql` publishes the events in a MySQL or MariaDB outbox table to Kafka (or Redpanda) from a plain Node.js process, with no Kafka Connect cluster. It offers two ways to drain the table: `MysqlStore` with the core polling `Relay` (`SELECT ... FOR UPDATE SKIP LOCKED`), and `MysqlBinlogRelay`, which tails the row-based binary log through `@vlasky/zongji` so new rows are published as they reach the binlog instead of waiting for the next poll.

To be clear about scope: the binlog relay tails **your outbox table only**, not arbitrary tables the way Debezium CDC does. You still write events to the outbox in the same transaction as your business change. For the comparison, see [eventferry vs Debezium](/eventferry-vs-debezium).

One important limit: the binlog relay does **not persist its binlog position yet**. Without `startPosition` it starts at the end of the binlog on every start, so rows written while it was down stay `pending` until a polling pass drains them. See [Position persistence](#position-persistence-and-restarts).

Requirements: MySQL 8.0.1+ or MariaDB 10.6+, InnoDB, Node.js 18+.

---

## Install

```bash
npm i @eventferry/mysql @eventferry/core mysql2
# Optional, only for MysqlBinlogRelay:
npm i @vlasky/zongji
```

`mysql2` is the driver peer dependency, and `@vlasky/zongji` is an optional peer needed only for the binlog relay.

---

## Why MySQL 8.0.1+ / MariaDB 10.6+

The claim query uses `SELECT ... FOR UPDATE SKIP LOCKED`, available from MySQL 8.0.1 and MariaDB 10.6. On older engines the batched claim would serialize concurrent relays on the same rows, which defeats running more than one. The [`@eventferry/mysql` README](https://github.com/SametGoktepe/eventferry/tree/main/packages/mysql#running-on-an-older-engine) documents a claim-token workaround for MySQL 5.7 and older MariaDB. It is not bundled and not covered by the package's test suite, so integration-test it against your engine if you use it.

---

## Migration

```ts
import { createMigrationSql } from "@eventferry/mysql";

await pool.query(createMigrationSql("outbox"));
```

It returns idempotent DDL (`CREATE TABLE IF NOT EXISTS`) as one statement string. eventferry never runs migrations itself.

### What the table looks like

```sql
CREATE TABLE IF NOT EXISTS `outbox` (
  id              BIGINT NOT NULL AUTO_INCREMENT,
  message_id      CHAR(36) NOT NULL,
  aggregate_type  VARCHAR(255) NOT NULL,
  aggregate_id    VARCHAR(255) NOT NULL,
  topic           VARCHAR(255) NOT NULL,
  `key`           TEXT,
  payload         JSON NOT NULL,
  headers         JSON NOT NULL,
  trace_id        VARCHAR(64),
  status          TINYINT NOT NULL DEFAULT 0,   -- 0=pending 1=processing 2=done 3=failed 4=dead
  attempts        INT NOT NULL DEFAULT 0,
  next_retry_at   DATETIME(3),
  claimed_at      DATETIME(3),
  created_at      DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  processed_at    DATETIME(3),
  PRIMARY KEY (id),
  UNIQUE KEY uq_outbox_message_id (message_id),
  KEY idx_outbox_ready (status, id),
  KEY idx_outbox_agg_order (aggregate_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
```

- **`DATETIME(3)`** instead of `TIMESTAMP`: timezone-stable, no 2038 limit, and millisecond precision to match the reaper's claim window.
- **`utf8mb4`** so Unicode and emoji round-trip cleanly.
- **`InnoDB`** is required for transactions and row-level locking.
- MySQL has no partial indexes, so `idx_outbox_ready` covers all statuses.

`createRetentionIndexSql(table)` returns an optional index on `processed_at` that makes `purgeDone` index-driven. Skip it unless retention scans are slow.

---

## `MysqlStore`

```ts
import mysql from "mysql2/promise";
import { MysqlStore } from "@eventferry/mysql";

const pool = mysql.createPool({
  host: "localhost",
  user: "app",
  password: process.env.MYSQL_PASSWORD,
  database: "shop",
  dateStrings: false,        // recommended: stable date handling
  supportBigNumbers: true,   // recommended: bigint-safe ids
});

const store = new MysqlStore({
  pool,                        // mysql2/promise Pool
  table: "outbox",             // default
  claimTimeoutMs: 60_000,      // default
  claimFailedOnly: false,      // default
});
```

| Option | Default | What it does |
|---|---|---|
| `pool` | required | A `mysql2/promise` pool. |
| `table` | `"outbox"` | The table name passed to `createMigrationSql`. |
| `claimTimeoutMs` | `60_000` | A row stuck in `processing` for longer than this can be reclaimed. Keep it comfortably above your slowest publish. |
| `claimFailedOnly` | `false` | If `true`, never claim `pending` rows, only due `failed` rows and timed-out `processing` rows. Required when `MysqlBinlogRelay` owns the `pending` rows. |
| `tracing` | none | A `{ inject(carrier) }` trace propagator. |

### Enqueue inside your transaction

```ts
const conn = await pool.getConnection();
try {
  await conn.beginTransaction();

  // ...business changes...

  await store.enqueue(conn, {
    topic: "orders.created",
    aggregateType: "order",
    aggregateId: order.id,
    payload: { orderId: order.id, total: order.total },
    headers: { "x-tenant": tenantId },
    key: order.customerId,
  });

  await conn.commit();
} catch (err) {
  await conn.rollback();
  throw err;
} finally {
  conn.release();
}
```

The `conn` you pass to `enqueue` is **your own transactional connection**. The outbox row commits or rolls back atomically with the business change. MySQL has no UUID default, so the store generates `message_id` client-side when you do not pass one.

---

## The claim query

Same shape as Postgres, MySQL flavor. MySQL has no `RETURNING`, so `claimBatch` runs a short transaction in three steps: select the due ids with `FOR UPDATE SKIP LOCKED` (the locks are held until commit), flip them to `processing` and stamp `claimed_at`, then read the rows back.

```sql
SELECT o.id
FROM `outbox` o
WHERE (
      o.status = 0                                         -- omitted when claimFailedOnly
   OR (o.status = 3 AND (o.next_retry_at IS NULL OR o.next_retry_at <= NOW(3)))
   OR (o.status = 1 AND o.claimed_at IS NOT NULL            -- reaper: claim timed out
         AND o.claimed_at <= DATE_SUB(NOW(3), INTERVAL ? MICROSECOND))
)
AND NOT EXISTS (
      SELECT 1 FROM `outbox` earlier
      WHERE earlier.aggregate_id = o.aggregate_id
        AND earlier.id < o.id
        AND earlier.status IN (0, 1, 3)
)
ORDER BY o.id
LIMIT ?
FOR UPDATE SKIP LOCKED;

UPDATE `outbox` SET status = 1, claimed_at = NOW(3) WHERE id IN (?);
```

- **The reaper cutoff is computed by the database** (`NOW(3)` and `DATE_SUB`), never by the application. This avoids a real failure mode where a JS `Date` passes through `mysql2`'s local-time serialisation and drifts from the server's clock, which would stall the reaper or trigger it too eagerly.
- The `NOT EXISTS` clause gives strict per-aggregate ordering: a row is claimable only when no earlier row of the same aggregate is still `pending`, `processing` or `failed`. `done` and `dead` rows do not block.
- `SKIP LOCKED` means parallel relays never block each other and never double-claim.

---

## `MysqlBinlogRelay`

```ts
import { MysqlStore, MysqlBinlogRelay } from "@eventferry/mysql";

const relay = new MysqlBinlogRelay({
  // claimFailedOnly: the binlog stream owns pending rows, the retry loop drains failures
  store: new MysqlStore({ pool, claimFailedOnly: true }),
  publisher,
  binlog: {
    host: "localhost",
    user: "outbox_reader",                 // needs REPLICATION SLAVE, REPLICATION CLIENT
    password: process.env.MYSQL_READER_PASSWORD!,
    database: "shop",
    table: "outbox",
    ssl: { ca: fs.readFileSync("ca.pem") }, // recommended, see below
  },
  dlq: { topic: "orders.dlq" },
});
await relay.start();
process.on("SIGTERM", () => relay.stop());
```

The relay reads row-based binlog events through `@vlasky/zongji`, scoped to the one database and table you name. It publishes new `INSERT`s straight from the log with no claim query on the happy path. A batch that fails is demoted to `failed`, and an internal claim loop republishes it with the usual backoff and DLQ handling.

### `binlog` options

| Option | Default | What it does |
|---|---|---|
| `host`, `user`, `password` | required | The reader connection. |
| `port` | driver default | MySQL port. |
| `database` | required | Database that owns the outbox table. |
| `table` | `"outbox"` | Outbox table to capture. |
| `serverId` | derived from the process id | The replica server-id. It must be unique across the cluster (real replicas and every binlog reader), so override it when you run several readers. |
| `startPosition` | end of the binlog | `{ filename, position }` to resume from. |
| `ssl` | no TLS | An SSL profile name such as `"Amazon RDS"`, or mysql2 `SslOptions`. Passed to mysql2 unchanged. |
| `allowPublicKeyRetrieval` | `false` | Let mysql2 fetch the server's RSA public key over a non-TLS connection. See below. |

Relay-level options besides `store`, `publisher` and `binlog`: `retry`, `dlq`, `serializer`, `logger`, `hooks`, `failedPollIntervalMs` (default 5000, the retry loop's interval), `markPublished` (default `true`, marks published rows `done`) and `batchSize` (default 100).

### Required MySQL configuration

```ini
# my.cnf
[mysqld]
binlog_format    = ROW
binlog_row_image = FULL
server_id        = 1            # any value, unique in the cluster
log_bin          = mysql-bin
gtid_mode        = ON           # recommended
enforce_gtid_consistency = ON
```

The reader user needs replication grants and read access to the outbox table:

```sql
CREATE USER 'outbox_reader'@'%' IDENTIFIED BY 'strong-password';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'outbox_reader'@'%';
GRANT SELECT ON shop.outbox TO 'outbox_reader'@'%';
```

### TLS and MySQL 8 authentication

MySQL 8 users default to `caching_sha2_password`. Over plain TCP that plugin sends the password encrypted with the server's RSA public key, and since mysql2 3.23.1 the driver no longer fetches that key unasked. A reader on plain TCP then fails with an error about the server's RSA public key whenever the server has not cached the user's credentials (after a restart, or before the user's first TLS login). Pick one:

- `ssl` (recommended): over TLS the key exchange is not needed, and `rejectUnauthorized` defaults to `true`.
- `allowPublicKeyRetrieval: true`: lets mysql2 fetch the key over plain TCP. The key is not verified, so anyone on the network path can read the password. Use it only on a trusted network, such as a local container.

### Position persistence and restarts

MySQL has no server-side acknowledgement like Postgres logical replication, and the relay does not persist its binlog position yet. It acknowledges a commit's position only in memory, after its batch is handled. Without `startPosition` it starts at the **end** of the binlog (tail mode) and does not replay rows written before it connected; those rows stay `pending`.

After a restart, or when switching an existing outbox from polling to the binlog relay, drain the stranded rows with one polling pass:

```ts
const drain = new Relay({ store: new MysqlStore({ pool }), publisher });
while ((await drain.tick()) > 0) {}
```

Rows inserted during the drain can be published twice, so consumers must be idempotent. If you want to resume from a known position instead, you have to persist it yourself and pass it as `startPosition`; built-in persistence is not implemented yet.

Delivery is at-least-once, and ordering is **best effort** per aggregate: a retried failure lands after later rows of the same aggregate. Use the polling relay when strict ordering matters.

### When not to use the binlog relay

- You cannot enable the binary log, or your replica does not forward it.
- You need strict per-aggregate ordering.
- You already run Debezium and Kafka Connect for CDC and prefer to integrate through Connect.

The polling `Relay` from `@eventferry/core` is always available with the same `MysqlStore`. MySQL has no `LISTEN/NOTIFY`, so if you do not want binlog mode, lower `pollIntervalMs` instead (for example 100 ms).

---

## `purgeDone` retention

```ts
await store.purgeDone({
  olderThanMs: 7 * 24 * 60 * 60 * 1000,   // 7 days
  batchSize: 1_000,                       // default
});
```

It deletes `done` rows older than the cutoff in batches, computing the cutoff on the database side (`DATE_SUB(NOW(3), INTERVAL ? MICROSECOND)`). `dead` rows are left in place. Schedule it from cron or a sidecar; eventferry has no built-in scheduler.

---

## Observability

The same `Logger` and hook interface as every other adapter:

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

Full coverage: [Observability](/observability).

---

## What's next

- **The PostgreSQL equivalent** → [PostgreSQL to Kafka](/postgres-to-kafka)
- **Configure the publisher** → [Kafka Publisher](/kafka-publisher)
- **Production tuning** → [Operations Guide](/operations-guide)
