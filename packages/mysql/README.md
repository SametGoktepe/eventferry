# @eventferry/mysql

[![npm](https://img.shields.io/npm/v/@eventferry/mysql.svg)](https://www.npmjs.com/package/@eventferry/mysql)

The **MySQL / MariaDB store** for [eventferry](https://github.com/SametGoktepe/eventferry) —
a transactional outbox toolkit for relational databases + Kafka/Redpanda.

Provides:

- `MysqlStore` — transaction-joining `enqueue` and a lock-free `claimBatch`
  using `SELECT ... FOR UPDATE SKIP LOCKED`, with **strict per-aggregate
  ordering** and a **crash-recovery reaper** (visibility timeout).
- `createMigrationSql` — idempotent DDL generator for the outbox table
  (InnoDB + utf8mb4 + DATETIME(3) + JSON).
- `purgeDone` — batched retention of published rows.

## Requirements

- **MySQL 8.0.1+** or **MariaDB 10.6+** (needs `FOR UPDATE SKIP LOCKED`)
- **InnoDB** storage engine (default)
- Node.js **18+**

> Older MySQL versions don't support `SKIP LOCKED` — concurrent relays would
> serialize on the same rows. See [Running on an older engine](#running-on-an-older-engine) below for the documented fallback pattern.

## Install

```bash
npm i @eventferry/mysql @eventferry/core mysql2
```

`mysql2` is an optional peer (the driver).

## Usage

```ts
import mysql from "mysql2/promise";
import { MysqlStore, createMigrationSql } from "@eventferry/mysql";

const pool = mysql.createPool({
  host: "localhost",
  user: "app",
  password: "...",
  database: "shop",
  // Recommended for the outbox: stable date handling and bigint-safe ids.
  dateStrings: false,
  supportBigNumbers: true,
});

await pool.query(createMigrationSql("outbox")); // idempotent DDL

const store = new MysqlStore({ pool });

// Inside your business transaction:
const conn = await pool.getConnection();
try {
  await conn.beginTransaction();
  await conn.query("INSERT INTO orders ...");
  await store.enqueue(conn, {
    topic: "orders.created",
    aggregateType: "order",
    aggregateId: order.id,
    payload: { orderId: order.id, total: order.total },
  });
  await conn.commit();
} catch (err) {
  await conn.rollback();
  throw err;
} finally {
  conn.release();
}
```

Hand the store to a `Relay` from `@eventferry/core` together with a publisher
from `@eventferry/kafka`:

```ts
import { Relay } from "@eventferry/core";
import { KafkaPublisher } from "@eventferry/kafka";

const publisher = new KafkaPublisher({
  driver: "kafkajs",
  brokers: ["localhost:19092"],
  idempotent: true,
});

const relay = new Relay({ store, publisher, dlq: { topic: "orders.dlq" } });
await relay.start();
process.on("SIGTERM", () => relay.stop());
```

## Binlog streaming (CDC) mode

For high-throughput workloads, use the `MysqlBinlogRelay` to tail the **MySQL
binary log** directly — the same mechanism Debezium uses — and bypass the
polling claim loop entirely. Latency drops from "one poll interval" to a few
milliseconds.

**MySQL server requirements:**

```ini
# my.cnf
[mysqld]
binlog_format    = ROW
binlog_row_image = FULL
server_id        = 1            # any value, must be unique in the cluster
log_bin          = mysql-bin
gtid_mode        = ON           # recommended for safer resumption
enforce_gtid_consistency = ON
```

**Grants the reader user needs:**

```sql
CREATE USER 'outbox_reader'@'%' IDENTIFIED BY 'strong-password';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'outbox_reader'@'%';
GRANT SELECT ON shop.outbox TO 'outbox_reader'@'%';
```

**Install the optional peer dep:**

```bash
npm i @vlasky/zongji
```

**Usage:**

```ts
import { MysqlStore, MysqlBinlogRelay } from "@eventferry/mysql";
import { KafkaPublisher } from "@eventferry/kafka";

// IMPORTANT: claimFailedOnly=true so the internal retry loop only drains
// failures — pending rows are owned by the binlog stream.
const store = new MysqlStore({ pool, claimFailedOnly: true });
const publisher = new KafkaPublisher({ driver: "kafkajs", brokers, idempotent: true });

const relay = new MysqlBinlogRelay({
  store,
  publisher,
  binlog: {
    host: "localhost",
    user: "outbox_reader",
    password: "strong-password",
    database: "shop",
    table: "outbox",
    // serverId: 1_000_001,        // override if you have multiple readers
    // startPosition: { filename: "mysql-bin.000042", position: 12345 },
    // ssl: { ca: fs.readFileSync("ca.pem") },   // see "TLS and MySQL 8 auth" below
  },
});
await relay.start();
process.on("SIGTERM", () => relay.stop());
```

**TLS and MySQL 8 auth:**

MySQL 8 users default to `caching_sha2_password`. Over plain TCP, that plugin
sends the password encrypted with the server's RSA public key, and since
mysql2 3.23.1 the driver no longer fetches that key unasked. A reader on plain
TCP then fails with *"...needs the server's RSA public key..."* whenever the
server has not cached the user's credentials (after a restart, or before the
user's first TLS login). Pick one:

- `ssl` (recommended): an SSL profile name such as `"Amazon RDS"`, or mysql2
  `SslOptions` such as `{ ca: fs.readFileSync("ca.pem") }`. It is passed to
  mysql2 unchanged, so `rejectUnauthorized` defaults to `true`.
- `allowPublicKeyRetrieval: true`: lets mysql2 fetch the key over plain TCP.
  The key is not verified, so anyone on the network path can read the
  password. Use it only on a trusted network, such as a local container.

**Position persistence (at-least-once across restarts):**

MySQL has no server-side ack like Postgres logical replication, and the relay
does not persist its binlog position yet. Without `startPosition` it starts at
the **end** of the binlog (tail mode) and won't replay rows written before it
connected; those rows stay `pending`. After a restart (or when switching from
polling), drain them with one polling pass:
`new Relay({ store: new MysqlStore({ pool }), publisher }).tick()` until it
returns 0 (rows inserted during the drain can be published twice).

A batch that fails outright (for example the broker is down) is demoted to
`failed`, so the internal retry loop republishes it with the usual backoff and DLQ.

## Running on an older engine

`MysqlStore` requires `SELECT ... FOR UPDATE SKIP LOCKED` — MySQL 8.0.1+ or MariaDB 10.6+. On older engines (MySQL 5.7, MariaDB <10.6), the built-in `claimBatch` would serialize concurrent relays on the same rows, which defeats the purpose of running more than one. For shops stuck on a legacy engine, the supported workaround is the **claim-token pattern** below — proven, but not bundled because it requires a small schema addition and a different claim path.

### Schema addition

Add a `claim_token` column to the outbox table (one-time migration):

```sql
ALTER TABLE `outbox`
  ADD COLUMN `claim_token` CHAR(36) NULL,
  ADD INDEX `idx_outbox_claim_token` (`claim_token`);
```

### Claim path

Instead of `SELECT ... FOR UPDATE SKIP LOCKED → UPDATE → SELECT`, do **`UPDATE ... ORDER BY id LIMIT n` → `SELECT WHERE claim_token = ?`**. The UPDATE acquires row-level locks atomically; concurrent UPDATEs serialize briefly and the race-losers naturally pick up different rows on the next iteration.

```ts
import { randomUUID } from "node:crypto";

async function claimBatchLegacy(pool, table, batchSize, claimTimeoutMs = 60_000) {
  const token = randomUUID();

  // 1. Atomic claim — UPDATE acquires row locks; concurrent UPDATEs serialize.
  //    Subquery for strict head-of-aggregate ordering. The derived-table
  //    wrapper sidesteps MySQL 5.7's "can't specify target table in FROM" rule.
  await pool.query(
    `UPDATE \`${table}\`
       SET status = 1, claimed_at = NOW(3), claim_token = ?
     WHERE id IN (
       SELECT id FROM (
         SELECT o.id
         FROM \`${table}\` o
         WHERE (o.status = 0
                OR (o.status = 3 AND (o.next_retry_at IS NULL OR o.next_retry_at <= NOW(3))))
           AND (o.claimed_at IS NULL
                OR o.claimed_at <= DATE_SUB(NOW(3), INTERVAL ? MICROSECOND))
           AND NOT EXISTS (
             SELECT 1 FROM \`${table}\` e
             WHERE e.aggregate_id = o.aggregate_id
               AND e.id < o.id
               AND e.status IN (0, 1, 3)
           )
         ORDER BY o.id
         LIMIT ?
       ) AS eligible
     )`,
    [token, claimTimeoutMs * 1000, batchSize],
  );

  // 2. Read back exactly what we claimed.
  const [rows] = await pool.query(
    `SELECT * FROM \`${table}\` WHERE claim_token = ? ORDER BY id`,
    [token],
  );

  // 3. Clear the token so the row is markDone-able by id later (token slot
  //    is reusable on the next claim cycle). markDone / markFailed touch
  //    the row by id, NOT by token, so this clear is for hygiene.
  if (rows.length > 0) {
    await pool.query(
      `UPDATE \`${table}\` SET claim_token = NULL WHERE claim_token = ?`,
      [token],
    );
  }

  return rows;
}
```

### Caveats

- **Throughput** — UPDATE-based claim serializes briefly under concurrent claimers. Fine for low-to-mid hundreds of events/sec. For heavy traffic, upgrade the engine.
- **Correctness** — Race-free. The UPDATE's row-locking acquires exclusive locks on the targeted rows; concurrent claim losers re-evaluate the subquery on their next attempt and pick up different rows.
- **Maintenance** — Not covered by the package's test suite. If you ship this in production, integration-test it against your engine version.

This pattern is referenced from the [roadmap](https://github.com/SametGoktepe/eventferry/blob/main/ROADMAP.md#mysql--mariadb--eventferrymysql--shipped) under "documented fallback for older engines."

## What's still not in this package

- **No native low-latency waker** for the polling relay. MySQL has no
  `LISTEN/NOTIFY`; if you don't want binlog mode either, tune the relay's
  polling interval down (e.g. 100ms).
- **Built-in position persistence** for the binlog relay — for now, you persist
  the position yourself via the `onCommit` hook.

## Retention

The outbox table grows; `purgeDone` batch-deletes old `done` rows (run from
your own cron):

```ts
await store.purgeDone({ olderThanMs: 7 * 24 * 60 * 60 * 1000 }); // 7 days
```

📖 **Full documentation:** [github.com/SametGoktepe/eventferry](https://github.com/SametGoktepe/eventferry#readme)

## License

MIT
