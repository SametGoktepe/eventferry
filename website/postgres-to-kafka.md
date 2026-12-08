---
title: PostgreSQL to Kafka without Debezium
description: "Publish PostgreSQL outbox events to Kafka from Node.js with no Kafka Connect or JVM: SKIP LOCKED polling, LISTEN/NOTIFY wake-ups, or WAL streaming."
---

# PostgreSQL to Kafka without Debezium

`@eventferry/postgres` gets the events you write to a PostgreSQL outbox table onto Kafka (or Redpanda) from a plain Node.js process. There is no Kafka Connect cluster and no JVM to run. You pick one of three modes: polling with `FOR UPDATE SKIP LOCKED`, a `LISTEN/NOTIFY` waker for low latency, or a streaming relay that reads the WAL through logical replication.

To be clear about scope: eventferry streams the events of your **outbox table**, which you write in the same transaction as your business change. It does not capture arbitrary row changes from your other tables the way Debezium CDC does. If you need that, see [eventferry vs Debezium](/eventferry-vs-debezium).

PostgreSQL 13+ is supported. This page covers the store, the schema, the claim query and the trade-offs between the three modes.

---

## Install

```bash
npm i @eventferry/postgres @eventferry/core pg
# Optional, only for PostgresStreamingRelay:
npm i pg-logical-replication
```

`pg` and `pg-logical-replication` are peer dependencies, and `pg-logical-replication` is optional: install it only if you use the streaming relay.

---

## Migration

```ts
import { createMigrationSql } from "@eventferry/postgres";

await pool.query(createMigrationSql("outbox"));
```

`createMigrationSql(table)` returns idempotent DDL (`IF NOT EXISTS` throughout) covering the table and its indexes. Run it in your migration tool (Prisma, Drizzle, Kysely, plain `pg`, whatever). eventferry never runs migrations itself.

### What the table looks like

```sql
CREATE TABLE IF NOT EXISTS outbox (
  id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  message_id      UUID NOT NULL DEFAULT gen_random_uuid(),
  aggregate_type  VARCHAR(255) NOT NULL,
  aggregate_id    VARCHAR(255) NOT NULL,
  topic           VARCHAR(255) NOT NULL,
  "key"           TEXT,                           -- optional explicit Kafka key
  payload         JSONB NOT NULL,
  headers         JSONB NOT NULL DEFAULT '{}'::jsonb,
  trace_id        VARCHAR(64),
  status          SMALLINT NOT NULL DEFAULT 0,    -- 0=pending 1=processing 2=done 3=failed 4=dead
  attempts        INT NOT NULL DEFAULT 0,
  next_retry_at   TIMESTAMPTZ,
  claimed_at      TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  processed_at    TIMESTAMPTZ
);
```

Three indexes come with it:

- `idx_outbox_ready` on `(id) WHERE status IN (0, 1, 3)`: the claim query's id-ordered scan over unfinished rows. `processing` is included so the reaper can find timed-out rows, while `done` and `dead` rows are excluded so the index stays small.
- `idx_outbox_agg_order` on `(aggregate_id, id) WHERE status IN (0, 1, 3)`: supports the per-aggregate head check.
- `uq_outbox_message_id`, a unique index on `message_id`, for dedup and idempotency lookups.

Index names follow the table name (`idx_<table>_ready`, and so on).

Two optional SQL helpers are separate from the main migration:

- `createRetentionIndexSql(table)` adds a partial index on `processed_at WHERE status = 2` that speeds up `purgeDone`. Skip it unless retention scans are slow.
- `createNotifyTriggerSql(table, channel)` and `createPublicationSql(table, publication)` are covered with their relays below.

The table name is yours to pick. Multiple outboxes per database (for example `outbox_orders` and `outbox_users`) are fine; each gets its own `PostgresStore`.

---

## `PostgresStore`

```ts
import { PostgresStore } from "@eventferry/postgres";

const store = new PostgresStore({
  pool,                        // pg.Pool
  table: "outbox",             // matches the createMigrationSql argument
  claimTimeoutMs: 60_000,      // default, see below
  claimFailedOnly: false,      // default: claim pending rows too
});
```

| Option | Default | What it does |
|---|---|---|
| `pool` | required | A `pg` `Pool` (anything with a compatible `query`). The store uses it for claims and acknowledgements. |
| `table` | `"outbox"` | The table name passed to `createMigrationSql`. Validated as an identifier. |
| `claimTimeoutMs` | `60_000` | A row stuck in `processing` for longer than this is treated as abandoned and can be reclaimed. Keep it comfortably above your slowest publish, or a slow but alive relay gets its in-flight rows reclaimed and republished (a duplicate). |
| `claimFailedOnly` | `false` | If `true`, the claim never takes `pending` rows, only `failed` rows that are due and timed-out `processing` rows. Set it when a streaming relay owns the `pending` rows. |
| `tracing` | none | A `{ inject(carrier) }` trace propagator. When set, `enqueue` writes the active W3C trace context into the row's headers. |

### Enqueue inside your transaction

```ts
const client = await pool.connect();
try {
  await client.query("BEGIN");

  // ...business changes...

  await store.enqueue(client, {
    topic: "orders.created",
    aggregateType: "order",
    aggregateId: order.id,
    payload: { orderId: order.id, total: order.total },
    headers: { "x-tenant": tenantId },         // optional
    key: order.customerId,                      // optional, becomes the Kafka message key
    messageId: crypto.randomUUID(),             // optional, generated if absent
    traceId: getCurrentTraceId(),               // optional
  });

  await client.query("COMMIT");
} catch (err) {
  await client.query("ROLLBACK");
  throw err;
} finally {
  client.release();
}
```

`enqueue` takes the **same `client`** that owns your business transaction. The outbox row commits or rolls back with it, so one side can never survive the other. It returns the message id.

---

## The claim query

The heart of strict head-of-aggregate ordering. The store emits one statement, a CTE that selects and flips the rows in a single round trip:

```sql
WITH due AS (
  SELECT o.id
  FROM outbox o
  WHERE (
        o.status = 0                                         -- omitted when claimFailedOnly
     OR (o.status = 3 AND (o.next_retry_at IS NULL OR o.next_retry_at <= now()))
     OR (o.status = 1 AND o.claimed_at IS NOT NULL            -- reaper: claim timed out
           AND o.claimed_at <= now() - ($2 * interval '1 millisecond'))
  )
  AND NOT EXISTS (
        SELECT 1 FROM outbox earlier
        WHERE earlier.aggregate_id = o.aggregate_id
          AND earlier.id < o.id
          AND earlier.status IN (0, 1, 3)
  )
  ORDER BY o.id
  LIMIT $1
  FOR UPDATE SKIP LOCKED
)
UPDATE outbox AS o
SET status = 1, claimed_at = now()
FROM due
WHERE o.id = due.id
RETURNING ...;
```

Things to notice:

- **`SKIP LOCKED`** means concurrent relays never block each other and never claim the same row.
- The `NOT EXISTS` clause is what enforces per-aggregate ordering. A row is claimable only when no earlier row of the same aggregate is still unfinished (`pending`, `processing` or `failed`). So at most one row per aggregate is in flight at a time, across all relays, and a failed row blocks its successors until it is `done` or `dead`.
- `done` and `dead` rows are terminal and do not block, so a poison message routed to the dead-letter queue does not stall its aggregate forever.
- The reaper window is computed **server-side** (`now() - ...`), so clock skew between the relay process and the database host is irrelevant.

---

## Three modes: pick by latency versus setup cost

| Mode | How it wakes | Ordering | Needs |
|---|---|---|---|
| `Relay` (polling) | every `pollIntervalMs` when idle | strict per aggregate | nothing |
| `Relay` + `PostgresNotifyWaker` | `LISTEN/NOTIFY` on commit | strict per aggregate | a trigger |
| `PostgresStreamingRelay` | logical replication (WAL) | best effort | `wal_level = logical`, a publication |

### `Relay` (polling, from `@eventferry/core`)

The default. When idle it waits `pollIntervalMs` (default 200 ms) between claims.

```ts
import { Relay } from "@eventferry/core";

const relay = new Relay({
  store,
  publisher,
  batchSize: 100,        // default
  pollIntervalMs: 200,   // default
  retry: { maxAttempts: 5 },
});
await relay.start();
```

**Use when:** you can tolerate roughly a poll interval of enqueue-to-publish latency. It needs no cluster configuration and works on any PostgreSQL.

### `PostgresNotifyWaker`

`LISTEN/NOTIFY` wakes the polling relay as soon as a row commits. The claim path is unchanged; the relay just does not sit out the rest of its poll interval when work has arrived.

```ts
import { Client } from "pg";
import { Relay } from "@eventferry/core";
import { PostgresNotifyWaker, createNotifyTriggerSql } from "@eventferry/postgres";

await pool.query(createNotifyTriggerSql("outbox", "outbox")); // table, channel

const relay = new Relay({
  store,
  publisher,
  pollIntervalMs: 5_000, // now only a safety net
  waker: new PostgresNotifyWaker({
    connect: () => new Client({ connectionString: process.env.DATABASE_URL }),
    channel: "outbox",
  }),
});
await relay.start();
```

The trigger is **not** part of `createMigrationSql`; install it with `createNotifyTriggerSql`. It fires `pg_notify` once per `INSERT` statement with an empty payload (the relay re-claims from the table, which also sidesteps the 8 KB `NOTIFY` limit), and `NOTIFY` is delivered only when the transaction commits. The channel name must match between the trigger and the waker.

`connect` must create a dedicated `pg.Client`, not a pooled one, because the `LISTEN` connection is held for the relay's whole lifetime. If the connection drops, the waker reconnects (`reconnectDelayMs`, default 1000) and polling covers the gap, so a dropped connection cannot lose an event.

**Use when:** you want low latency on a vanilla PostgreSQL without touching `wal_level`.

### `PostgresStreamingRelay`

Logical replication. The relay subscribes to the `pgoutput` stream and publishes `INSERT`s on the outbox table straight from the WAL, with no claim query on the happy path.

```ts
import {
  PostgresStore,
  PostgresStreamingRelay,
  createPublicationSql,
} from "@eventferry/postgres";

await pool.query(createPublicationSql("outbox", "outbox_pub"));

const streaming = new PostgresStreamingRelay({
  store: new PostgresStore({ pool, claimFailedOnly: true }), // the stream owns pending rows
  publisher,
  replication: {
    connectionString: process.env.DATABASE_URL!,
    slot: "outbox_slot",           // logical replication slot, created if absent
    publication: "outbox_pub",     // must exist: see createPublicationSql
    table: "outbox",
  },
  dlq: { topic: "orders.dlq" },
});
await streaming.start();
```

**Requirements:**
- `wal_level = logical` on the cluster.
- A role with the `REPLICATION` privilege.
- A free replication slot and WAL sender for the relay.
- `pg-logical-replication` installed.

**How it behaves:**
- It is at-least-once. A commit's position is acknowledged only after its batch is handled, so a crash re-streams and republishes, and consumers must be idempotent.
- Failed publishes are demoted to `failed` and retried by an internal claim loop with the usual backoff and DLQ handling. `failedPollIntervalMs` (default 5000) sets that loop's interval.
- Ordering is **best effort** per aggregate: a retried failure lands after later rows of the same aggregate. Use the polling relay when strict ordering matters.
- A replication slot only sees commits made after it exists. When switching a live outbox from polling to streaming, start the streaming relay first (it creates the slot), then drain the already-`pending` rows with one polling pass, for example `new Relay({ store: new PostgresStore({ pool }), publisher }).tick()` until it returns `0`. Rows written during the drain may be published twice.
- An unused slot makes the server retain WAL. If you retire a streaming relay, drop its slot.

**Use when:** you control the cluster configuration and want to lower database load and polling latency, and best-effort ordering is acceptable.

---

## `purgeDone` retention

The store ships a batched delete for `done` rows older than a cutoff:

```ts
await store.purgeDone({
  olderThanMs: 7 * 24 * 60 * 60 * 1000,   // 7 days
  batchSize: 1_000,                       // default; delete in chunks to avoid long locks
});
```

It returns the number of rows deleted, and takes an optional `maxRows` cap per call. Only `done` rows are purged; `dead` rows stay in place for inspection. Run it from cron, a sidecar or a startup task, because eventferry has no built-in scheduler. If scans get slow, add `createRetentionIndexSql`.

---

## Observability

The store does not log on its own. Pass a `Logger` and hooks to the relay to route diagnostics and metrics:

```ts
const relay = new Relay({
  store,
  publisher,
  logger: pinoAdapter,                    // anything with { debug, info, warn, error }
  hooks: {
    onBatchClaimed: (n) => metrics.gauge("outbox.claim_size", n),
    onFailed: (record, err, willRetry) =>
      metrics.counter("outbox.failed", 1, { willRetry }),
  },
});
```

Full hook list and tracing setup: [Observability](/observability).

---

## What's next

- **The MySQL equivalent** → [MySQL binlog to Kafka](/mysql-binlog-to-kafka)
- **Configure the publisher** → [Kafka Publisher](/kafka-publisher)
- **Run multiple relays in production** → [Operations Guide](/operations-guide)
- **Understand the claim invariants** → [Transactional outbox in Node.js](/transactional-outbox-nodejs)
