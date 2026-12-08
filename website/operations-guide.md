---
title: Running the outbox relay in production
description: Production runbook for the eventferry outbox relay - pre-launch checklist, scaling many relays, retention, monitoring, graceful shutdown and failure modes.
---

# Running the outbox relay in production

Everything that matters for running eventferry in production: rollout checklist, scaling many relays, retention, monitoring, common failure modes.

This page assumes you've read [Core Concepts](/transactional-outbox-nodejs) and have a working setup. It's not a tutorial — it's the production runbook.

---

## Pre-launch checklist

Tick before traffic hits the relay in production.

### Database

- [ ] Outbox table migrated with `createMigrationSql`. Indexes match what the package ships (verify with `\d outbox` on Postgres, `SHOW INDEXES FROM outbox` on MySQL, `sp_helpindex` on SQL Server).
- [ ] `claimTimeoutMs` (default 60 s) larger than your slowest publish — measure on staging and leave generous headroom above the p99. If it expires mid-publish, the row is published twice.
- [ ] `purgeDone` scheduled (cron, sidecar, or startup task). `olderThanMs` is required and has no default; pick a retention window that fits your replay needs and table growth.
- [ ] Database has headroom — each enqueue is an extra `INSERT` inside your business transaction, and relays add claim queries.
- [ ] (Postgres) `wal_level=logical` set IF using `PostgresStreamingRelay`. Skip if polling-only.
- [ ] (MySQL) Binlog enabled (`log_bin`, `binlog_format=ROW`, `binlog_row_image=FULL`) IF using `MysqlBinlogRelay`. Skip if polling-only.
- [ ] (SQL Server) Service Broker or CDC set up IF using `MssqlServiceBrokerWaker` or the CDC waker. Skip if polling-only.

### Publisher

- [ ] `clientId` set to a meaningful service name (broker-side logs are useless with `"eventferry"` as the ID).
- [ ] `acks: -1` (default). Avoid `acks: 0` in production: the broker never confirms the write.
- [ ] `idempotent: true` (default). No reason to disable outside debugging.
- [ ] `validateTopicsOnConnect` populated with every topic the relay will publish to. Catches "topic doesn't exist" at startup instead of per-record later.
- [ ] DLQ topics provisioned (same partition count and retention as the source — DLQ traffic is usually < 0.01% of source, but you want headroom for incidents).
- [ ] (Transactional) `transactionalId` derived from per-instance runtime context. See [Transactions and EOS](/transactions-and-eos) for the multi-instance rules.
- [ ] (Transactional) `autoRecoverFromFence` decision matches your instance count. Single instance → safe to enable. Multiple instances → leave off.

### Observability

- [ ] Logger plumbed into every relay and publisher.
- [ ] `onBatchClaimed`, `onPublished`, `onFailed`, `onDead` relay hooks feeding your metrics.
- [ ] Tracing wired if you already run OpenTelemetry: the publisher `tracer` option and the store `tracing` option. See [Observability](/observability).
- [ ] `/healthz` endpoint backed by `publisher.healthCheck()`.
- [ ] Alert on `onDead(record, err)` — that's DLQ-rate. Rate of change, not absolute count.
- [ ] (Confluent driver) `onStats` wired if you want queue-depth / broker-latency dashboards.

### Schema / contract

- [ ] `defineOutbox(registry)` if your producer + consumer share a monorepo. Same registry both sides.
- [ ] Schema Registry serializer with `autoRegister: false` if production schemas are managed out-of-band.

---

## Scaling: run many relays

The stores' lock-free claim (`SKIP LOCKED` on Postgres and MySQL, `READPAST` on SQL Server) plus strict head-of-aggregate ordering let you run **N relays concurrently** without coordination. Common patterns:

### Active-active (default)

Run K replicas of the same relay deployment. Each independently calls `store.claimBatch`; rows are partitioned across them at claim time. Throughput grows with replicas until the database's claim query becomes the bottleneck.

```
┌──────────┐   ┌──────────┐   ┌──────────┐
│  Relay-A │   │  Relay-B │   │  Relay-C │   ← N replicas
└─────┬────┘   └─────┬────┘   └─────┬────┘
      │              │              │
      └──────────────┼──────────────┘
                     ▼
              ┌────────────┐
              │  Database  │ ← lock-free claims handle concurrency
              └────────────┘
```

No leader election, no coordinator, no shared state. Each relay is independent.

### Streaming mode

`PostgresStreamingRelay` and `MysqlBinlogRelay` own `pending` rows through the log stream and run an internal retry loop. Give them a store built with `claimFailedOnly: true`, so that loop only drains failed and orphaned rows and never competes with the stream for fresh ones.

```ts
const store = new PostgresStore({ pool, table: "outbox", claimFailedOnly: true });
```

### Shard by aggregate type

For very large workloads, run separate relays per aggregate domain. Each has its own outbox table (`outbox_orders`, `outbox_users`, `outbox_payments`) and its own publisher pool.

```ts
const ordersRelay = new Relay({
  store: new PostgresStore({ pool, table: "outbox_orders" }),
  publisher: ordersPublisher,
});

const usersRelay = new Relay({
  store: new PostgresStore({ pool, table: "outbox_users" }),
  publisher: usersPublisher,
});
```

Each domain scales independently. Trade-off: more moving parts, more deploys to coordinate.

---

## Retention

Run `store.purgeDone` periodically. eventferry has no built-in scheduler — pick a mechanism that fits your stack.

### Cron sidecar

```ts
// runs every hour as a separate process
import { PostgresStore } from "@eventferry/postgres";

const store = new PostgresStore({ pool, table: "outbox" });
const ONE_HOUR = 60 * 60 * 1000;

setInterval(async () => {
  const deleted = await store.purgeDone({
    olderThanMs: 7 * 24 * ONE_HOUR,
    batchSize: 1_000,
  });
  metrics.counter("outbox.purged", deleted);
}, ONE_HOUR);
```

### Inline at relay startup

```ts
await store.purgeDone({ olderThanMs: 7 * 24 * 60 * 60 * 1000, batchSize: 1_000 });
await relay.start();
```

Fine for small tables. For large tables, run it as a sidecar so the relay doesn't wait on cleanup. `createRetentionIndexSql(table)` adds an index that keeps purges cheap, and `maxRows` caps the work per call.

### Partitioning instead

For very high-volume outboxes you can instead partition the outbox table yourself and drop old partitions. eventferry doesn't ship or test this, so validate that the claim queries and indexes still behave on your partitioned table.

---

## Monitoring

Minimum signal set every production deployment should have:

| Signal | Source | Alert on |
|---|---|---|
| Outbox depth (pending rows) | `SELECT count(*) FROM outbox WHERE status = 0` | Sustained growth (claim rate < enqueue rate) |
| Stuck rows | Rows in `processing` (`status = 1`) with an old `claimed_at` | Any non-zero baseline (a relay crashed or `claimTimeoutMs` is too low) |
| DLQ rate | `onDead` hook count | Rate of change |
| Publish failures | `onFailed` hook count | Sustained increase |
| Relay errors | `onError` relay hook | Sustained > 0 |
| Producer fence rate | `onProducerFenced` publisher hook | Any non-zero: investigate `transactionalId` collisions |

### Alerting recipes

```ts
// 1. Outbox depth — sustained growth alert
new Relay({
  store,
  publisher,
  hooks: {
    onBatchClaimed: (count) => metrics.gauge("outbox.claim_size", count),
  },
});

// Out-of-band SQL probe:
setInterval(async () => {
  const { rows } = await pool.query(`SELECT count(*)::int AS n FROM outbox WHERE status = 0`);
  metrics.gauge("outbox.pending_depth", rows[0].n);
}, 30_000);

// Alert rule (prom):
// alert: OutboxBacklog
// expr: outbox_pending_depth > 10000 for 5m
// → Either publish rate dropped (broker outage) or business throughput spiked.
```

---

## Graceful shutdown

```ts
const relay = new Relay({ store, publisher });
await relay.start();

process.on("SIGTERM", async () => {
  log.info("SIGTERM received — draining");
  await relay.stop();                     // drains the in-flight batch, then disconnects the publisher and closes the store
  await pool.end();                       // the pool is yours to close
  process.exit(0);
});
```

`relay.stop()` is **drain-aware**: it stops claiming, waits for the in-flight batch to finish, stops the waker, disconnects the publisher and closes the store. If the process is killed mid-batch, rows left in `processing` become claimable by another replica after `claimTimeoutMs`.

Container orchestrators usually send `SIGTERM`, wait `terminationGracePeriodSeconds` (30 s by default on Kubernetes), then `SIGKILL`. Make the grace period longer than your slowest batch publish so a normal shutdown completes inside it.

---

## Failure modes & responses

| Symptom | Likely cause | Response |
|---|---|---|
| Outbox depth growing, publish rate steady | Broker outage upstream | Check broker logs; relays will catch up when broker recovers. |
| Outbox depth growing, no publishes happening | Relay crashed without restart | Check process supervisor; restart the relay. |
| Steady DLQ flow | Misconfigured topic, auth issue, or schema mismatch | Triage by `dlq-error-class`. See [Dead-Letter Queue](/dead-letter-queue). |
| Same row reclaimed and republished repeatedly | Slow batch publish > `claimTimeoutMs` | Increase `claimTimeoutMs` or reduce `batchSize`. |
| Producer fences in a loop | Two instances with same `transactionalId` | Make `transactionalId` unique per instance. See [Transactions and EOS](/transactions-and-eos). |
| `validateTopicsOnConnect` fails after deploy | Topic not provisioned, name typo | Either provision the topic (Terraform) or fix the relay config. |

---

## What's next

- **Troubleshooting recipes for specific symptoms** → [Troubleshooting](/troubleshooting)
- **Migration playbook between versions** → [Migrations and Upgrades](/migrations-and-upgrades)
- **API reference for every option mentioned above** → [API reference](/api-reference)
