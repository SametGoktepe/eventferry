---
title: "Delivery guarantees: at-least-once and per-aggregate ordering"
description: "What eventferry guarantees from database commit to Kafka ack: at-least-once delivery, per-aggregate ordering, and what consumers must do about duplicates."
---

# Delivery guarantees: at-least-once and per-aggregate ordering

What eventferry promises end to end, where each guarantee is enforced, and which neighboring patterns it deliberately does not implement. Read this alongside [Retries, backoff and Kafka error handling](/reliability-and-error-handling) (the response to failures) and [Transactions and EOS](/transactions-and-eos) (the transactional producer on the Kafka side).

---

## The contract

eventferry gives you **at-least-once delivery** from a committed database write to a Kafka broker acknowledgement, with **strict per-aggregate ordering** preserved across retries and across any number of relay instances.

Two consequences:

1. **No event is lost** as long as the database write committed. An event exists if and only if its transaction committed.
2. **Some events may be delivered more than once** during failure recovery. Consumers must be idempotent.

The transactional producer (`transactional: true`) makes each published batch atomic on the broker. That is exactly-once only for the broker hop, not for the whole pipeline: the relay can still publish a row twice (see below), so end-to-end delivery stays at-least-once.

Anything outside this contract (synchronous publish-then-commit, queue-first-then-DB, a disk log as outbox) is a different pattern with different trade-offs. See [Patterns we don't implement](#patterns-we-dont-implement).

---

## The four guarantees in the pipeline

The reliability story is four independent guarantees chained together:

```
[1] DB write + outbox row     ->  atomic via your DB transaction
[2] outbox row -> claim       ->  no double-claim via SKIP LOCKED / READPAST
[3] claim -> publish          ->  retry + classify + DLQ via errorKind
[4] publish -> broker ack     ->  acks=all, idempotent producer, optional EOS
```

### 1. Atomic write of business data and outbox row

The outbox row goes into the **same database transaction** as your business write. Either both commit or both roll back. This is the only way to avoid the dual-write bug.

```ts
const client = await pool.connect();
try {
  await client.query("BEGIN");
  await client.query("INSERT INTO orders (id, total) VALUES ($1, $2)", [id, total]);
  await store.enqueue(client, {
    topic: "orders.created",
    aggregateType: "order",
    aggregateId: id,
    payload: { orderId: id, total },
  }); // same connection, same transaction
  await client.query("COMMIT");
} catch (e) {
  await client.query("ROLLBACK");
  throw e;
} finally {
  client.release();
}
```

`enqueue` accepts the caller's transaction handle (a `pg` client, a `mysql2` connection, an `mssql` transaction) instead of opening its own. See [Transactional outbox in Node.js](/transactional-outbox-nodejs).

**Failure mode:** the application crashes after the `INSERT` but before `COMMIT`. The database rolls both back: no outbox row, no business data, no event.

### 2. At most one relay claims a row

`claimBatch` uses engine-specific locking so two concurrent relays never claim the same row:

- **PostgreSQL:** `SELECT ... FOR UPDATE SKIP LOCKED`
- **MySQL / MariaDB:** `SELECT ... FOR UPDATE SKIP LOCKED` (MySQL 8.0.1+, MariaDB 10.6+)
- **SQL Server:** `READPAST` with `UPDLOCK` and `ROWLOCK` hints

See [Postgres to Kafka](/postgres-to-kafka), [MySQL to Kafka](/mysql-binlog-to-kafka) and [SQL Server to Kafka](/sql-server-cdc-to-kafka) for the details and gotchas.

**Failure mode:** a relay crashes after claiming a row but before publishing. The row stays `processing` with its `claimed_at` stamp. Once it is older than `claimTimeoutMs` (default 60 000 ms, a store option), any relay claims it again. Ordering is preserved because the claim query still only returns the head of each aggregate.

### 3. Publish: retry with classification, then DLQ

Every failed publish carries an `errorKind`. The relay reads it to decide whether to retry, requeue or dead-letter. The full taxonomy is in [Retries, backoff and Kafka error handling](/reliability-and-error-handling):

- `retriable`: backoff and retry until `maxAttempts`
- `backpressure`: requeue without consuming a retry attempt
- `quota`: retry with the backoff multiplied by `quotaMultiplier` (default 5)
- `fatal`, `poison`, `fenced`: no retry, straight to the DLQ and `dead`

**Failure mode:** publishing keeps failing past `maxAttempts`. The row becomes `dead` and, if a DLQ topic is configured, a copy is published there. The committed database write is untouched. If the DLQ publish itself fails, the row goes back to `failed` and is retried later; it is never dropped. See [Dead-letter queues](/dead-letter-queue).

### 4. Broker acknowledges the write

`acks: -1` is the default, so the publisher waits for all in-sync replicas. The idempotent producer is also the default (`idempotent: true`): the broker deduplicates retries from the same producer session, so a retried send does not double-write on the wire.

```ts
new KafkaPublisher({
  brokers,
  acks: -1, // default
  idempotent: true, // default
});
```

`acks: 0` (fire and forget) is incompatible with the outbox pattern: the relay would mark rows `done` without any proof the broker accepted them. Do not use it.

The relay marks rows `done` only after the publisher reports success. If the process dies between the broker ack and `markDone`, the row is published again after the claim timeout. That is the at-least-once window, and idempotent-producer dedup does not cover it because it is a new publish. For atomic batches on the broker, opt into the transactional producer: see [Transactions and EOS](/transactions-and-eos).

---

## What at-least-once means for consumers

The contract ends at the broker ack. Deduplication is the consumer's job.

### Option A: de-duplicate on the message id

Every message carries a `message-id` header (the outbox row's `messageId`; supply your own with `messageId` at enqueue time). Alongside it the relay sets `aggregate-type`, `aggregate-id`, `content-type`, and `trace-id` when a trace context exists. Keep a "seen ids" store (Redis, a database table, whatever you already run) and skip repeats.

```ts
const m = decode(message); // from @eventferry/kafka/consume: headers become strings
const messageId = m.headers["message-id"];
const firstTime = await redis.set(`seen:${messageId}`, "1", "NX", "EX", 3600);
if (!firstTime) return; // duplicate, skip
await processEvent(event);
```

This is the standard approach for at-least-once consumers.

### Option B: make the handler naturally idempotent

Upserts, "set status to X" updates and deletes by key can be applied twice with no effect. Where you can, prefer this over a seen-ids store.

A transactional producer paired with `isolation.level=read_committed` consumers hides batches from aborted Kafka transactions, but it does not remove duplicates from a re-publish after a claim timeout. You still need A or B. See [Consuming events](/consuming-events).

---

## Strict per-aggregate ordering

A row is claimable only when it is the **head of its aggregate**: no earlier row (lower `id`) with the same `aggregateId` is still `pending`, `processing` or `failed`. So:

- Events of the **same aggregate** (all events for one order) are published in insertion order, with at most one in flight at a time, across all relays.
- A failed or orphaned row at the head **blocks its successors** until it succeeds or becomes `dead`. `done` and `dead` rows do not block, so a poison message sent to the DLQ does not stall its aggregate.
- Events of **different aggregates** are claimed and published in parallel and may interleave.

The `aggregateId` is the default Kafka message key (override it with `key`), and Kafka routes one key to one partition, so a consumer sees one aggregate's events in commit order.

> [!NOTE]
> `PostgresStreamingRelay` and `MysqlBinlogRelay` publish straight from the log and use the claim loop only for retries. They give up strict ordering when a retried failure lands after later rows of the same aggregate. The polling `Relay`, with or without a waker, keeps strict ordering.

---

## Patterns we don't implement

### Publish-then-commit

> Publish to Kafka first, commit the database only if the publish succeeds.

This is not the outbox pattern. The publish can be acknowledged and the commit then fail (network blip, deadlock, constraint violation), leaving a published event for state that does not exist. The outbox is deterministic instead: the database transaction is the single source of truth and the relay faithfully propagates it.

### Queue-first, then database

> Write to Kafka first, then write to the database.

If the Kafka write succeeds and the database write fails, consumers react to state that does not exist, and compensation needs sagas. This is only correct in event-sourcing systems where Kafka is the source of truth and the database is a downstream projection.

### Durable file log, then publish

> Write to a local append-only log on disk, replay to Kafka on recovery.

The `OutboxStore` interface is storage-agnostic, so you could implement it over a file. eventferry does not ship one because the database transaction would stop being the atomic boundary, and replication and failover of that log become your problem.

### Exactly-once without consumer de-duplication

Kafka's transactional producer plus `read_committed` consumers gives exactly-once semantics inside a Kafka topology. For an effect outside Kafka (a database update, an API call), the consumer still has to deduplicate. eventferry implements the publish-side half (see [Transactions and EOS](/transactions-and-eos)).

---

## Comparison with adjacent patterns

| Pattern | Atomicity vs DB | Ghost-event risk | Operator burden |
| --- | --- | --- | --- |
| **Transactional outbox** (eventferry) | Atomic, same DB transaction | None | Run the relay process |
| Publish-then-commit | Best effort | High: publish acked, DB rolled back | Consumers must compensate |
| Queue-first, DB second | None | High: publish acked, DB never written | Sagas for compensation |
| CDC at the database layer (e.g. Debezium) | The database's own log | None | Run Kafka Connect and connectors; see [eventferry vs Debezium](/eventferry-vs-debezium) |

---

## Settings that shape the contract

| Setting | Default | Effect |
| --- | --- | --- |
| `acks` (`KafkaPublisher`) | `-1` | All in-sync replicas. `acks: 1` weakens to leader-only; `acks: 0` breaks the contract. |
| `idempotent` (`KafkaPublisher`) | `true` | Broker-side dedup of producer retries. |
| `transactional` (`KafkaPublisher`) | `false` | Opt-in atomic batches on the broker. |
| `autoRecoverFromFence` (`KafkaPublisher`) | `false` | Opt-in single reconnect and retry after a producer fence. |
| `retry.maxAttempts` (`Relay`) | `5` | Total publish attempts before a row becomes `dead`. |
| `batchSize` (`Relay`) | `100` | Rows claimed and published per cycle. |
| `pollIntervalMs` (`Relay`) | `200` | Idle wait between polls; a waker can cut it short. |
| `claimTimeoutMs` (store) | `60000` | How long a `processing` row can sit before another relay reclaims it. Set it above your worst-case publish latency or slow publishes get duplicated. |

See the [Operations guide](/operations-guide) for production tuning.

---

## What's next

- [Retries, backoff and Kafka error handling](/reliability-and-error-handling)
- [Transactions and EOS](/transactions-and-eos): atomic batches, fenced producers, multi-instance setups
- [Consuming events](/consuming-events): de-duplication, trace context, `read_committed`
- [Dead-letter queues](/dead-letter-queue): inspection and replay
- [Operations guide](/operations-guide): production rollout checklist
