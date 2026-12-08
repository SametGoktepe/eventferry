---
title: "Kafka transactions and exactly-once (EOS) in Node.js"
description: "Kafka transactions and exactly-once (EOS) in Node.js with eventferry: idempotent and transactional producers, transactionalId rules, and fenced recovery."
---

# Kafka transactions and exactly-once (EOS) in Node.js

Idempotent vs transactional producers, the **fenced restart** path, multi-instance transactional strategy, and the `transactionalId` rules you cannot break without losing the broker-side guarantee.

> [!IMPORTANT]
> **Delivery stays at-least-once end to end.** The transactional producer makes the **relay → broker hop** atomic and free of duplicates on the wire. It does not cover the database side: if the relay publishes a batch and crashes before the rows are marked done, those rows are published again after the claim times out. Consumers must still be idempotent. See [Delivery Guarantees](/delivery-guarantees).

eventferry's at-least-once contract works with the default idempotent producer everywhere. The transactional producer is an opt-in that adds atomic batches on the broker; follow the multi-instance rules below when you use it.

---

## Idempotent producer — the default

```ts
new KafkaPublisher({
  brokers,
  idempotent: true,                       // default true
  maxInFlightRequests: 5,                 // ≤5 when idempotent
});
```

Kafka's idempotent producer assigns a producer id (PID) at first connect and a per-partition sequence number to every record. The broker dedups on (PID, partition, sequence), so a retried record is written once — no duplicates on the wire from producer retries.

**Limits of idempotent alone:**
- Dedup scope is **per producer instance**. If your producer crashes and restarts, it gets a fresh PID, so the broker cannot recognize a record the previous process already wrote. A relay crash between publish and mark-done can therefore still produce a duplicate; that is the at-least-once contract.
- Dedup scope is **per partition**. Doesn't help across partitions.
- No cross-record atomicity. You can't "publish 5 records or none."

For most outbox workloads, idempotent + at-least-once is the right contract. Reach for the transactional producer when you need cross-record atomicity, that is, when downstream consumers must see a published batch as a unit.

---

## Transactional producer (EOS)

```ts
new KafkaPublisher({
  brokers,
  transactional: true,
  transactionalId: "orders-publisher",
});
```

The transactional producer wraps each `sendBatch` in a Kafka transaction (begin → send → commit, or abort on error). Consumers configured with `isolation.level=read_committed` see all-or-nothing batches — no half-published batch becomes visible to them. On the kafkajs driver, a transactional producer also pins `maxInFlightRequests` to 1.

eventferry's `sendBatch` is one Kafka transaction. The relay's claim batch (`batchSize`, default `100`) is passed to the publisher in one call, so it is the atomic unit on the broker too. If a batch aborts, every record in it is reported as failed and goes through the relay's normal retry path.

### The `transactionalId` rule

`transactionalId` must be:

1. **Stable** across a single instance's restarts — so the broker recognizes the restarted producer as the same logical actor and lets it abort any pending transaction from the previous epoch.
2. **Unique** across instances — so two replicas of your service don't fence each other in a loop.

These two rules are in tension. A literal constant (`"orders-publisher"`) is stable but not unique. A random UUID per process is unique but not stable. Neither works.

**The right pattern: derive it from per-pod runtime context.** Use the callable form:

```ts
new KafkaPublisher({
  brokers,
  transactional: true,
  transactionalId: () =>
    `${process.env.POD_NAME}-${process.env.HOSTNAME}-${replicaIndex()}`,
});
```

Pod name on Kubernetes, ECS task ID on Fargate, AZ + replica index on a StatefulSet — anything that's deterministic per instance and unique across instances. The callable is resolved at `connect()` time, so dynamic context (resolved after process start) is fine.

---

## Producer-fenced restart

`PRODUCER_FENCED` and `INVALID_PRODUCER_EPOCH` errors classify as `errorKind: "fenced"` — a distinct kind from `fatal` because some fences are **transient**:

- Broker restart (rolling deploy on MSK).
- Network partition recovery.
- A real multi-instance collision.

eventferry can't tell the cause from the wire; it surfaces the kind and lets you decide.

### `autoRecoverFromFence: true`

Opt in to a single transparent reconnect-and-retry:

```ts
new KafkaPublisher({
  brokers,
  transactional: true,
  transactionalId: "orders-publisher",
  autoRecoverFromFence: true,
});
```

When a publish batch reports a fence:

1. The `onProducerFenced(error)` hook fires (regardless of the recovery flag — informational).
2. The driver disconnects + reconnects (`initTransactions` re-runs for transactional producers).
3. The same batch is resent **once**.
4. Still fenced? The publisher gives up and surfaces the failures unchanged. The relay then treats them as terminal, exactly like `fatal`: DLQ and mark dead. If the DLQ publish fails too, the record stays retryable instead of being lost.

Concurrent fenced publishes share a single in-flight reconnect — the producer is never torn down twice while a recovery is in progress.

### When to enable it

Enable when you're running a **single producer instance** against transient brokers (rolling restarts, network blips). A fence is almost certainly a transient epoch mismatch.

**Leave it OFF** when you're running **multiple producer instances**. Cross-instance fence is the broker telling the loser instance to stop — silently retrying again creates a thrashing leadership flip. Use a unique `transactionalId` per instance instead, and let the fence propagate so observability catches the collision.

Default is `false`, which keeps multi-instance behavior free of surprises.

---

## Multi-instance EOS — the decision tree

```
Are you running multiple replicas with the same workload?
│
├─ No (single instance) ──► transactionalId can be a constant.
│                          autoRecoverFromFence: true is safe.
│
└─ Yes ────────────────► transactionalId MUST be unique per instance.
                         Callable form, derived from pod/replica context.
                         autoRecoverFromFence: false (default).
                         Monitor onProducerFenced — non-zero rate means a
                         transactionalId collision worth investigating.
```

### Anti-patterns

| Don't | Why |
|---|---|
| `transactionalId: "publisher"` on 3 replicas | All 3 fence each other in a loop. |
| `transactionalId: crypto.randomUUID()` | Loses transaction recovery on restart — fresh UUID = fresh producer = no abort of the previous epoch's open txn. |
| Forgetting `transactionalId` while `transactional: true` | Throws when the publisher is constructed. |
| Single instance + `transactional: true` without enabling `autoRecoverFromFence` | A transient fence (for example during a broker rolling restart) goes to the DLQ instead of being recovered. |

---

## `acks` and durability

```ts
new KafkaPublisher({ brokers, acks: -1 });  // default
```

`acks: -1` waits for all in-sync replicas before acking. The strongest durability — survives a broker crash mid-write.

`acks: 1` waits only for the leader. Faster, but loses the record if the leader crashes before replication. Acceptable for non-critical workloads.

`acks: 0` is fire-and-forget. **Never use it with the outbox pattern** — the relay would mark rows `done` without proof the broker accepted them.

---

## Transaction timeout

```ts
new KafkaPublisher({
  brokers,
  transactional: true,
  transactionalId: "...",
  transactionTimeoutMs: 60_000,
});
```

The broker-side ceiling on how long a transaction can stay open before auto-abort (`transaction.timeout.ms`). The example value is 60 seconds; the broker caps it at its own `transaction.max.timeout.ms`. If you leave it unset, the driver's default applies.

Set higher when your `sendBatch` legitimately takes minutes (massive batches, slow links). Otherwise leave default — a longer timeout just delays detection of a stuck producer.

---

## Abort-aware hook

```ts
new KafkaPublisher({
  brokers,
  hooks: {
    onTransactionAbort: (err) => {
      log.warn("txn aborted", { err: err.message });
      metrics.counter("kafka.txn_abort", 1);
    },
  },
});
```

Fires when `sendBatch`'s abort path runs (mid-batch driver error, broker rejection). The driver still aborts the underlying transaction and returns per-record failures — the hook is best-effort observability, and a throwing hook never breaks the abort path.

---

## What's next

- **General error classification** → [Reliability and Error Handling](/reliability-and-error-handling)
- **Why consumers must stay idempotent** → [Delivery Guarantees](/delivery-guarantees)
- **Consumer-side `read_committed` recommendation** → [Consuming Events](/consuming-events)
- **Production rollout checklist** → [Operations Guide](/operations-guide)
