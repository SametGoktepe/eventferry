---
title: "Kafka admin operations and topic validation"
description: "Kafka admin operations and topic validation in eventferry: publisher.admin(), ensureTopics, growPartitions and validateTopicsOnConnect for startup checks."
---

# Kafka admin operations and topic validation

`KafkaPublisher` exposes a typed admin surface for listing, describing, and provisioning topics — no need for a separate admin client just to bootstrap a topic in CI or a test. It works on both the kafkajs and confluent drivers.

The admin surface is **deliberately a subset** of the full Kafka AdminClient. ACL management, quota inspection, and consumer-group operations are intentionally out of scope; reach for the underlying client's own admin (for example kafkajs's `Admin`) when you need them.

---

## `publisher.admin()`

Borrow a connected admin client:

```ts
const admin = await publisher.admin();
try {
  const topics = await admin.listTopics();
  const desc = await admin.describeTopics(["orders.created"]);
  console.log(desc[0].partitions.length);
} finally {
  await admin.close();
}
```

The returned `KafkaAdmin` is already connected; the **caller** owns the lifecycle and must `close()` it.

Methods on `KafkaAdmin`:

| Method | Returns | Notes |
|---|---|---|
| `listTopics()` | `string[]` | All topic names visible to this principal, including internal topics. |
| `describeTopics(topics)` | `TopicMetadata[]` | Partition / leader / ISR per topic. Missing topics return `partitions: []` — no try/catch needed. |
| `createTopics(specs)` | `void` | Idempotent at this layer. Existing topics are silently skipped (a topic-exists error is swallowed). |
| `createPartitions(specs)` | `void` | Grow a topic's partition count to `totalCount`. Kafka does not support shrinking; specs equal to the current count are skipped. |
| `close()` | `void` | Disconnect the admin client. |

---

## `publisher.ensureTopics()`

Idempotent provisioning on top of the admin surface:

```ts
await publisher.ensureTopics([
  { topic: "orders.created", numPartitions: 12, replicationFactor: 3 },
  { topic: "orders.created.dlq", numPartitions: 3, replicationFactor: 3,
    configEntries: { "retention.ms": "604800000" } },
]);
```

`replicationFactor` and `numPartitions` default to the cluster's broker settings when omitted.

What it does:
- Creates topics that don't exist.
- Skips topics that already exist — no error, no surprise alter.

What it does NOT do (by design):
- **Reconcile replication factor** on existing topics — Kafka has no safe in-place alter (replication changes require partition reassignment).
- **Reconcile `configEntries`** on existing topics — use `kafka-configs.sh` or the underlying client's own admin (kafkajs's `alterConfigs`) if you need that.

### Growing partitions

Use `{ growPartitions: true }` to also expand existing topics whose partition count is below the requested `numPartitions`:

```ts
await publisher.ensureTopics(
  [{ topic: "orders.created", numPartitions: 24 }],
  { growPartitions: true },
);
```

**Warning:** growing partitions changes the key-hash distribution. A record that previously landed on partition 3 may now land on partition 17. If your consumers rely on strict per-key ordering and have committed offsets across the old partition layout, growing partitions mid-flight breaks that ordering. Plan partition growth as a planned migration, not a hot-path operation.

---

## `validateTopicsOnConnect`

Fail-fast at startup if expected topics are missing:

```ts
new KafkaPublisher({
  brokers,
  validateTopicsOnConnect: ["orders.created", "orders.created.dlq", "events"],
});
```

`connect()` connects the producer, then opens an admin, runs `listTopics`, and throws a single descriptive error naming **every** missing topic. If the check fails, the producer is disconnected again, and the admin is always closed. The check runs before the `onConnect` hook fires.

Empty list or omitted option skips the check entirely.

**Why this matters:** many managed clusters run with `auto.create.topics.enable=false`. Without `validateTopicsOnConnect`, your service connects happily, sits idle until the first publish, and only then fails on the missing topic. Catching it at startup means your readiness probe fails immediately and your deploy never goes green.

---

## Typical bootstrap pattern

```ts
const publisher = new KafkaPublisher({ brokers, /* ... */ });
await publisher.connect();

if (process.env.NODE_ENV !== "production") {
  // In dev / CI / tests, provision the topics we need.
  await publisher.ensureTopics([
    { topic: "orders.created", numPartitions: 12, replicationFactor: 1 },
    { topic: "orders.created.dlq", numPartitions: 3, replicationFactor: 1 },
  ]);
} else {
  // In prod, just fail fast if the operator hasn't provisioned them.
  // (validateTopicsOnConnect ran inside .connect() already)
}
```

In production, **topics are infrastructure**, usually provisioned by your infrastructure tooling rather than by the application. `ensureTopics` is best suited to tests and bootstrapped dev environments.

---

## When the driver doesn't implement `admin()`

Custom drivers that don't implement the optional `admin?()` method get a clear error from `publisher.admin()`:

```
KafkaPublisher: configured driver does not implement admin().
Use the built-in kafkajs or confluent driver, or extend your custom driver.
```

`publisher.healthCheck()` degrades gracefully and returns `{ ok: false, error }` instead of throwing. `ensureTopics` and `validateTopicsOnConnect` need the admin, so they throw the same error.

---

## What's next

- **Health checks** → [Observability](/observability)
- **Production bootstrap checklist** → [Operations Guide](/operations-guide)
- **Configure the publisher** → [Kafka Publisher](/kafka-publisher)
