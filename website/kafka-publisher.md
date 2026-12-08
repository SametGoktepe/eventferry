---
title: "Kafka publisher for Node.js: kafkajs and Confluent"
description: "KafkaPublisher for Node.js wraps kafkajs or @confluentinc/kafka-javascript with error classification, DLQ headers, hooks, admin and health checks."
---

# Kafka publisher for Node.js: kafkajs and Confluent

`KafkaPublisher` is the `Publisher` interface implementation for `@eventferry/kafka`. It wraps either `kafkajs` or `@confluentinc/kafka-javascript` (librdkafka) and adds error classification, DLQ headers, OTel-shaped tracing, lifecycle hooks, admin operations, health checks, and producer-fenced recovery. It works against Kafka and Redpanda.

This page covers the core configuration. Deeper subsurfaces live on their own pages — security on [Authentication and TLS](/authentication-and-tls), Schema Registry on [Schema Registry](/schema-registry), transactions on [Transactions and EOS](/transactions-and-eos), OTel on [Observability](/observability), admin on [Admin Operations](/admin-operations).

---

## Install + pick a driver

```bash
npm i @eventferry/kafka

# Pick exactly ONE of these:
npm i kafkajs                              # pure JS, no native build
npm i @confluentinc/kafka-javascript       # librdkafka, fine-grained tuning
```

Both drivers are optional peers — install only the one you'll use.

### Which driver

| Need | Use |
|---|---|
| Default. Pure JS, runs in Lambda / Alpine / wherever Node runs | **`kafkajs`** |
| Fine producer tuning (`lingerMs`, `batchSize`, `deliveryTimeoutMs`, `maxRequestSize`, compression level) | **`confluent`** |
| librdkafka stats JSON for observability dashboards | **`confluent`** |
| Custom partitioner factory | **`kafkajs`** (librdkafka's partitioner is a C-level extension point, not a JS callback) |

Switch with `driver: "kafkajs" | "confluent"` — default is `"kafkajs"`.

---

## Minimal config

```ts
import { KafkaPublisher } from "@eventferry/kafka";

const publisher = new KafkaPublisher({
  brokers: ["broker-1:9092", "broker-2:9092"],
  clientId: "my-service",
  idempotent: true,                        // default true
});

await publisher.connect();
// hand to a relay
```

`brokers` is the bootstrap list. `clientId` defaults to `"eventferry"` — set it to your service name so broker-side logs are searchable. You can also pass a `customDriver` implementing the `KafkaDriver` interface instead of a built-in driver.

---

## Producer tuning

The publisher exposes a normalized tuning surface. Both drivers honor the universally supported knobs; the rest are confluent-only and log a one-time warning on kafkajs.

```ts
new KafkaPublisher({
  brokers,
  driver: "confluent",

  // Universal
  idempotent: true,
  acks: -1,                                // -1 = all in-sync replicas (default), 0, or 1
  compression: "zstd",                     // none | gzip | snappy | lz4 | zstd
  maxInFlightRequests: 5,                  // must be ≤5 when idempotent
  requestTimeoutMs: 30_000,
  transactionTimeoutMs: 60_000,

  // confluent only — kafkajs warns + ignores
  lingerMs: 25,                            // accumulate up to 25ms before flushing a partition batch
  batchSize: 131_072,                      // max bytes per partition batch
  deliveryTimeoutMs: 120_000,              // end-to-end record timeout
  maxRequestSize: 2_000_000,               // max bytes of a single record, must be ≤ the broker's message.max.bytes
  compressionLevel: 9,                     // librdkafka compression.level
});
```

### `lingerMs` and the producer-buffer trade-off

`lingerMs: 25` says "wait up to 25ms to accumulate more records before sending a partition batch." On the confluent driver this is the main throughput-versus-latency knob.

- **`lingerMs` unset or `0`** — records ship as soon as possible: lowest latency, more requests on the broker.
- **A few tens of ms (for example `25`)** — lets a busy producer fill a batch at the cost of that much extra latency.
- Latency-sensitive workloads should keep it low.

The relay's claim batch (`batchSize`, default `100` in the `Relay` options) is **already a batch** — `lingerMs` adds a second layer of batching at the driver level. At low throughput keep `lingerMs` at `0`.

On kafkajs, `compression` supports `gzip` out of the box; `snappy`, `lz4` and `zstd` need a codec registered through kafkajs's `CompressionCodecs`.

---

## Partitioning

By default Kafka hashes the message **key** to a partition. eventferry honors three levers:

1. **`PublishableMessage.key`** — the relay sets this from the outbox row's `key` if provided, otherwise from `aggregateId`. Default behavior: same aggregate → same key → same partition. Both drivers hash the key; on kafkajs the default partitioner is the Java-compatible one (murmur2).
2. **`PublishableMessage.partition`** — explicit per-message partition override that both drivers pass through, bypassing the partitioner. The relay does not populate it from outbox rows, so it applies when you build `PublishableMessage` objects yourself.
3. **`customPartitioner`** (kafkajs only) — factory passed straight to `kafka.producer({ createPartitioner })`. Overrides the `partitioner` preset entirely.

```ts
// Always route to partition 0 (deterministic, used by integration tests)
new KafkaPublisher({
  brokers,
  driver: "kafkajs",
  customPartitioner: () => () => 0,
});

// Explicit partitioner choice on kafkajs
new KafkaPublisher({
  brokers,
  partitioner: "java-compatible",          // matches Java client murmur2 hash
});
```

`partitioner` (kafkajs only) accepts `"java-compatible"` (recommended for greenfield, and the default for non-transactional producers), `"legacy"` (pre-v2 hashing, for hash continuity when migrating an existing topic), or `"default"` (kafkajs's own default). Setting any value silences kafkajs's `KafkaJSPartitionerNotSpecified` warning.

---

## DLQ routing

When a record exhausts `retry.maxAttempts` or hits a `fatal`, `poison` or `fenced` error, the relay builds the DLQ message and calls `publisher.publishToDlq(message, error)`. The message goes to the single `dlq.topic` you configure on the relay (there is no default topic; without one, dead records are parked). It carries the original payload and key plus these headers:

| Header | Value |
|---|---|
| `dlq-reason` | `error.message` |
| `dlq-error-class` | The error class name, for example `KafkaJSProtocolError`. **Use this for routing, not `dlq-reason` text.** |
| `dlq-original-topic` | The topic the record was originally destined for |
| `dlq-failed-at` | ISO timestamp |
| `dlq-attempts` | How many publish attempts were made, including the final one |
| `dlq-original-aggregate-id` | The record's aggregate id |
| `dlq-original-message-id` | The record's message id |
| `dlq-error-stack` (opt-in) | Truncated UTF-8 stack, enabled with `dlq.includeStackTraces` |

Full DLQ consumer recipe → [Dead-Letter Queue](/dead-letter-queue).

---

## Error classification

Every failed `PublishResult` carries an `errorKind`:

| Kind | Relay reaction |
|---|---|
| `retriable` | Retry per backoff. Default for unclassified errors. |
| `fatal` | Skip retry, DLQ + dead immediately (broken producer or credentials). |
| `poison` | Same as `fatal`. Record-level rejection (oversized, corrupt). When several records in a batch come back `poison`, the publisher re-sends them one by one so only the bad record is dead-lettered. |
| `backpressure` | Requeue WITHOUT incrementing attempts, after `retry.backpressureDelayMs` (default 1000 ms); the producer buffer is full. |
| `quota` | Retry with a longer backoff (`retry.quotaMultiplier`, default 5). Counts as an attempt. |
| `fenced` | The broker fenced this producer epoch. Terminal for the relay, like `fatal`, unless the publisher recovers first. See [Transactions and EOS](/transactions-and-eos). |

The publisher classifies errors from each driver's native error types. Full mapping → [Reliability and Error Handling](/reliability-and-error-handling).

---

## Power-user escape hatches

When the typed surface doesn't reach a knob you need, drop down to the native client:

```ts
new KafkaPublisher({
  brokers,
  driver: "confluent",
  rawProducerConfig: {                     // librdkafka keys — wins over translated config
    "queue.buffering.max.messages": 100_000,
    "statistics.interval.ms": 5_000,
    "socket.keepalive.enable": true,
  },
});

new KafkaPublisher({
  brokers,
  driver: "kafkajs",
  rawKafkaJsProducerConfig: {              // kafkajs producer keys — wins over translated config
    retry: { retries: 7, initialRetryTime: 250 },
    metadataMaxAge: 5_000,
  },
});
```

Native keys **win** against eventferry's translated ones — that's the contract of an escape hatch. `rawProducerConfig` is confluent-only and `rawKafkaJsProducerConfig` is kafkajs-only; each logs a one-time warning on the other driver.

---

## Lifecycle hooks

```ts
new KafkaPublisher({
  brokers,
  hooks: {
    onConnect: () => log.info("publisher connected"),
    onDisconnect: () => log.info("publisher disconnected"),
    onPublish: (result, message) => {
      metrics.counter("kafka.publish", 1, { ok: result.ok, topic: message.topic });
    },
    onError: (err, message) => log.error("publish failed", { err, topic: message?.topic }),
    onTransactionAbort: (err) => log.warn("txn aborted", { err }),
    onProducerFenced: (err) => log.warn("producer fenced", { err }),
  },
});
```

Hooks are wrapped in try/catch — a misbehaving observer can never break publishing; the error is logged through the configured `logger`.

---

## Health check

`publisher.healthCheck({ timeoutMs })` opens a fresh admin, calls `listTopics`, and returns `{ ok, latencyMs, timestamp, error? }`. The default timeout is 5000 ms; `timeoutMs: 0` disables the timer. It proves the broker is reachable and the credentials still authenticate, not that the producer's send path works (a fenced transactional producer still answers healthy). See [Observability](/observability).

## librdkafka stats (confluent)

Set `onStats` to receive librdkafka's statistics JSON, already parsed to an object. `statsIntervalMs` maps to `statistics.interval.ms` and defaults to 30000 ms when `onStats` is set; otherwise statistics stay off. Both options are ignored (with a one-time warning) on kafkajs.

---

## What's next

- **Security setup** → [Authentication and TLS](/authentication-and-tls)
- **Exactly-once semantics** → [Transactions and EOS](/transactions-and-eos)
- **Tracing + stats** → [Observability](/observability)
- **Admin operations** → [Admin Operations](/admin-operations)
- **What the relay sees on the other side** → [Consuming Events](/consuming-events)
