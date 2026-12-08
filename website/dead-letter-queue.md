---
title: "Dead-letter queues for Kafka outbox events"
description: "Configure a Kafka dead-letter queue for outbox events in eventferry: what triggers DLQ routing, the dlq-* headers, DlqConfig defaults, triage and replay."
---

# Dead-letter queues for Kafka outbox events

Records that cannot be published end up on a **dead-letter queue** (DLQ) topic with headers describing why. This page covers what triggers DLQ routing, what the headers carry, how to configure it, and recipes for triage and replay.

---

## When a record lands on the DLQ

The relay dead-letters a record when it will not be retried again:

1. **`errorKind: "fatal"`**: authentication or authorization denied. Retrying cannot help.
2. **`errorKind: "poison"`**: the record itself is rejected (`MESSAGE_TOO_LARGE`, `CORRUPT_MESSAGE`, ...). A record the configured serializer cannot encode is also treated as poison; its DLQ copy is serialized as plain JSON.
3. **`errorKind: "fenced"`**: the producer was fenced and, if enabled, the publisher's own recovery did not fix it.
4. **Retry budget exhausted**: the attempt count reached `retry.maxAttempts` (default 5).

`retriable`, `quota` and `backpressure` failures are retried first; see [Retries, backoff and Kafka error handling](/reliability-and-error-handling).

Whatever the trigger, the row ends as `dead`. If `dlq.topic` is set and the publisher supports `publishToDlq` (`KafkaPublisher` does), a copy is published to that topic first. Without a DLQ topic the row is simply parked as `dead` in the outbox table. Dead rows are never reclaimed, and `purgeDone` deletes only `done` rows, so clean up `dead` rows yourself once you have dealt with them.

### If the DLQ publish fails

A terminal record is never dropped silently. When publishing the DLQ copy fails, the relay logs the error and puts the row back to `failed` with its next retry at `now + retry.maxMs`. It becomes claimable again after that delay: the relay tries the original publish again, and if that still fails terminally it retries the DLQ copy. If the original publish succeeds this time, the row is simply marked `done`.

---

## Headers on a DLQ message

The message value, key and original headers are preserved unchanged. That includes the headers the relay always sets: `message-id`, `aggregate-type`, `aggregate-id`, `content-type` and, when present, `trace-id`. On top of those:

| Header | Added by | Value |
| --- | --- | --- |
| `original-topic` | relay | The topic the record was originally destined for. |
| `dlq-original-aggregate-id` | relay | The record's `aggregateId`. |
| `dlq-original-message-id` | relay | The record's `messageId`. |
| `dlq-attempts` | relay | Number of publish attempts, counting the one that just failed. |
| `dlq-error-stack` | relay, opt-in | Truncated stack trace, only when `includeStackTraces` is on. |
| `dlq-reason` | publisher | `error.message`. Human-readable; do not route on it. |
| `dlq-error-class` | publisher | The error's class name (`error.name`). Route on this. |
| `dlq-original-topic` | publisher | Copy of `original-topic`. |
| `dlq-failed-at` | publisher | ISO 8601 timestamp of the DLQ publish. |

The DLQ message itself is published to `dlq.topic`; the original destination lives only in these headers.

---

## Configuring the DLQ

```ts
new Relay({
  store,
  publisher,
  dlq: {
    topic: "orders.dlq", // where dead records go; omit to park them as `dead` in the table
    includeStackTraces: true, // default false
    maxStackBytes: 8 * 1024, // default 4096
  },
});
```

| Option | Default | Notes |
| --- | --- | --- |
| `topic` | none | A single topic name. If absent, dead records are parked in the outbox table and nothing is published. |
| `includeStackTraces` | `false` | Adds the `dlq-error-stack` header. Opt in only if your triage needs it; stacks can be large and may contain sensitive data. |
| `maxStackBytes` | `4096` | Maximum size of the stack header in UTF-8 bytes. Truncation never cuts a multi-byte character and appends a `...[truncated]` marker. |

`topic` is one fixed name per relay. There is no per-topic suffix or topic function. If you run many source topics through one relay they all share one DLQ, and your consumer fans out on `original-topic`. A shared DLQ is a single failure domain, so keep an eye on its volume.

---

## A triage consumer

Route on `dlq-error-class` and `original-topic`, never on the `dlq-reason` text. Error class names come from the driver (for example `KafkaJSProtocolError` or `KafkaJSConnectionError`), so look at what actually lands in your DLQ before writing the switch.

```ts
import { Kafka } from "kafkajs";
import { decode } from "@eventferry/kafka/consume";

const consumer = new Kafka({ brokers }).consumer({ groupId: "dlq-handler" });
await consumer.connect();
await consumer.subscribe({ topic: "orders.dlq" });

await consumer.run({
  eachMessage: async ({ message }) => {
    const m = decode(message, { decoder: "none" }); // keep the payload bytes untouched
    const errClass = m.headers["dlq-error-class"];
    const reason = m.headers["dlq-reason"];
    const originalTopic = m.headers["original-topic"];
    const attempts = Number(m.headers["dlq-attempts"] ?? "0");

    switch (errClass) {
      case "KafkaJSProtocolError":
        // protocol-level rejection, for example MESSAGE_TOO_LARGE
        await ticket.create({
          title: `Rejected record from ${originalTopic}`,
          body: `${reason}\nAttempts: ${attempts}`,
        });
        break;
      default:
        await quarantine.put({ topic: originalTopic, headers: m.headers, value: m.value });
    }
  },
});
```

`decode` with the `"none"` decoder returns the value as a raw `Buffer`, which is what you want when you may replay it.

---

## Replaying to the original topic

A replay is an operator decision, not a domain event, so it bypasses the outbox: publish straight to the original topic with a `KafkaPublisher`.

```ts
import { randomUUID } from "node:crypto";
import { KafkaPublisher } from "@eventferry/kafka";
import { decode } from "@eventferry/kafka/consume";

const publisher = new KafkaPublisher({ brokers });
await publisher.connect();

async function replay(dlqMessage: Parameters<typeof decode>[0]) {
  const m = decode(dlqMessage, { decoder: "none" });
  const originalTopic = m.headers["original-topic"];
  if (!originalTopic) throw new Error("missing original-topic header");

  // Strip DLQ bookkeeping so it does not leak onto the original topic.
  const headers = Object.fromEntries(
    Object.entries(m.headers).filter(
      ([k]) => k !== "original-topic" && !k.startsWith("dlq-"),
    ),
  );

  const [result] = await publisher.publish([
    {
      topic: originalTopic,
      key: m.key,
      value: m.value as Buffer,
      headers, // keeps the original message-id, so consumer de-duplication still works
      recordId: randomUUID(),
      messageId: headers["message-id"] ?? randomUUID(),
    },
  ]);
  if (!result?.ok) throw result?.error ?? new Error("replay failed");
}
```

Two cautions. A replay is published outside the outbox, so it is not ordered against newer events of the same aggregate: fix the cause and replay before dependent events matter, or have consumers tolerate late arrivals. And the original record row stays `dead` in the outbox table, so delete it once the replay succeeded.

---

## A DLQ that is never empty is a smell

In a healthy system the DLQ is empty outside incident windows. Steady flow with connection errors usually means your retry budget is too small for how unstable the broker is: fix that at the source instead of accepting DLQ traffic as normal.

The `onDead` relay hook fires once a record has been dead-lettered, and `onFailed(record, error, willRetry)` with `willRetry: false` fires when a failure is terminal. Count `onDead` for a DLQ-rate metric:

```ts
new Relay({
  store,
  publisher,
  hooks: {
    onDead: (record) => {
      metrics.counter("outbox.dead_lettered", 1, { topic: record.topic });
    },
  },
});
```

Alert on the rate of change rather than the absolute count: one dead record is usually noise, sustained flow is an incident. See [Observability](/observability).

---

## What's next

- [Retries, backoff and Kafka error handling](/reliability-and-error-handling): the full retry and classification picture
- [Consuming events](/consuming-events): decode helpers for the DLQ consumer
- [Observability](/observability): hooks and alerting
