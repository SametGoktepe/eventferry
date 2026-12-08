---
title: Consuming outbox events from Kafka in Node.js
description: Consume eventferry outbox events from Kafka in Node.js with decode, extractTraceContext, typed registry validation, trace continuation and DLQ routing.
---

# Consuming outbox events from Kafka in Node.js

eventferry is publisher-only: your consumer is whatever Kafka client you already use. This page covers the helpers that make the consumer side ergonomic and the usual patterns for typed payloads, trace continuation, and DLQ routing.

Because delivery is at-least-once, consumers must be idempotent. Every message carries a `message-id` header you can dedupe on. See [Delivery guarantees](/delivery-guarantees).

---

## The helpers

Imported via the `@eventferry/kafka/consume` subpath, which has no Kafka client or producer code, so your consumer doesn't pull it in. A third helper, `defineOutbox(registry).decode()`, validates payloads against your registry (see below).

| Helper | What |
|---|---|
| `decode(message, { decoder })` | Normalize the raw message shape (key, value, headers, timestamp, offset, partition) that both kafkajs and confluent deliver. Built-in decoders: `"json"` (default), `"utf8"`, `"none"`, or a custom `(bytes: Buffer) => V`. |
| `extractTraceContext(headers)` | Strict W3C `traceparent` / `tracestate` parse. Accepts both Buffer and string header values. Returns `null` when the header is absent or invalid. |

---

## Canonical consumer loop

```ts
import { Kafka } from "kafkajs";
import { decode, extractTraceContext } from "@eventferry/kafka/consume";
import { defineOutbox } from "@eventferry/core";
import { registry } from "./outbox-registry";

const events = defineOutbox(registry);  // no store — consumer side

const consumer = new Kafka({ brokers }).consumer({ groupId: "orders-worker" });
await consumer.connect();
await consumer.subscribe({ topic: "orders.created", fromBeginning: false });

await consumer.run({
  eachMessage: async ({ message, topic }) => {
    // 1. Normalize the raw kafkajs/confluent shape.
    const m = decode(message, { decoder: "utf8" });

    // 2. Continue the W3C trace context (optional but recommended).
    const trace = extractTraceContext(message.headers);
    if (trace) startConsumerSpan(trace.traceId, trace.spanId);

    // 3. Typed + validated payload via the SAME registry as the producer.
    const event = await events.decode(topic as keyof typeof registry, m.value!);
    //    ^? typed per topic

    await handle(event);
  },
});
```

### What `decode` returns

```ts
interface DecodedMessage<V> {
  key: string | null;
  value: V | null;           // null when value is a tombstone (compacted topic)
  headers: Record<string, string>;   // repeated keys keep the last value
  timestamp?: number;        // epoch ms
  offset?: string;           // stringified — Kafka offsets exceed 2^53
  partition?: number;
}
```

A null or empty value comes back as `value: null` for **every decoder**, so tombstones on compacted topics are easy to spot. Check for `null` before passing the value to your handler.

### Decoder choices

| Decoder | Use |
|---|---|
| `"json"` (default) | `JSON.parse(value.toString("utf8"))`. Throws an error starting `decode: JSON.parse failed` on malformed payloads; catch it and decide whether to DLQ or skip. |
| `"utf8"` | Raw text. Pair with `defineOutbox(registry).decode()` for a typed payload. |
| `"none"` | Raw `Buffer`, for binary deserializers (Avro, Protobuf, MessagePack). |
| `(bytes: Buffer) => V` | Custom, for example `(b) => avroSchema.fromBuffer(b)`. |

---

## Typed payload via the producer-side registry

When your consumer lives in the same monorepo as the producer, hand the decoded bytes to the **same `defineOutbox(registry)`** the producer used. `decode` validates against the topic's Standard Schema and returns the typed payload:

```ts
import { defineOutbox } from "@eventferry/core";
import { decode } from "@eventferry/kafka/consume";
import { registry } from "./outbox-registry";

const events = defineOutbox(registry);

await consumer.run({
  eachMessage: async ({ message, topic }) => {
    const m = decode(message, { decoder: "utf8" });
    const event = await events.decode(topic as keyof typeof registry, m.value!);
    //    ^? { orderId: string; total: number }
    await handle(event);
  },
});
```

`events.decode(topic, bytes)` throws `OutboxValidationError` if the bytes are not valid JSON, the topic isn't in the registry, or the payload doesn't match the schema. See [Type-safe events](/type-safe-events).

For **cross-language consumers** (Go, Java, Python), skip this companion and use [Confluent Schema Registry](/schema-registry).

---

## W3C trace context — full example

eventferry writes `traceparent` / `tracestate` headers in two places: the store's `tracing` option captures them at enqueue time, and the publisher's `tracer.inject` writes them at publish time (see [Observability](/observability)). On the consumer, parse them with `extractTraceContext` and start a CONSUMER span as a child of the producer span:

```ts
import {
  trace,
  context as otelContext,
  propagation,
  SpanKind,
  SpanStatusCode,
} from "@opentelemetry/api";
import { decode, extractTraceContext } from "@eventferry/kafka/consume";

const otel = trace.getTracer("orders-worker");

await consumer.run({
  eachMessage: async ({ message, topic }) => {
    const traceCtx = extractTraceContext(message.headers);
    const carrier: Record<string, string> = traceCtx
      ? {
          traceparent: traceCtx.traceparent,
          ...(traceCtx.tracestate ? { tracestate: traceCtx.tracestate } : {}),
        }
      : {};
    const parentCtx = propagation.extract(otelContext.active(), carrier);

    await otelContext.with(parentCtx, async () => {
      const span = otel.startSpan(`${topic} process`, { kind: SpanKind.CONSUMER });
      try {
        const m = decode(message);
        await handle(m.value);
        span.setStatus({ code: SpanStatusCode.OK });
      } catch (err) {
        span.recordException(err as Error);
        span.setStatus({ code: SpanStatusCode.ERROR });
        throw err;
      } finally {
        span.end();
      }
    });
  },
});
```

`extractTraceContext` validates per the W3C spec: it rejects all-zero IDs, version `ff` and malformed hex, and returns `null` in those cases, so your consumer can fall back to starting a fresh trace.

---

## `isolation.level` for EOS consumers

If your producer is transactional (see [Transactions and EOS](/transactions-and-eos)), consumers should read with `isolation.level=read_committed` so they only see committed batches. In kafkajs that is the default, so just make sure you don't opt out:

```ts
const consumer = new Kafka({ brokers }).consumer({
  groupId: "orders-worker",
  readUncommitted: false,                 // kafkajs default: read_committed
});
```

With librdkafka-based clients, set `isolation.level` to `read_committed` in the consumer config. Without it, consumers can see transactional records that are later aborted, which defeats the transactional guarantee on the consumer side. A transactional producer only makes the broker hop exactly-once; end-to-end delivery is still at-least-once.

---

## DLQ consumer

DLQ records carry enriched headers: `dlq-reason`, `dlq-error-class`, `dlq-failed-at`, `dlq-original-topic`, `dlq-attempts`, `dlq-original-aggregate-id`, `dlq-original-message-id`, and optionally `dlq-error-stack` when the relay's `dlq.includeStackTraces` is on. Route by `dlq-error-class` rather than parsing `dlq-reason`. Subscribe to whatever topic you configured as the relay's DLQ topic:

```ts
const dlqConsumer = new Kafka({ brokers }).consumer({ groupId: "dlq-handler" });
await dlqConsumer.subscribe({ topic: "outbox.dlq" }); // your configured DLQ topic

await dlqConsumer.run({
  eachMessage: async ({ message }) => {
    const m = decode(message);
    const errClass = m.headers["dlq-error-class"];
    const reason = m.headers["dlq-reason"];
    const failedAt = m.headers["dlq-failed-at"];
    const attempts = Number(m.headers["dlq-attempts"] ?? "0");

    if (errClass === "RecordTooLargeException") {
      // Poison record: retrying will not help, open a ticket
      await ticket.create({
        title: `Oversized DLQ from ${m.headers["dlq-original-topic"]}`,
        body: reason,
      });
    } else {
      // Anything else: re-enqueue or inspect, depending on your policy
      await retryQueue.put({
        payload: m.value,
        topic: m.headers["dlq-original-topic"]!,
        attemptsSoFar: attempts,
      });
    }
  },
});
```

Full DLQ guide → [Dead-letter queue](/dead-letter-queue).

---

## What's next

- **DLQ routing details and replay patterns** → [Dead-letter queue](/dead-letter-queue)
- **OTel span setup** → [Observability](/observability)
- **Typed registry on the producer side** → [Type-safe events](/type-safe-events)
