---
title: "Observability: OpenTelemetry tracing, hooks and health checks"
description: Wire OpenTelemetry tracing, relay and publisher hooks, librdkafka stats and healthCheck into eventferry without adding an observability dependency.
---

# Observability: OpenTelemetry tracing, hooks and health checks

OpenTelemetry tracing, lifecycle hooks, librdkafka stats, health checks. Everything you'd wire into your dashboards, alerts, and on-call runbooks.

eventferry depends on **no observability package**. You bring the SDK; eventferry exposes typed adapter points.

---

## OpenTelemetry tracing

There are two independent pieces: trace context captured when you enqueue (store `tracing`), and a span around each publish (publisher `tracer`).

### Capture trace context at enqueue

Give the store a `tracing` option and it writes the active W3C `traceparent` / `tracestate` into the row's headers when you call `enqueue`. The context travels with the message on every relay path. `PostgresStore`, `MySqlStore` and `MssqlStore` all accept it.

```ts
import { context, propagation } from "@opentelemetry/api";

const store = new PostgresStore({
  pool,
  tracing: { inject: (carrier) => propagation.inject(context.active(), carrier) },
});
```

The separate `traceId` you can pass to `enqueue` is published as a plain `trace-id` header; it is not a W3C `traceparent`.

### Publish-side span

`KafkaPublisher` emits **one span per `publish()` call** following the current stable [OpenTelemetry messaging semantic conventions](https://github.com/open-telemetry/semantic-conventions/blob/main/docs/messaging/kafka.md).

```ts
import { trace, SpanKind, SpanStatusCode, context as otelContext, propagation } from "@opentelemetry/api";
import type { KafkaTracer, SpanLike } from "@eventferry/kafka";

const otel = trace.getTracer("@eventferry/kafka");

const tracer: KafkaTracer = {
  startPublishSpan(name, attributes) {
    const span = otel.startSpan(name, { kind: SpanKind.PRODUCER, attributes });
    return {
      setAttribute: (k, v) => span.setAttribute(k, v),
      setAttributes: (a) => span.setAttributes(a),
      setStatus: (s) =>
        span.setStatus({
          code: s.code === "ok" ? SpanStatusCode.OK : SpanStatusCode.ERROR,
          message: s.message,
        }),
      recordException: (e) => span.recordException(e),
      end: () => span.end(),
    } satisfies SpanLike;
  },
  // Propagate W3C trace context to message headers so consumers can continue the trace:
  inject(_span, headers) {
    propagation.inject(otelContext.active(), headers);
  },
};

new KafkaPublisher({ brokers, tracer });
```

Span attributes (set by eventferry):

| Attribute | Value |
|---|---|
| `messaging.system` | `"kafka"` |
| `messaging.operation.type` | `"publish"` |
| `messaging.destination.name` | First topic in the batch |
| `messaging.batch.message_count` | Batch size (including 1) |

Span name: `"{topic} publish"`. The span is per batch, and multi-topic batches use the first topic. Split your batches upstream if per-topic spans matter. A tracer that throws never fails a publish.

### Trace context propagation

The optional `KafkaTracer.inject(span, headers)` hook is called once per message after the batch span is created and before records are sent. Use it to write W3C `traceparent` / `tracestate` headers at publish time (typically the publish span's context, so it overrides what the store captured at enqueue); the consumer extracts them with `extractTraceContext`:

```ts
import { extractTraceContext } from "@eventferry/kafka/consume";

await consumer.run({
  eachMessage: async ({ message }) => {
    const trace = extractTraceContext(message.headers);
    if (trace) {
      // Start a CONSUMER span linked to the producer's trace.
      // (To make it a child instead, use propagation.extract; see Consuming events.)
      const span = otel.startSpan("orders.created process", {
        kind: SpanKind.CONSUMER,
        links: [{ context: { traceId: trace.traceId, spanId: trace.spanId, traceFlags: trace.sampled ? 1 : 0 } }],
      });
      // ...
    }
  },
});
```

The publisher **clones** each outbound message before injecting, so the relay's retry path never sees mutated headers.

---

## Lifecycle hooks

Every hook is optional and wrapped in try/catch, so a misbehaving hook can never break publishing; failures are logged through your `logger`.

```ts
new KafkaPublisher({
  brokers,
  hooks: {
    onConnect: () => log.info("publisher connected"),
    onDisconnect: () => log.info("publisher disconnected"),

    onPublish: (result, message) => {
      // Fires once per record, for successes and failures.
      metrics.counter("kafka.publish", 1, {
        ok: result.ok,
        topic: message.topic,
        errorKind: result.errorKind ?? "ok",
      });
    },

    onError: (err, message) => {
      log.error("publish failed", {
        err: err.message,
        topic: message?.topic,
        recordId: message?.recordId,
      });
    },

    onTransactionAbort: (err) => {
      log.warn("txn aborted", { err: err.message });
      metrics.counter("kafka.txn_abort", 1);
    },

    onProducerFenced: (err) => {
      log.warn("producer fenced", { err: err.message });
      metrics.counter("kafka.fenced", 1);
    },
  },
});
```

### Relay-side hooks

```ts
new Relay({
  store,
  publisher,
  hooks: {
    onBatchClaimed: (n) => metrics.gauge("outbox.claim_size", n),
    onPublished: (result) => metrics.counter("outbox.publish_ok", 1),
    onFailed: (record, err, willRetry) => {
      metrics.counter("outbox.failed", 1, { willRetry });
      log.warn("relay record failed", {
        recordId: record.id, willRetry, err: err.message,
      });
    },
    onDead: (record, err) =>
      log.error("record is dead", { recordId: record.id, err: err.message }),
    onError: (err) => log.error("relay error", { err: err.message }),
  },
});
```

| Hook | When |
|---|---|
| `onBatchClaimed(n)` | After a claim returns N rows. Useful for queue-depth dashboards. |
| `onPublished(result)` | Per record, after a successful publish. |
| `onFailed(record, err, willRetry)` | Per-record failure. `willRetry: false` means the record will not be retried and goes to the DLQ (if configured) or is marked dead. |
| `onDead(record, err)` | A record will not be retried and has been routed to the DLQ or marked dead. |
| `onError(err)` | Batch-level error not attributable to a single record (DB error, publisher crash). |

---

## librdkafka stats hook (confluent driver only)

Pipe librdkafka's statistics (queue depth, broker latency, timeouts, per-topic and per-partition counters) into your metrics stack:

```ts
new KafkaPublisher({
  brokers,
  driver: "confluent",
  onStats: (stats) => {
    promClient.gauge("kafka_msg_cnt").set(stats.msg_cnt as number);
    promClient.gauge("kafka_txmsgs").set(stats.txmsgs as number);
    // librdkafka stats are opaque (huge schema, evolves per version) —
    // reach for the fields you care about.
  },
  statsIntervalMs: 30_000,                // default when onStats is set
});
```

| Knob | Default | Notes |
|---|---|---|
| `onStats` | unset | Receives the parsed stats JSON. Exceptions and parse failures are swallowed so a misbehaving observer can't crash the producer. |
| `statsIntervalMs` | `30_000` when `onStats` is set, off otherwise | Maps to `statistics.interval.ms`. librdkafka spends CPU on stats, so it is not enabled silently. |

Reference: [librdkafka STATISTICS.md](https://github.com/confluentinc/librdkafka/blob/master/STATISTICS.md).

**Not supported on the kafkajs driver**: both options are ignored, with a one-time warning.

---

## Health check

`publisher.healthCheck()` is a cheap reachability probe usable as `/healthz` or `/readyz`. It connects an admin client, lists topics, and closes the client:

```ts
app.get("/healthz", async (_req, res) => {
  const status = await publisher.healthCheck({ timeoutMs: 3_000 });
  res.status(status.ok ? 200 : 503).json({
    ok: status.ok,
    latencyMs: status.latencyMs,
    error: status.error?.message,
  });
});
```

Returns `{ ok, latencyMs, timestamp, error? }`. Default `timeoutMs: 5_000`; `timeoutMs: 0` disables the timer.

**What it proves:** the broker is reachable and the configured credentials still authenticate.
**What it does NOT prove:** the producer's send path is fully operational. A fenced transactional producer would still answer healthy here. Use a separate "last successful publish" gauge for that signal.

The admin client is always closed, and close errors are swallowed. A driver without admin support returns `{ ok: false }` instead of throwing.

---

## Logger plumbing

eventferry routes its own diagnostics (driver warnings, hook failures, relay events) through a structured logger when you provide one. The same interface is used across packages:

```ts
interface Logger {
  debug(msg: string, meta?: Record<string, unknown>): void;
  info(msg: string, meta?: Record<string, unknown>): void;
  warn(msg: string, meta?: Record<string, unknown>): void;
  error(msg: string, meta?: Record<string, unknown>): void;
}
```

Pass it everywhere:

```ts
new KafkaPublisher({ brokers, logger: pinoAdapter });
new Relay({ store, publisher, logger: pinoAdapter });
```

Without a logger, the kafkajs driver falls back to `console.warn` for its diagnostics, and the relay uses `ConsoleLogger`. Pass `NoopLogger` from `@eventferry/core` to silence the relay.

---

## What's next

- **End-to-end trace propagation on the consumer** → [Consuming events](/consuming-events)
- **Error classification (`errorKind`)** → [Reliability and error handling](/reliability-and-error-handling)
- **DLQ enrichment headers** → [Dead-letter queue](/dead-letter-queue)
