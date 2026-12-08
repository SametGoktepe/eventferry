---
title: Type-safe Kafka events with Zod and Standard Schema
description: Declare outbox topics once with defineOutbox and any Standard Schema validator (Zod, Valibot, ArkType) for typed, validated Kafka events on both sides.
---

# Type-safe Kafka events with Zod and Standard Schema

`defineOutbox(registry)` is the single declaration that gives you a **typed, validated** producer surface and a **symmetric** consumer surface — the same registry on both sides. Because both sides import the same registry, producer and consumer payload types cannot drift apart inside one codebase.

Built on **Standard Schema** (Zod 3.24+, Valibot, ArkType, Effect Schema, anything). eventferry has **no validator dependency** — you bring your own.

---

## The declaration

```ts
import { z } from "zod";
import { defineOutbox } from "@eventferry/core";

const registry = {
  "orders.created": {
    aggregateType: "order",
    schema: z.object({
      orderId: z.string(),
      total: z.number().int().positive(),
      currency: z.enum(["USD", "EUR", "TRY"]),
    }),
  },
  "orders.shipped": {
    aggregateType: "order",
    schema: z.object({
      orderId: z.string(),
      carrier: z.string(),
      trackingNumber: z.string().optional(),
    }),
  },
  "users.signed_up": {
    aggregateType: "user",
    schema: z.object({
      userId: z.string(),
      email: z.string().email(),
    }),
  },
} as const;
```

`as const` matters — it lets TypeScript narrow the topic literal union and infer per-topic payload types. Without it, the `enqueue` call below would accept any string topic.

---

## Producer side — typed `enqueue`

Pass `{ store }` to bind it to a database adapter; you get a typed `enqueue`:

```ts
const events = defineOutbox(registry, { store });

await events.enqueue(client, "orders.created", {
  aggregateId: order.id,
  payload: { orderId: order.id, total: 99, currency: "USD" },
  //         ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  //         TypeScript checks this against the Zod schema.
  //         Wrong field name? Compile error. Wrong type? Compile error.

  key: order.customerId,                  // optional
  headers: { "x-tenant": tenantId },      // optional
  traceId: getCurrentTraceId(),           // optional; published as the `trace-id` header
});
```

The schema runs **on enqueue** — a runtime payload that doesn't match throws `OutboxValidationError` before anything is inserted; let it propagate and your transaction rolls back. Bad events never reach the outbox table, let alone the broker.

Pass the same `client` you used for your business changes. `events.enqueue` calls `store.enqueue(client, ...)` under the hood — no separate transaction.

---

## Consumer side — symmetric `decode`

Call `defineOutbox(registry)` **without** a store to get the consumer companion:

```ts
const events = defineOutbox(registry);

// Validate an already-parsed value:
const event = await events.validate("orders.created", parsedJson);
//    ^? { orderId: string; total: number; currency: "USD" | "EUR" | "TRY" }

// Or JSON-parse + validate in one step:
const event = await events.decode("orders.created", message.value);
```

`decode(topic, bytes)`:
1. Accepts `Buffer | Uint8Array | string`.
2. `JSON.parse`s.
3. Runs the topic's schema.
4. Returns the **inferred output type** of the schema.
5. Throws `OutboxValidationError` on unknown topic / parse failure / schema violation.

Pair with `@eventferry/kafka/consume`:

```ts
import { decode as kafkaDecode } from "@eventferry/kafka/consume";

await consumer.run({
  eachMessage: async ({ message, topic }) => {
    const m = kafkaDecode(message, { decoder: "utf8" });
    const event = await events.decode(topic as keyof typeof registry, m.value!);
    //    ^? typed per topic
    await handle(event);
  },
});
```

---

## Why this is special

The conventional way to share a contract between producer + consumer is Confluent Schema Registry (Avro / Protobuf / JSON Schema) — works, but adds infrastructure and a wire format magic byte.

`defineOutbox` covers the **same-monorepo case** without the registry:

- One TypeScript file declares topics + schemas.
- Producer + consumer **import the same constant**.
- Rename a payload field → the compiler flags every producer and consumer that uses it.
- Rename a topic key in the registry → typed `enqueue` and `decode` calls with the old name stop compiling.

When your consumer is in a different language (Go, Java, Python), reach for [Schema Registry](/schema-registry). When it's the same monorepo (or another TS service that can import a shared package), `defineOutbox` is the cheaper, lighter answer.

---

## Why Standard Schema instead of pinning to Zod

[Standard Schema](https://github.com/standard-schema/standard-schema) is a shared interface that Zod, Valibot, ArkType, and Effect Schema all implement. eventferry depends on the interface, not on any validator package — your bundle stays lean and you keep your existing validator choice.

```ts
// Valibot — same API surface
import * as v from "valibot";

const registry = {
  "orders.created": {
    aggregateType: "order",
    schema: v.object({
      orderId: v.string(),
      total: v.pipe(v.number(), v.integer(), v.minValue(1)),
    }),
  },
} as const;

defineOutbox(registry, { store });        // works identically
```

---

## `OutboxValidationError` — what catches it

```ts
import { OutboxValidationError } from "@eventferry/core";

try {
  await events.enqueue(client, "orders.created", { aggregateId, payload });
} catch (err) {
  if (err instanceof OutboxValidationError) {
    log.warn("invalid event", { topic: err.topic, issues: err.issues });
    throw err;                            // let your tx rollback
  }
  throw err;
}
```

`err.issues` is the Standard Schema issues array. Each issue has a `message` and an optional `path`. An unknown topic or invalid JSON in `decode` also throws `OutboxValidationError`, with a single issue describing the problem.

---

## Composing with key + headers

```ts
await events.enqueue(client, "orders.created", {
  aggregateId: order.id,
  payload: { orderId: order.id, total: order.total, currency: "USD" },
  key: order.customerId,                  // overrides default (aggregateId)
  headers: {
    "x-tenant": tenantId,
    "x-source": "web-api",
  },
  messageId: crypto.randomUUID(),         // optional; otherwise generated
  traceId: getCurrentTraceId(),           // optional; published as the `trace-id` header
});
```

`headers` map to Kafka message headers — visible on the consumer side via `decode(message).headers`. For W3C `traceparent` propagation, configure `tracing` on the store instead; see [Observability](/observability).

---

## What's next

- **Schema Registry for cross-language consumers** → [Schema Registry](/schema-registry)
- **Consumer-side recipes** → [Consuming Events](/consuming-events)
- **Where this validates inside the relay flow** → [Transactional outbox in Node.js](/transactional-outbox-nodejs)
