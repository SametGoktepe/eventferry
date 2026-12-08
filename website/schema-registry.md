---
title: "Confluent Schema Registry from Node.js: Avro, Protobuf, JSON Schema"
description: Encode outbox events with Avro, Protobuf or JSON Schema in the Confluent wire format using SchemaRegistrySerializer, with auth and subject strategies.
---

# Confluent Schema Registry from Node.js: Avro, Protobuf, JSON Schema

`@eventferry/schema-registry` is a Confluent Schema Registry serializer. It encodes outbox payloads as **Avro / Protobuf / JSON Schema** in the Confluent wire format (magic byte `0x00` + 4-byte schema id + payload), instead of plain JSON. Pass it as the relay's `serializer` option.

This is the right answer when your consumer stack is the JVM Confluent ecosystem (kafka-streams, kafka-connect, ksqlDB) or any client that expects the registry-encoded wire format. For pure-TS same-monorepo consumers, [type-safe events](/type-safe-events) are lighter.

---

## Install

```bash
npm i @eventferry/schema-registry @kafkajs/confluent-schema-registry
```

`@kafkajs/confluent-schema-registry` is the optional peer that actually talks HTTP to the registry.

---

## Minimal setup

```ts
import { Relay } from "@eventferry/core";
import { SchemaRegistrySerializer } from "@eventferry/schema-registry";

const orderCreatedAvsc = JSON.stringify({
  type: "record",
  namespace: "com.example",
  name: "OrderCreated",
  fields: [
    { name: "orderId", type: "string" },
    { name: "total", type: "int" },
  ],
});

const serializer = new SchemaRegistrySerializer({
  host: "http://sr.internal:8081",
  schemas: {
    "orders.created": { type: "AVRO", schema: orderCreatedAvsc },
  },
});

new Relay({ store, publisher, serializer });
```

`schemas` maps **topic → schema definition**. `type` is `"AVRO"`, `"PROTOBUF"` or `"JSON"` (JSON Schema), and `schema` is the definition as a string. eventferry registers each schema on first use, caches the resulting schema id, then encodes every record for that topic with it. Topics without an entry use the subject's latest registered schema. The `content-type` header defaults to `application/vnd.confluent.avro`; override it with the `contentType` option.

---

## Authentication

Two HTTP auth shapes, matching Confluent Cloud and most commercial registries:

```ts
// Basic — Confluent Cloud API key + secret
new SchemaRegistrySerializer({
  host,
  auth: {
    type: "basic",
    username: "<api-key>",
    password: "<api-secret>",
  },
});

// Bearer (OIDC, custom proxy, etc.)
new SchemaRegistrySerializer({
  host,
  auth: {
    type: "bearer",
    token: process.env.SR_BEARER_TOKEN,
  },
});

// Rotating bearer — callable resolved on every request
new SchemaRegistrySerializer({
  host,
  auth: {
    type: "bearer",
    token: async () => await getCachedAccessToken(),
  },
});
```

The callable form is called on **every request** — cache inside your provider if rotation cost matters. `auth` is ignored when you inject a pre-built `registry` client (configure auth there yourself).

**mTLS to the registry** is not part of this surface. Supply a custom `https.Agent` on a client you construct yourself and pass it via the `registry` option. Registry TLS is independent of broker [TLS](/authentication-and-tls).

---

## Subject naming strategy

Confluent's three built-in strategies, exposed as a preset (`subjectStrategy`):

```ts
new SchemaRegistrySerializer({
  host,
  subjectStrategy: "TopicNameStrategy",                      // default
  // or:
  // subjectStrategy: "RecordNameStrategy",
  // subjectStrategy: "TopicRecordNameStrategy",
});
```

| Strategy | Subject pattern | When |
|---|---|---|
| `TopicNameStrategy` (default) | `${topic}-value` / `${topic}-key` | One schema per (topic, isKey) tuple. Most setups. |
| `RecordNameStrategy` | `${recordName}` | Same record type reused across topics. |
| `TopicRecordNameStrategy` | `${topic}-${recordName}` | Multiple record types per topic. |

The two record-based strategies need a `recordName` resolver; without one the first `serialize` call throws. A typical resolver reads the namespace and name from your avsc:

```ts
new SchemaRegistrySerializer({
  host,
  subjectStrategy: "RecordNameStrategy",
  recordName: (record) => `com.example.${record.aggregateType}.Created`,
});
```

### Full custom

Skip the preset and pass an explicit `subject` function:

```ts
new SchemaRegistrySerializer({
  host,
  subject: (topic, isKey, record) =>
    `acme.${record.aggregateType}.${topic}.${isKey ? "key" : "value"}`,
});
```

`subject` overrides both `subjectStrategy` and `recordName`. The single-argument form `(topic) => string` also works.

---

## Avro key serialization

By default the relay sends `record.key` as a plain string. For Avro-encoded keys, configure `keySchemas` and call `serializeKey` yourself:

```ts
const serializer = new SchemaRegistrySerializer({
  host,
  schemas:    { "orders.created": { type: "AVRO", schema: valueAvsc } },
  keySchemas: { "orders.created": { type: "AVRO", schema: keyAvsc } },
});

// In your own publish code:
const encodedValue = await serializer.serialize(record);
const encodedKey   = await serializer.serializeKey(record); // null when record.key is null
```

The relay does **not** call `serializeKey` automatically; Avro keys are an application-level convention, and silently changing them would break consumers expecting UTF-8 string keys.

Key and value schema ids are cached independently.

---

## `autoRegister: false` — production registries

For Confluent Cloud production or regulated environments where schemas are managed out-of-band (Terraform, CI/CD, kafka-tooling):

```ts
new SchemaRegistrySerializer({
  host,
  schemas: { /* ignored when autoRegister is false */ },
  autoRegister: false,
});
```

With `autoRegister: false`, the serializer **always** resolves the latest schema id for the computed subject. Any locally supplied `schemas` / `keySchemas` definitions are ignored. This mirrors the Confluent client's `auto.register.schemas=false`. `autoRegister` defaults to `true`.

The schema **must** already exist in the registry; otherwise the lookup fails on the first publish and the record is retried like any other publish failure. A common deploy pattern:

1. A CI step registers the new schema version.
2. Application deploys with `autoRegister: false`.
3. Schema evolution checks run registry-side, not application-side.

---

## Wire format consumers

Decode on the consumer with the registry client from `@kafkajs/confluent-schema-registry`:

```ts
import { SchemaRegistry } from "@kafkajs/confluent-schema-registry";

const registry = new SchemaRegistry({ host });

await consumer.run({
  eachMessage: async ({ message }) => {
    const decoded = await registry.decode(message.value!);
    //    ^ typed by your decode-side typing (avsc-to-TS or hand-typed)
    await handle(decoded);
  },
});
```

JVM consumers use the Confluent `KafkaAvroDeserializer` and read the schema id from the magic byte — same wire format, different client.

---

## When NOT to use Schema Registry

- **Pure JSON, same monorepo**: `defineOutbox(registry).decode()` is lighter and gives you typed payloads without registry infrastructure. See [Type-safe events](/type-safe-events).
- **Other registries**: this package targets the Confluent Schema Registry API and wire format. See the [roadmap](/roadmap) for other registries.

---

## What's next

- **The lighter alternative for same-monorepo consumers** → [Type-safe events](/type-safe-events)
- **Using the serializer with a store and relay** → [Postgres to Kafka](/postgres-to-kafka) (the `serializer` option on `Relay`)
- **Consumer-side decode patterns** → [Consuming events](/consuming-events)
