# Reddit drafts: r/node, r/typescript, r/apachekafka

Not posted.

## Read this first: the subreddit rules were NOT verified

Reddit refused every automated fetch while these drafts were written (scripted requests got HTTP 403, and the in-app browser and the fetch tools are blocked from reddit.com). So the drafts below follow general good practice, **not** each subreddit's actual rules. Before posting in each subreddit, open its sidebar and rules page in your own browser and check:

| Check | r/node | r/typescript | r/apachekafka |
| --- | --- | --- | --- |
| Is posting your own project allowed at all? | [ ] | [ ] | [ ] |
| Is there a self-promotion ratio, account-age or karma minimum? | [ ] | [ ] | [ ] |
| Must it go in a weekly / "show off" thread instead of a post? | [ ] | [ ] | [ ] |
| Is a flair required? Which one? | [ ] `[PLACEHOLDER]` | [ ] `[PLACEHOLDER]` | [ ] `[PLACEHOLDER]` |
| Text post or link post? | [ ] | [ ] | [ ] |
| Any rule on AI-written content or low-effort posts? | [ ] | [ ] | [ ] |
| Any rule on vendor/commercial content? (eventferry is MIT, no paid tier) | n/a | n/a | [ ] |

If a subreddit has a project thread, post a shortened version there instead and skip the standalone post.

General choices made in all three drafts, whatever the rules turn out to be:

- **Text posts, written for that subreddit.** Each one leads with a different technical angle instead of cross-posting the same text.
- **Disclosed authorship.** Each says "I built" in the first line.
- **No upvote asks, no HN or dev.to links in the body.** Link the repo and docs only.
- **Space them out.** Don't post all three on the same day; reply to every comment.
- **Limits up front.** Each post says what eventferry doesn't do.

---

## r/node

**Title**

```
I built a transactional outbox library for Node.js (Postgres / MySQL / SQL Server → Kafka). Feedback on the design welcome
```

**Body**

````markdown
I built eventferry, an MIT library for the transactional outbox pattern in Node.js. Posting here because I'd like criticism from people who run Node services against Kafka.

**The problem it solves:** `await db.commit(); await producer.send()` loses the event if the process dies between the two lines (deploy, OOM, broker down). Publishing first has the opposite bug: you announce something that then rolls back.

**The pattern:** write the event into an `outbox` table in the same transaction as your data, and let a relay publish it to Kafka afterwards.

```ts
await client.query("BEGIN");
await client.query("INSERT INTO orders (id, total) VALUES ($1, $2)", [order.id, order.total]);
await store.enqueue(client, {
  topic: "orders.created",
  aggregateType: "order",
  aggregateId: order.id, // also the Kafka key
  payload: { orderId: order.id, total: order.total },
});
await client.query("COMMIT");

// elsewhere, or in the same process:
const relay = new Relay({ store, publisher: new KafkaPublisher({ brokers: ["localhost:9092"] }), dlq: { topic: "orders.dlq" } });
await relay.start();
```

**What the relay handles for you:**

- Multiple relays on one table (`FOR UPDATE SKIP LOCKED`, `READPAST` on SQL Server)
- Strict per-aggregate ordering across relays and retries (with the polling relay)
- Crash recovery: rows a dead relay claimed become claimable again after a timeout
- Retries with backoff and jitter, and a dead-letter topic for poison messages
- Faster than polling if you want it: Postgres LISTEN/NOTIFY or WAL streaming, MySQL binlog, SQL Server Service Broker / CDC

It runs inside your service or as a small worker: no Kafka Connect, no JVM. Works with `pg`, `mysql2` and `mssql`, and with ORMs if you pass the driver-level transaction handle. There's also a NestJS module.

**What it doesn't do:** it's at-least-once (consumers should dedupe on the `message-id` header), it only publishes to Kafka / Redpanda, and it doesn't support MongoDB yet.

Repo (has a Docker example: Postgres + Redpanda): https://github.com/SametGoktepe/eventferry
Docs: https://sametgoktepe.github.io/eventferry/

If you've built an outbox before, I'd especially like to hear what yours got wrong first.
````

---

## r/typescript

**Title**

```
One registry, typed both ways: how I typed outbox events from producer to Kafka consumer with Standard Schema
```

**Body**

````markdown
I built eventferry, a transactional outbox library for Node.js (database → Kafka). This post is about the part I spent the most time on in TypeScript: keeping event payload types identical on the producing and consuming sides without code generation.

You declare each topic once, with any Standard Schema validator (Zod, Valibot, ArkType...). eventferry has no validator dependency of its own.

```ts
import { z } from "zod";
import { defineOutbox } from "@eventferry/core";

export const registry = {
  "orders.created": {
    aggregateType: "order",
    schema: z.object({ orderId: z.string(), total: z.number() }),
  },
  "users.signed_up": {
    aggregateType: "user",
    schema: z.object({ userId: z.string(), email: z.string().email() }),
  },
} as const;
```

`as const` matters: it narrows the topic names to a literal union, so the producer can't enqueue to a topic that isn't declared, and each topic's payload type is inferred from its schema.

Producer side, inside your database transaction:

```ts
const events = defineOutbox(registry, { store });

await events.enqueue(client, "orders.created", {
  aggregateId: order.id,
  payload: { orderId: order.id, total: 99 }, // checked against the schema type
});
```

A payload that fails runtime validation throws `OutboxValidationError`, so the transaction rolls back and nothing reaches the outbox.

Consumer side, with the same registry imported:

```ts
const consumerEvents = defineOutbox(registry);
const event = await consumerEvents.decode("orders.created", message.value!);
//    ^? { orderId: string; total: number }
```

Other typing choices you might have opinions on:

- Publish failures carry a typed `errorKind` union (`retriable`, `fatal`, `poison`, `backpressure`, `quota`, `fenced`) that drives retry vs. dead-letter decisions, instead of matching error strings.
- The type-level behaviour has its own type tests, run with `tsc` in CI alongside the unit tests.
- Every package ships ESM, CommonJS and `.d.ts`; the core has zero runtime dependencies.

Limits: it publishes to Kafka / Redpanda only, from PostgreSQL, MySQL / MariaDB or SQL Server, and delivery is at-least-once.

Repo: https://github.com/SametGoktepe/eventferry
Type-safe events guide: https://sametgoktepe.github.io/eventferry/type-safe-events

Feedback on the API types is very welcome, especially anything that makes inference worse in your editor.
````

---

## r/apachekafka

**Title**

```
Outbox to Kafka from Node.js without Kafka Connect: how I handled ordering, error classification and the DLQ
```

**Body**

````markdown
I built eventferry, an MIT transactional outbox library for Node.js / TypeScript: your service writes events to an outbox table in the same DB transaction as its data (PostgreSQL, MySQL / MariaDB or SQL Server), and a relay publishes them to Kafka or Redpanda. The usual answer here is Debezium plus the outbox event router, and if you already run Connect that's a fine choice. This is for Node teams who don't want a JVM service for one table. I'd like feedback from people who know the producer side better than I do.

**Partitioning and ordering.** The `aggregateId` is the default message key, so one aggregate's events land on one partition. On the database side, a row is only claimable when no earlier row for the same aggregate is pending, in flight or failed, so at most one message per aggregate is in flight across all relays. That keeps per-key order through retries without serializing everything. (The WAL / binlog streaming relays relax this when a retried failure lands after later rows of the same aggregate; the polling relay keeps it.)

**Producer settings.** Idempotent producer by default (`maxInFlightRequests` ≤ 5). An opt-in transactional producer makes each published batch atomic on the broker. The docs spell out the `transactionalId` rule: stable across one instance's restarts, unique across instances. A fenced producer surfaces as its own error kind rather than being retried blindly.

**Error classification.** Each failed publish gets an `errorKind`: `retriable` (normal backoff with jitter), `quota` (longer backoff), `backpressure` (requeued without counting an attempt), and `fatal`, `poison`, `fenced` (terminal). Terminal records and records out of retries go to a DLQ topic. The value, key and original headers are kept, and eventferry adds `original-topic`, `dlq-attempts`, `dlq-error-class`, `dlq-reason` and `dlq-failed-at`, among others. The docs say to route on `dlq-error-class`, not on the message text.

**Other Kafka bits.** Works over `kafkajs` or `@confluentinc/kafka-javascript` behind one API. Confluent Schema Registry serializer (Avro, Protobuf, JSON Schema in the Confluent wire format). AWS MSK IAM (SASL/OAUTHBEARER) helper. W3C trace context in headers from enqueue to consumer.

**What it isn't.** It's at-least-once end to end: a crash between broker ack and marking the row done republishes it, even with the transactional producer, so consumers dedupe on the `message-id` header. It's a publisher, not a consumer framework.

Repo: https://github.com/SametGoktepe/eventferry
Kafka publisher docs: https://sametgoktepe.github.io/eventferry/kafka-publisher
EOS notes: https://sametgoktepe.github.io/eventferry/transactions-and-eos

Specific questions: is the `errorKind` split the one you'd choose? And for people running outboxes at scale: is per-aggregate ordering at claim time enough, or do you also enforce it consumer-side?
````
