# eventferry quickstart: Postgres → Kafka in two minutes

You need Docker and Node.js 18+.

```bash
docker compose up -d --wait
npm install && npm start
```

You should see something like:

```
placed order c330a7f7-…; its event is waiting in the outbox table
[outbox] INFO relay started { batchSize: 100, pollIntervalMs: 200, waker: false }
[outbox] DEBUG batch claimed { count: 1 }
consumer received: {
  key: 'c330a7f7-…',
  value: { total: 42, orderId: 'c330a7f7-…' },
  headers: { 'content-type': 'application/json', 'message-id': 'de9fb3d9-…', 'aggregate-type': 'order', … }
}
[outbox] INFO relay stopped
```

`--wait` holds until Postgres and Redpanda pass their healthchecks. On recent Node versions
kafkajs itself prints a harmless `TimeoutNegativeWarning`; it doesn't affect the run.

## What just happened

[`index.ts`](./index.ts) created the `outbox` table with `createMigrationSql`, then wrote an
`orders` row and its `orders.created` event in **one Postgres transaction**
(`PostgresStore.enqueue`). They commit together or not at all, so you can't save an order and
lose its event, or announce an order that was rolled back. A `Relay` then polled the outbox,
published the row to Redpanda (a Kafka-compatible broker) with `KafkaPublisher`, and marked it
`done`. A plain kafkajs consumer read it back and printed it with `decode` from
`@eventferry/kafka/consume`. Run `npm start` again and you get a new order and a new event.

Postgres listens on host port **5433**, so a local Postgres on 5432 is not in the way. Override
the defaults with `DATABASE_URL` and `KAFKA_BROKER`. Clean up with `docker compose down`.

Next: the [root README](../../README.md) covers the low-latency relay modes, retries and the
DLQ, typed events and tracing.
