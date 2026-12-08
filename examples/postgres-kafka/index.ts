import { randomUUID } from "node:crypto";
import { Kafka, logLevel } from "kafkajs";
import pg from "pg";
import { Relay } from "@eventferry/core";
import { KafkaPublisher } from "@eventferry/kafka";
import { decode, type IncomingKafkaMessage } from "@eventferry/kafka/consume";
import { PostgresStore, createMigrationSql } from "@eventferry/postgres";

const DATABASE_URL = process.env.DATABASE_URL ?? "postgres://postgres:postgres@localhost:5433/postgres";
const BROKERS = [process.env.KAFKA_BROKER ?? "localhost:9092"];
const TOPIC = "orders.created";

const pool = new pg.Pool({ connectionString: DATABASE_URL });
const kafka = new Kafka({ clientId: "eventferry-quickstart", brokers: BROKERS, logLevel: logLevel.WARN });

// 1. Setup: the outbox table (idempotent DDL), a business table and the topic.
await pool.query(createMigrationSql("outbox"));
await pool.query("CREATE TABLE IF NOT EXISTS orders (id text PRIMARY KEY, total numeric NOT NULL)");
const store = new PostgresStore({ pool });

const admin = kafka.admin();
await admin.connect();
if (!(await admin.listTopics()).includes(TOPIC)) {
  await admin.createTopics({ topics: [{ topic: TOPIC }], waitForLeaders: true });
}
await admin.disconnect();

// 2. Write side: the order row and its event commit in ONE transaction.
const order = { id: randomUUID(), total: 42 };
const client = await pool.connect();
try {
  await client.query("BEGIN");
  await client.query("INSERT INTO orders (id, total) VALUES ($1, $2)", [order.id, order.total]);
  await store.enqueue(client, {
    topic: TOPIC,
    aggregateType: "order",
    aggregateId: order.id, // also the Kafka key
    payload: { orderId: order.id, total: order.total },
  });
  await client.query("COMMIT");
  console.log(`placed order ${order.id}; its event is waiting in the outbox table`);
} catch (err) {
  await client.query("ROLLBACK");
  throw err;
} finally {
  client.release();
}

// 3. Publish side: the relay polls the outbox and publishes to Kafka.
const relay = new Relay({ store, publisher: new KafkaPublisher({ brokers: BROKERS, idempotent: true }) });
await relay.start();

// 4. Consumer: any Kafka client works; decode() normalizes key, value and headers.
const consumer = kafka.consumer({ groupId: "eventferry-quickstart" });
await consumer.connect();
await consumer.subscribe({ topic: TOPIC, fromBeginning: true });
const received = new Promise<void>((resolve, reject) => {
  consumer
    .run({
      eachMessage: async ({ message }) => {
        // Cast: published IncomingHeaders lacks kafkajs array headers until eventferry #76 is released.
        const m = decode(message as IncomingKafkaMessage);
        console.log("consumer received:", { key: m.key, value: m.value, headers: m.headers });
        if (m.key === order.id) resolve();
      },
    })
    .catch(reject);
});

const timeout = setTimeout(() => {
  console.error("no event after 30s: is `docker compose up -d --wait` running?");
  process.exit(1);
}, 30_000);
await received;
clearTimeout(timeout);

await consumer.disconnect();
await relay.stop();
await pool.end();
