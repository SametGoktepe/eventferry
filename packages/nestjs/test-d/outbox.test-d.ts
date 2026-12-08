// Type-level tests. Not executed — verified by `tsc --noEmit` via
// tsconfig.test-d.json. Each `@ts-expect-error` asserts that the line below it
// is a compile error; if the typing regressed, tsc would flag the unused
// directive and fail.
import type { StandardSchemaV1 } from "@eventferry/core";
import { EventferryModule, type OutboxService } from "../src/index.js";

declare const orderSchema: StandardSchemaV1<{ orderId: string; total: number }>;
const registry = { "orders.created": { aggregateType: "order", schema: orderSchema } };

// Shaped like PostgresStore: enqueue takes a narrower tx than `unknown`.
const store = {
  async enqueue(_tx: { client: string }, _msg: unknown): Promise<string> {
    return "id";
  },
  async claimBatch() {
    return [];
  },
  async markDone() {},
  async markFailed() {},
};

const publisher = {
  async connect() {},
  async disconnect() {},
  async publish() {
    return [];
  },
};

export async function outboxServiceTypes(outbox: OutboxService<typeof registry, { client: string }>) {
  // ✓ correct topic, payload and tx type
  await outbox.enqueue({ client: "tx" }, "orders.created", {
    aggregateId: "o-1",
    payload: { orderId: "o-1", total: 1 },
  });

  await outbox.enqueue({ client: "tx" }, "orders.created", {
    aggregateId: "o-1",
    payload: {
      orderId: "o-1",
      // @ts-expect-error wrong payload shape: total must be a number
      total: "nope",
    },
  });

  // @ts-expect-error unknown topic
  await outbox.enqueue({ client: "tx" }, "orders.unknown", { aggregateId: "o-1", payload: {} });

  // @ts-expect-error wrong tx type
  await outbox.enqueue({ wrong: true }, "orders.created", {
    aggregateId: "o-1",
    payload: { orderId: "o-1", total: 1 },
  });

  const decoded: { orderId: string; total: number } = await outbox.decode("orders.created", "{}");
  void decoded;
}

export function moduleOptionTypes() {
  // ✓ a real-shaped store, registry and publisher
  EventferryModule.forRoot({ store, registry, publisher, relay: { batchSize: 50 } });

  // @ts-expect-error the store must be able to enqueue
  EventferryModule.forRoot({ store: { ...store, enqueue: undefined }, registry, publisher });

  // @ts-expect-error the relay's store and publisher come from the top level
  EventferryModule.forRoot({ store, registry, publisher, relay: { publisher } });
}
