import {
  NoopLogger,
  OutboxValidationError,
  type OutboxMessageInput,
  type OutboxRecord,
  type PublishableMessage,
  type StandardSchemaV1,
} from "@eventferry/core";
import { Inject, Injectable, Module, type INestApplicationContext } from "@nestjs/common";
import { NestFactory } from "@nestjs/core";
import { afterEach, describe, expect, it, vi } from "vitest";
import { EventferryModule, OutboxService, Relay } from "../src/index.js";

interface Order {
  orderId: string;
  total: number;
}

const orderSchema: StandardSchemaV1<Order> = {
  "~standard": {
    version: 1,
    vendor: "test",
    validate: (v) =>
      typeof (v as Order).total === "number"
        ? { value: v as Order }
        : { issues: [{ message: "total must be a number" }] },
  },
};

const registry = { "orders.created": { aggregateType: "order", schema: orderSchema } };

interface Tx {
  id: string;
}

// In-memory store: enqueue appends, claimBatch hands rows to the relay.
function memoryStore() {
  const rows: OutboxRecord[] = [];
  return {
    enqueue: vi.fn(async (_tx: Tx, msg: OutboxMessageInput): Promise<string> => {
      const id = String(rows.length + 1);
      rows.push({
        ...msg,
        id,
        messageId: `m-${id}`,
        key: msg.key ?? null,
        headers: msg.headers ?? {},
        traceId: null,
        status: "pending",
        attempts: 0,
        nextRetryAt: null,
        createdAt: new Date(),
        processedAt: null,
      });
      return `m-${id}`;
    }),
    claimBatch: vi.fn(async (n: number) => rows.splice(0, n)),
    markDone: vi.fn(async (_ids: string[]) => undefined),
    markFailed: vi.fn(async () => undefined),
  };
}

function fakePublisher() {
  return {
    connect: vi.fn(async () => undefined),
    disconnect: vi.fn(async () => undefined),
    publish: vi.fn(async (msgs: PublishableMessage[]) =>
      msgs.map((m) => ({ recordId: m.recordId, ok: true })),
    ),
  };
}

const relayOptions = { logger: new NoopLogger(), pollIntervalMs: 5 };

let app: INestApplicationContext | undefined;
afterEach(async () => {
  await app?.close();
  app = undefined;
});

describe("EventferryModule.forRoot", () => {
  it("enqueues in the caller's tx, starts the relay on bootstrap and stops it on close", async () => {
    const store = memoryStore();
    const publisher = fakePublisher();

    @Module({
      imports: [
        EventferryModule.forRoot({ store, registry, publisher, relay: relayOptions }),
      ],
    })
    class AppModule {}

    app = await NestFactory.createApplicationContext(AppModule, { logger: false });
    expect(publisher.connect).toHaveBeenCalledTimes(1);
    expect(app.get(Relay)).toBeInstanceOf(Relay);

    const outbox = app.get<OutboxService<typeof registry, Tx>>(OutboxService);
    const tx = { id: "tx-1" };
    const id = await outbox.enqueue(tx, "orders.created", {
      aggregateId: "o-1",
      payload: { orderId: "o-1", total: 42 },
    });

    expect(id).toBe("m-1");
    expect(store.enqueue).toHaveBeenCalledWith(
      tx,
      expect.objectContaining({ topic: "orders.created", aggregateType: "order", aggregateId: "o-1" }),
    );
    await vi.waitFor(() => expect(store.markDone).toHaveBeenCalledWith(["1"]));
    expect(publisher.publish).toHaveBeenCalledTimes(1);

    await app.close();
    app = undefined;
    expect(publisher.disconnect).toHaveBeenCalledTimes(1);
  });

  it("drains the relay before other modules' onApplicationShutdown, where pools are usually ended", async () => {
    const order: string[] = [];
    const publisher = fakePublisher();
    publisher.disconnect.mockImplementation(async () => void order.push("relay stopped"));

    @Injectable()
    class Db {
      onApplicationShutdown() {
        order.push("pool ended");
      }
    }

    @Module({ providers: [Db] })
    class DbModule {}

    @Module({
      imports: [
        DbModule,
        EventferryModule.forRoot({ store: memoryStore(), registry, publisher, relay: relayOptions }),
      ],
    })
    class AppModule {}

    app = await NestFactory.createApplicationContext(AppModule, { logger: false });
    await app.close();
    app = undefined;
    expect(order).toEqual(["relay stopped", "pool ended"]);
  });

  it("rejects a payload that fails the topic's schema without touching the store", async () => {
    const store = memoryStore();

    @Module({
      imports: [
        EventferryModule.forRoot({
          store,
          registry,
          publisher: fakePublisher(),
          relay: relayOptions,
        }),
      ],
    })
    class AppModule {}

    app = await NestFactory.createApplicationContext(AppModule, { logger: false });
    const outbox = app.get<OutboxService<typeof registry, Tx>>(OutboxService);

    await expect(
      outbox.enqueue({ id: "tx-1" }, "orders.created", {
        aggregateId: "o-1",
        payload: { orderId: "o-1", total: "nope" as unknown as number },
      }),
    ).rejects.toBeInstanceOf(OutboxValidationError);
    expect(store.enqueue).not.toHaveBeenCalled();
  });
});

describe("EventferryModule.forRootAsync", () => {
  it("builds options from injected providers and serves OutboxService to feature modules", async () => {
    const store = memoryStore();
    const publisher = fakePublisher();
    const DEPS = Symbol("DEPS");

    @Module({ providers: [{ provide: DEPS, useValue: { store, publisher } }], exports: [DEPS] })
    class InfraModule {}

    @Injectable()
    class OrdersService {
      constructor(
        @Inject(OutboxService) readonly outbox: OutboxService<typeof registry, Tx>,
      ) {}
    }

    // Does not import EventferryModule: the module is global.
    @Module({ providers: [OrdersService] })
    class OrdersModule {}

    @Module({
      imports: [
        EventferryModule.forRootAsync({
          imports: [InfraModule],
          inject: [DEPS],
          useFactory: (deps: { store: typeof store; publisher: typeof publisher }) => ({
            ...deps,
            registry,
            relay: relayOptions,
          }),
        }),
        OrdersModule,
      ],
    })
    class AppModule {}

    app = await NestFactory.createApplicationContext(AppModule, { logger: false });
    expect(publisher.connect).toHaveBeenCalledTimes(1);

    const { outbox } = app.get(OrdersService);
    await outbox.enqueue({ id: "tx-1" }, "orders.created", {
      aggregateId: "o-2",
      payload: { orderId: "o-2", total: 7 },
    });
    expect(store.enqueue).toHaveBeenCalledTimes(1);
  });
});
