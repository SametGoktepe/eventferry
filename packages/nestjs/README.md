# @eventferry/nestjs

[![npm](https://img.shields.io/npm/v/@eventferry/nestjs.svg)](https://www.npmjs.com/package/@eventferry/nestjs)

**NestJS module for the transactional outbox pattern.** Write an event in the same database
transaction as your data, and let a relay publish it to Kafka or Redpanda. `EventferryModule`
wires an [eventferry](https://github.com/SametGoktepe/eventferry) store, a typed registry and a
`Relay` into your app:

- `OutboxService`: an injectable, typed `enqueue` that validates the payload and inserts it with
  *your* transaction.
- The relay starts when the app boots and drains its in-flight batch when the app shuts down.
- It works with PostgreSQL, MySQL / MariaDB and SQL Server, through `forRoot()` or `forRootAsync()`.

## Install

```bash
npm i @eventferry/nestjs @eventferry/core @eventferry/postgres @eventferry/kafka pg kafkajs
```

`@nestjs/common` and `@nestjs/core` (10, 11 or 12) are peer dependencies. Swap
`@eventferry/postgres` + `pg` for `@eventferry/mysql` + `mysql2` or `@eventferry/mssql` + `mssql`.

## Usage

A complete PostgreSQL + Kafka app. The payload schema can be any
[Standard Schema](https://standardschema.dev) library (Zod 3.24+, Valibot, ArkType…).

```ts
// src/outbox.registry.ts
import { z } from "zod";

export const registry = {
  "orders.created": {
    aggregateType: "order",
    schema: z.object({ orderId: z.string(), total: z.number() }),
  },
};
```

```ts
// src/database.module.ts
import { Global, Inject, Module, type OnApplicationShutdown } from "@nestjs/common";
import { Pool } from "pg";

export const PG_POOL = Symbol("PG_POOL");

@Global()
@Module({
  providers: [
    { provide: PG_POOL, useFactory: () => new Pool({ connectionString: process.env.DATABASE_URL }) },
  ],
  exports: [PG_POOL],
})
export class DatabaseModule implements OnApplicationShutdown {
  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}

  // End the pool here, not in onModuleDestroy: the relay drains before this hook runs.
  onApplicationShutdown() {
    return this.pool.end();
  }
}
```

```ts
// src/app.module.ts
import { Module } from "@nestjs/common";
import { EventferryModule } from "@eventferry/nestjs";
import { KafkaPublisher } from "@eventferry/kafka";
import { PostgresStore, createMigrationSql } from "@eventferry/postgres";
import type { Pool } from "pg";
import { DatabaseModule, PG_POOL } from "./database.module";
import { OrdersModule } from "./orders/orders.module";
import { registry } from "./outbox.registry";

@Module({
  imports: [
    DatabaseModule,
    EventferryModule.forRootAsync({
      inject: [PG_POOL],
      useFactory: async (pool: Pool) => {
        // Idempotent DDL: safe to run on every boot.
        await pool.query(createMigrationSql("outbox"));
        return {
          store: new PostgresStore({ pool }),
          registry,
          publisher: new KafkaPublisher({
            brokers: (process.env.KAFKA_BROKERS ?? "localhost:9092").split(","),
            idempotent: true,
          }),
          relay: { dlq: { topic: "orders.dlq" } },
        };
      },
    }),
    OrdersModule,
  ],
})
export class AppModule {}
```

```ts
// src/orders/orders.service.ts
import { Inject, Injectable } from "@nestjs/common";
import { OutboxService } from "@eventferry/nestjs";
import type { Pool, PoolClient } from "pg";
import { PG_POOL } from "../database.module";
import type { registry } from "../outbox.registry";

@Injectable()
export class OrdersService {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    private readonly outbox: OutboxService<typeof registry, PoolClient>,
  ) {}

  async placeOrder(order: { id: string; total: number }) {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      await client.query("INSERT INTO orders (id, total) VALUES ($1, $2)", [order.id, order.total]);
      // Same transaction: the order and its event commit (or roll back) together.
      await this.outbox.enqueue(client, "orders.created", {
        aggregateId: order.id, // also the Kafka key, so one order's events stay in order
        payload: { orderId: order.id, total: order.total },
      });
      await client.query("COMMIT");
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }
}
```

```ts
// src/orders/orders.module.ts
import { Module } from "@nestjs/common";
import { OrdersService } from "./orders.service";

// No need to import EventferryModule here: it is global.
@Module({ providers: [OrdersService], exports: [OrdersService] })
export class OrdersModule {}
```

```ts
// src/main.ts
import { NestFactory } from "@nestjs/core";
import { AppModule } from "./app.module";

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.enableShutdownHooks(); // on SIGTERM, drain the relay before the pool closes
  await app.listen(3000);
}
void bootstrap();
```

The type parameters on `OutboxService` make `enqueue` check the topic name, the payload shape and
the transaction type at compile time. At runtime the payload is validated against the schema, and
an `OutboxValidationError` is thrown before anything is written. Nest injects by class, so
nothing checks that `Tx` matches the store you configured: use your store's transaction type
(`PoolClient` for `PostgresStore`).

If your build does not emit decorator metadata (esbuild, Vite), inject it explicitly:
`@Inject(OutboxService) private readonly outbox: OutboxService<…>`.

## API

| Export | What it is |
| --- | --- |
| `EventferryModule.forRoot(options)` | Registers the module with options you already have. |
| `EventferryModule.forRootAsync({ imports, inject, useFactory })` | Builds the options from other providers (config, a pool). `useClass` and `useExisting` work too (the class implements `create()`). |
| `OutboxService<Registry, Tx>` | Injectable. `enqueue(tx, topic, msg)` validates and inserts inside `tx`. `validate(topic, value)` and `decode(topic, bytes)` check a payload on the consumer side. |
| `Relay` | The running relay, for a health check, say. Inject it with the `Relay` exported from `@eventferry/nestjs`: that is the exact class the module provides, even if your app resolves another copy of `@eventferry/core`. |

### Options

| Option | Type | Notes |
| --- | --- | --- |
| `store` | `PostgresStore` \| `MysqlStore` \| `MssqlStore` | Used by `OutboxService` and the relay. |
| `registry` | `OutboxRegistry` | Topic name → `{ aggregateType, schema }`. |
| `publisher` | `Publisher` | Usually a `KafkaPublisher`. |
| `relay` | `Omit<RelayOptions, "store" \| "publisher">` | `batchSize`, `pollIntervalMs`, `retry`, `dlq`, `serializer`, `logger`, `hooks`, `waker`. See [`@eventferry/core`](../core). |

## Lifecycle

- **Bootstrap:** `onApplicationBootstrap` calls `relay.start()`, which connects the publisher. If
  the broker is unreachable, the app fails to start.
- **Shutdown:** `beforeApplicationShutdown` calls `relay.stop()`, which finishes the in-flight
  batch and disconnects the publisher. This runs before every module's `onApplicationShutdown`,
  so end your database pool there (or later), not in `onModuleDestroy`.
- Call `app.enableShutdownHooks()` in `main.ts` so that `SIGTERM` and `SIGINT` run these hooks.

Running several replicas is safe. Each one runs a relay, and the stores claim rows with
`SKIP LOCKED` / `READPAST`, so concurrent relays never claim the same row. Delivery is
at-least-once, so keep consumers idempotent (dedupe on the `message-id` header).

## MySQL and SQL Server

Only the store and the transaction type change:

```ts
// MySQL / MariaDB (mysql2/promise)
store: new MysqlStore({ pool }),
// …
constructor(private readonly outbox: OutboxService<typeof registry, PoolConnection>) {}
await this.outbox.enqueue(conn, "orders.created", { aggregateId, payload });

// SQL Server / Azure SQL (mssql)
store: new MssqlStore({ pool }),
// …
constructor(private readonly outbox: OutboxService<typeof registry, sql.Transaction>) {}
await this.outbox.enqueue(tx, "orders.created", { aggregateId, payload });
```

📖 **Full documentation:** [github.com/SametGoktepe/eventferry](https://github.com/SametGoktepe/eventferry#readme)

## License

MIT
