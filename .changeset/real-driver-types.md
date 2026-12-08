---
"@eventferry/postgres": patch
"@eventferry/kafka": patch
---

Accept the real driver objects the docs tell you to pass, under `strict` TypeScript.

- `@eventferry/postgres`: `NotificationConnection.connect()` now returns `Promise<unknown>`, so `new PostgresNotifyWaker({ connect: () => new pg.Client(...) })` compiles with current `@types/pg`, where `connect()` resolves to the client.
- `@eventferry/kafka`: `IncomingHeaders` now accepts `(Buffer | string)[]` values, so `decode(message)` takes a kafkajs `eachMessage` message as-is. When a header key repeats, `decodeHeaders` and `extractTraceContext` use its last value, like the Java client's `Headers.lastHeader()`. Empty arrays are dropped.
