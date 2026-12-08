---
"@eventferry/all": patch
"@eventferry/core": patch
"@eventferry/kafka": patch
"@eventferry/kafka-iam": patch
"@eventferry/mssql": patch
"@eventferry/mssql-cdc-relay": patch
"@eventferry/mysql": patch
"@eventferry/postgres": patch
"@eventferry/schema-registry": patch
"eventferry": minor
---

Make eventferry findable on npm: every package description now says "transactional outbox", and the new unscoped `eventferry` package re-exports `@eventferry/all` so `npm i eventferry` works. Also fixes two export names in the `@eventferry/all` README that did not exist (`createListenNotifyWaker` → `PostgresNotifyWaker`, `MysqlPollingWaker` → `MysqlBinlogRelay`).
