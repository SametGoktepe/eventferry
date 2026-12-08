---
"@eventferry/core": patch
"@eventferry/kafka": patch
"@eventferry/kafka-iam": patch
"@eventferry/schema-registry": patch
"@eventferry/postgres": patch
"@eventferry/mysql": patch
"@eventferry/mssql": patch
"@eventferry/mssql-cdc-relay": patch
---

Fix the high and medium findings from the full-repo review:

- **core (relay):** `fatal`, `poison` and `fenced` errors are terminal (dead-lettered at once), as documented. A record whose payload fails to serialize is dead-lettered instead of failing the whole batch. If the DLQ publish itself fails, the record stays `failed` and is retried after `retry.maxMs` instead of being marked dead. A throwing or rejecting hook no longer breaks the tick. A failed `start()` stops the waker and disconnects the publisher, and a concurrent `start()` shares its outcome. `stop()` always runs every teardown step. A record no serializer can encode is marked dead instead of being retried as a DLQ outage.
- **kafka:**
  - The kafkajs classifier unwraps `KafkaJSNumberOfRetriesExceeded`, treats connection, timeout and lock errors as retriable and SASL failures as fatal, and fixes several broker-code mappings.
  - The Confluent classifier treats `-188` and `ERR__UNKNOWN_TOPIC` as retriable.
  - kafkajs compression is sent as the codec number kafkajs expects.
  - The Confluent driver sends each topic separately, so one bad topic fails only its own messages.
  - `connect()` is idempotent and leaves no half-connected producer behind. Overlapping calls share one producer, so they cannot fence each other's transactional id.
  - Confluent results come back in input order.
  - A throwing tracer can no longer fail a publish.
  - After a failed fence recovery, the next `publish()` reconnects first.
  - Poison messages in a batch are isolated.
- **kafka-iam:** `awsProfile` and `awsRoleArn` are honoured through the signer's profile and role functions; setting both throws. The OAUTHBEARER token lifetime is the absolute expiry in epoch ms, which librdkafka requires. `awsStsRegion` is deprecated and ignored.
- **schema-registry:** a schema configured for the topic is used when no subject-level schema matches. Schema ids are cached separately for keys and values.
- **postgres:**
  - The streaming relay restarts the replication stream after a failed batch or stream error, so unacknowledged commits are re-delivered instead of skipped.
  - A record that fails to serialize is handed to the retry loop, which dead-letters it, instead of failing and replaying its whole commit.
  - The NOTIFY waker reconnects after a dropped connection and wakes the relay once it is listening again. A connection whose `LISTEN` failed is closed.
  - Publication and channel names are case-folded, as Postgres does.
  - `markFailed` and `requeue` no longer touch rows that are already `done` or `dead`.
- **mysql:** JSON columns are read as text and parsed once, so a JSON-string payload survives the round trip. Retry times are computed server-side, so they no longer depend on the client time zone. `markFailed` and `requeue` only touch live rows. A failed binlog batch is demoted to the polling retry path instead of being lost, and the demotion is retried with backoff through a database outage. zongji is asked for JSON text (`jsonStrings`), so 0.7+ works too.
- **mssql:**
  - `enqueue` rejects values longer than their column instead of letting the driver silently truncate them.
  - `markFailed` and `requeue` only touch live rows.
  - `createServiceBrokerSetupSql` validates the service, contract and message-type names.
  - It enables the broker `WITH NO_WAIT` instead of `WITH ROLLBACK IMMEDIATE`. On a busy database the script now stops before creating anything; enable the broker in a maintenance window and re-run it.
- **mssql-cdc-relay:** the waker no longer takes a session-owned `sp_getapplock`. A lock leaked by an error or cancel stayed on the pooled connection and silenced every other waker; the compare-and-set watermark update already settles races. `stop()` clears its shutdown timer, so the process can exit right away.
