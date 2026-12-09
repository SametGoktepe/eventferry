# @eventferry/kafka-iam

## 0.2.6

### Patch Changes

- a919240: The repository moved to the Eventferry organization. The package metadata now points to the new repository and docs site: `homepage` is https://eventferry.github.io/eventferry/, and `repository` and `bugs` point to https://github.com/Eventferry/eventferry. The previous docs address returns 404. The code is unchanged.
- Updated dependencies [a919240]
  - @eventferry/kafka@3.5.5

## 0.2.5

### Patch Changes

- 3066032: Make eventferry findable on npm: every package description now says "transactional outbox", and the new unscoped `eventferry` package re-exports `@eventferry/all` so `npm i eventferry` works. Also fixes two export names in the `@eventferry/all` README that did not exist (`createListenNotifyWaker` → `PostgresNotifyWaker`, `MysqlPollingWaker` → `MysqlBinlogRelay`).
- Updated dependencies [3066032]
  - @eventferry/kafka@3.5.4

## 0.2.4

### Patch Changes

- Updated dependencies [4c601a3]
  - @eventferry/kafka@3.5.3

## 0.2.3

### Patch Changes

- 6970756: Fix the high and medium findings from the full-repo review:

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

- Updated dependencies [6970756]
  - @eventferry/kafka@3.5.2

## 0.2.2

### Patch Changes

- Updated dependencies [4c9ff9e]
  - @eventferry/kafka@3.5.1

## 0.2.1

### Patch Changes

- Updated dependencies [715523f]
- Updated dependencies [fb0549d]
- Updated dependencies [08d3384]
- Updated dependencies [90b69c6]
- Updated dependencies [ba81a78]
  - @eventferry/kafka@3.5.0

## 0.2.0

### Minor Changes

- c51fb73: New package: `@eventferry/kafka-iam` — AWS MSK IAM (SASL/OAUTHBEARER over SigV4) helper.

  `createMskIamSasl({ region })` returns a ready-to-use `sasl` block for `KafkaPublisher` backed by the official `aws-msk-iam-sasl-signer-js` library (optional peer). Supports named profiles, assumed IAM roles, and custom signer DI for tests. Tokens are cached process-locally with a configurable refresh-ahead window (default 60 s on the 15-minute MSK token lifetime), and concurrent refresh attempts dedupe onto a single in-flight `generateAuthToken` call. Transient signer failures clear the in-flight slot so the next call retries cleanly.

  Zero changes to `@eventferry/kafka` — the helper plugs into the existing `SaslOauthbearerConfig` surface.

### Patch Changes

- Updated dependencies [3e0c5ee]
- Updated dependencies [ac7a964]
- Updated dependencies [4007a8e]
  - @eventferry/kafka@3.4.0
