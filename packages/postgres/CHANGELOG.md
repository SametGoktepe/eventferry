# @eventferry/postgres

## 3.3.7

### Patch Changes

- a919240: The repository moved to the Eventferry organization. The package metadata now points to the new repository and docs site: `homepage` is https://eventferry.github.io/eventferry/, and `repository` and `bugs` point to https://github.com/Eventferry/eventferry. The previous docs address returns 404. The code is unchanged.
- Updated dependencies [a919240]
  - @eventferry/core@3.4.3

## 3.3.6

### Patch Changes

- 3066032: Make eventferry findable on npm: every package description now says "transactional outbox", and the new unscoped `eventferry` package re-exports `@eventferry/all` so `npm i eventferry` works. Also fixes two export names in the `@eventferry/all` README that did not exist (`createListenNotifyWaker` → `PostgresNotifyWaker`, `MysqlPollingWaker` → `MysqlBinlogRelay`).
- Updated dependencies [3066032]
  - @eventferry/core@3.4.2

## 3.3.5

### Patch Changes

- 4c601a3: Accept the real driver objects the docs tell you to pass, under `strict` TypeScript.

  - `@eventferry/postgres`: `NotificationConnection.connect()` now returns `Promise<unknown>`, so `new PostgresNotifyWaker({ connect: () => new pg.Client(...) })` compiles with current `@types/pg`, where `connect()` resolves to the client.
  - `@eventferry/kafka`: `IncomingHeaders` now accepts `(Buffer | string)[]` values, so `decode(message)` takes a kafkajs `eachMessage` message as-is. When a header key repeats, `decodeHeaders` and `extractTraceContext` use its last value, like the Java client's `Headers.lastHeader()`. Empty arrays are dropped.

## 3.3.4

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
  - @eventferry/core@3.4.1

## 3.3.3

### Patch Changes

- 4c9ff9e: Fix five critical defects found in a full-repo review:

  - **kafka (Confluent driver):** `acks` / `compression` moved from every `send()` to the producer config. The `@confluentinc/kafka-javascript` compat layer rejects them on `send()` with `ERR__INVALID_ARG`, so the Confluent driver could not publish at all.
  - **mysql (binlog relay):** without `startPosition` the relay now really tails from end-of-log (`startAtEnd`); before, it dumped from the oldest binlog and republished every historical outbox INSERT. `start()` now resolves only once zongji has pinned its position, and ROTATE events update the filename (`binlogName`, not `nextBinlog`).
  - **mssql-cdc-relay:** `createCdcEnablementSql` now provisions exactly what `MssqlCdcWaker` reads — `[eventferry].[cdc_watermark] (capture_instance, last_lsn, updated_at)`, creating the schema and seeding the row at the capture instance's min LSN. Retention-overrun recovery now clamps the stored watermark, so the waker resumes instead of erroring every cycle. Peer ranges on `@eventferry/core` / `@eventferry/mssql` are now `^` instead of exact pins.
  - **mssql:** `mssql` is a required peer (it is imported statically), so npm 7+ / pnpm 8+ install it and `@eventferry/all` no longer crashes on import without it.
  - **postgres (streaming relay):** server keepalives are answered, so `wal_sender_timeout` no longer drops the connection; while idle the keepalive LSN is confirmed so the slot stops retaining WAL.

## 3.3.2

### Patch Changes

- Updated dependencies [715523f]
- Updated dependencies [fb0549d]
  - @eventferry/core@3.4.0

## 3.3.1

### Patch Changes

- 3c33f71: **chore: ship `CHANGELOG.md` inside the npm tarball**

  Previously, each package's `files` allowlist contained only `"dist"` (and `"sql"` for `@eventferry/postgres`), so the auto-generated `CHANGELOG.md` was never published. Users browsing the package on npmjs.com or unpacking the tarball couldn't see release notes — they had to navigate to the GitHub repo.

  This release adds `"CHANGELOG.md"` to the `files` array of every publishable package. Starting with this version, the per-version release notes are accessible:

  - Directly in `node_modules/@eventferry/<pkg>/CHANGELOG.md` after `npm install`
  - In the file listing on npmjs.com (under the "Code" / "Files" tab, depending on the npm UI)
  - Inside the tarball downloaded from `https://registry.npmjs.org/...`

  No code or API surface changes.

- Updated dependencies [3c33f71]
  - @eventferry/core@3.3.1

## 3.3.0

### Minor Changes

- cdc20cf: **feat: DLQ enrichment + backpressure runtime + quota multiplier — Tier 1 of the reliability gap closed**

  ### DLQ enrichment

  Records routed to the dead-letter queue now carry the full context an operator needs to triage:

  | Header                      | Set by    | Note                                                                                             |
  | --------------------------- | --------- | ------------------------------------------------------------------------------------------------ |
  | `original-topic`            | relay     | already existed                                                                                  |
  | `dlq-reason`                | publisher | already existed (`error.message`)                                                                |
  | `dlq-failed-at`             | publisher | already existed (ISO timestamp)                                                                  |
  | `dlq-error-class`           | publisher | **new** — `error.name` / constructor name                                                        |
  | `dlq-attempts`              | relay     | **new** — string-encoded `attempts` count                                                        |
  | `dlq-original-aggregate-id` | relay     | **new** — for joining with business state                                                        |
  | `dlq-original-message-id`   | relay     | **new** — for dedup / idempotency lookups                                                        |
  | `dlq-error-stack`           | relay     | **new** — opt-in via `DlqConfig.includeStackTraces`, truncated to `maxStackBytes` (default 4 KB) |

  ```ts
  new Relay({
    store,
    publisher,
    dlq: { topic: "orders.dlq", includeStackTraces: true, maxStackBytes: 4096 },
  });
  ```

  ### Backpressure runtime behavior

  When the driver classifies a failure as `errorKind: "backpressure"` (client-side producer queue full), the relay no longer treats it like a regular retriable failure. Instead:

  - The record is re-queued via the new `OutboxStore.requeue(id, retryAt)` method,
  - `attempts` is **not incremented** — the buffer being full is a "slow down" signal, not the record's fault,
  - The retry is scheduled `RetryConfig.backpressureDelayMs` ms ahead (default 1000 ms).

  Stores that don't implement `requeue` fall back to `markFailed` (with attempts++); both `@eventferry/postgres` and `@eventferry/mysql` ship a real implementation.

  ### Quota multiplier

  When the driver classifies a failure as `errorKind: "quota"` (broker `THROTTLING_QUOTA_EXCEEDED`), the scheduled retry delay is multiplied by `RetryConfig.quotaMultiplier` (default 5) so the producer gives the broker breathing room. Quota failures DO count as attempts — after the budget is exhausted the record routes to DLQ + `dead`.

  ### New / changed types

  - `RetryConfig` gains `backpressureDelayMs?` and `quotaMultiplier?`.
  - `DlqConfig` gains `includeStackTraces?` and `maxStackBytes?`.
  - `OutboxStore.requeue?(recordId, retryAt)` is a new **optional** method. Stores without it fall through to `markFailed`.

  ### Backward compatibility

  Pure-additive everywhere. Default behavior matches the prior release:

  - A `RetryConfig` without `backpressureDelayMs` uses 1000 ms (sensible default).
  - A `DlqConfig` without `includeStackTraces` keeps DLQ messages small (default off).
  - An `OutboxStore` without `requeue` falls back to `markFailed` — same as before, just with a documented quirk.

  This closes the last three Tier 1 items in `docs/kafka-gap-analysis/reliability.md`. Phase A reliability surface is now ~100% complete.

### Patch Changes

- Updated dependencies [cdc20cf]
  - @eventferry/core@3.3.0

## 3.2.1

### Patch Changes

- 9beb3e2: **chore: migrate to independent versioning (Astro pattern)**

  Fixes the major-version inflation that produced four consecutive surprise majors (`1.0.4 → 2.0.0`, `2.0.0 → 3.0.0`, `3.0.0 → 4.0.0 corrected to 3.1.0`, `3.1.0 → 4.0.0 corrected to 3.2.0`) from changesets whose frontmatter only asked for `minor`.

  **Root cause** (cited in [changesets/changesets#1759](https://github.com/changesets/changesets/issues/1759) and [docs/decisions.md](https://github.com/changesets/changesets/blob/main/docs/decisions.md)): the adapters listed `@eventferry/core` as a `peerDependency` with `workspace:*`. Changesets' documented rule is that an internal bump of a peer forces a major bump on the dependent — and the `fixed: [["@eventferry/*"]]` group reconciler then propagated that major across every package in the group.

  **Fix** (exactly the [Astro config](https://github.com/withastro/astro/blob/main/.changeset/config.json)):

  1. `.changeset/config.json` — drop `fixed`, set `linked: []`, enable
     `___experimentalUnsafeOptions_WILL_CHANGE_IN_PATCH.onlyUpdatePeerDependentsWhenOutOfRange: true`.
  2. Move `@eventferry/core` from `peerDependencies` to `dependencies` in
     `@eventferry/postgres`, `@eventferry/mysql`, `@eventferry/kafka`, and
     `@eventferry/schema-registry`. External user-facing peers (`pg`,
     `mysql2`, `kafkajs`, `@confluentinc/kafka-javascript`,
     `@kafkajs/confluent-schema-registry`) stay unchanged.

  **Effect on releases.** Packages now evolve at independent semver tempos: a `core: minor` changeset produces `core@3.3.0` alongside `postgres@3.2.1` (patch, from "Updated dependencies"). No more major surprises. No more manual force-push corrections.

  **Effect on consumers.** Pure-additive at the install boundary: `npm i @eventferry/kafka` now resolves `@eventferry/core` automatically (it's a regular dep). Previously consumers had to install it themselves as a peer; the typical flow already did this. No source-code changes required.

- Updated dependencies [9beb3e2]
  - @eventferry/core@3.2.1

## 3.2.0

### Patch Changes

- @eventferry/core@3.2.0

## 3.1.0

### Patch Changes

- Updated dependencies [da39b08]
  - @eventferry/core@3.1.0

## 3.0.0

### Patch Changes

- Updated dependencies [f0c7483]
  - @eventferry/core@3.0.0

## 2.0.0

### Patch Changes

- @eventferry/core@2.0.0

## 1.0.4

### Patch Changes

- Updated dependencies [64d115d]
  - @eventferry/core@1.0.4

## 1.0.3

### Patch Changes

- Updated dependencies [aaca9a2]
  - @eventferry/core@1.0.3

## 1.0.2

### Patch Changes

- 89f1867: Declare `engines.node` (>=18) so npm shows the supported Node version and tooling can warn on unsupported runtimes.
- Updated dependencies [89f1867]
  - @eventferry/core@1.0.2

## 1.0.1

### Patch Changes

- docs: polish per-package READMEs (npm page content). No code changes.
- Updated dependencies
  - @eventferry/core@1.0.1

## 1.0.0

### Minor Changes

- b06f8ec: Add a low-latency notify-driven relay (Postgres `LISTEN`/`NOTIFY`).

  - **core:** new `Waker` interface and an optional `Relay({ waker })`. The relay's
    idle wait is now interruptible — when the waker signals, it claims immediately
    instead of sleeping out `pollIntervalMs`. With no waker, behavior is unchanged.
  - **postgres:** `PostgresNotifyWaker` holds a dedicated `LISTEN` connection and
    wakes the relay on each notification, reconnecting with backoff if it drops.
    `createNotifyTriggerSql(table, channel)` emits an `AFTER INSERT FOR EACH STATEMENT`
    trigger that `pg_notify`s on commit (empty payload — the relay re-claims).
  - Polling remains the safety net: a missed notification is caught by the next poll,
    so no event is lost. All ordering/retry/DLQ/crash-recovery guarantees are unchanged.
  - No new dependencies (`LISTEN`/`NOTIFY` is native to `pg`).

- b06f8ec: Add a retention helper: `PostgresStore.purgeDone({ olderThanMs, batchSize?, maxRows? })`.

  Batch-deletes `done` rows whose `processed_at` is older than the cutoff and returns the
  total removed, keeping the outbox table from growing unbounded. Run it periodically
  (your own scheduler). Only `done` rows are purged.

  Also adds `createRetentionIndexSql(table)` — an optional partial index over done rows
  (`WHERE status = 2`) that speeds up the purge scan on high-volume tables; the default
  indexes intentionally exclude done rows, so add this only if retention scans get slow.

- b06f8ec: Add a streaming relay that publishes straight from the Postgres WAL (logical replication).

  - **postgres:** `PostgresStreamingRelay` consumes INSERTs on the outbox table via
    `pg-logical-replication` + `pgoutput` (built-in, no DB extension) and publishes them
    with no claim query on the happy path — lower DB load than the notify waker. A failed
    publish is demoted to `failed`; an internal claim-based retry loop drains it with the
    existing backoff / DLQ / dead handling. `pg-logical-replication` is a new **optional**
    peer dependency, loaded only in streaming mode.
  - **postgres:** `PostgresStore` gains `claimFailedOnly` (claims only `failed`/timed-out
    `processing` rows, never `pending`) so the stream owns pending rows with no duplication.
    `createPublicationSql(table, publication)` emits an idempotent insert-only publication.
  - **core:** the record→message builder is extracted as `buildPublishable(record,
serializer)` and shared by `Relay` and the streaming relay (no behavior change).
  - **At-least-once:** the slot's LSN is acknowledged only after a batch's side effects
    commit; a crash re-streams and re-publishes (idempotent consumers absorb the duplicate).
  - **Ordering:** streaming is best-effort per-aggregate (a retried failure may land after
    later same-aggregate rows). Use the polling relay for the strict head-of-aggregate
    guarantee. Requires `wal_level = logical`.

- b06f8ec: Strict per-aggregate ordering, crash recovery, and driver/packaging fixes.

  - **postgres:** the claim query now enforces strict per-aggregate ordering by
    only taking the _head_ of each aggregate (no earlier unfinished row for the
    same `aggregateId`). At most one in-flight message per aggregate; failed
    messages block their successors until resolved.
  - **postgres:** added a `claimed_at` column and a visibility-timeout reaper
    (`claimTimeoutMs`, default 60s) so rows orphaned by a crashed relay are
    reclaimed instead of stuck in `processing` forever. Migration is upgrade-safe
    (`ADD COLUMN IF NOT EXISTS`); the partial indexes were retuned for the new
    ordered, reaper-aware claim.
  - **core:** dead-lettered messages now carry the real `original-topic` header
    (previously always empty); `ConsoleLogger` routes warn/error to the matching
    `console` methods.
  - **kafka:** the confluent driver now honors `acks` and `compression` (it
    silently ignored them before), matching the kafkajs driver.
  - **packaging:** the `@eventferry/postgres/migrations` subpath export now
    advertises its types; `pnpm-workspace.yaml` dropped an invalid placeholder
    block.

  Note: `claimTimeoutMs` should exceed your worst-case publish latency. This is
  an at-least-once system — pair it with idempotent producers/consumers.

- b06f8ec: Add W3C trace propagation (OpenTelemetry-compatible), dependency-free.

  - **core:** new `Tracing` interface (`inject(carrier)`), the shape of an OpenTelemetry
    `TextMapPropagator` — the library depends on no tracing package.
  - **postgres:** `PostgresStore({ tracing })` captures the active W3C
    `traceparent`/`tracestate` into the row's headers at `enqueue`, so it rides along to
    the published message (on every path — polling, notify, streaming — since headers
    already pass through) and the consumer can continue the trace.
  - The caller's `headers` object is never mutated. With no `tracing` configured,
    behavior is unchanged. The existing `trace-id` header stays for simple correlation.
  - OpenTelemetry/Datadog/custom integrate via a ~5-line adapter (documented, not bundled).

### Patch Changes

- b06f8ec: The streaming relay now creates its persistent logical replication slot on start if
  it does not already exist (via `pg_create_logical_replication_slot`). Previously it
  assumed the slot was pre-created and `subscribe` would fail otherwise. (Caught by the
  new integration suite against real Postgres.)
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
  - @eventferry/core@1.0.0
