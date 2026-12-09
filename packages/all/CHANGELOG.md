# @eventferry/all

## 3.4.3

### Patch Changes

- a919240: The repository moved to the Eventferry organization. The package metadata now points to the new repository and docs site: `homepage` is https://eventferry.github.io/eventferry/, and `repository` and `bugs` point to https://github.com/Eventferry/eventferry. The previous docs address returns 404. The code is unchanged.
- Updated dependencies [a919240]
  - @eventferry/core@3.4.3
  - @eventferry/kafka@3.5.5
  - @eventferry/kafka-iam@0.2.6
  - @eventferry/mssql@1.2.6
  - @eventferry/mssql-cdc-relay@2.1.2
  - @eventferry/mysql@3.4.2
  - @eventferry/postgres@3.3.7
  - @eventferry/schema-registry@3.4.3

## 3.4.2

### Patch Changes

- Updated dependencies [bb09be7]
  - @eventferry/mssql@1.2.5
  - @eventferry/mssql-cdc-relay@2.1.1

## 3.4.1

### Patch Changes

- Updated dependencies [c416e9d]
  - @eventferry/mssql@1.2.4
  - @eventferry/mssql-cdc-relay@2.1.0

## 3.4.0

### Minor Changes

- a1b8b6e: Export the errors `MssqlCdcWaker` actually raises, so they can be matched with `instanceof`.

  - **mssql-cdc-relay:** the package root now exports `MssqlCdcRetentionOverrunError`, `MssqlCdcCaptureDisabledError`, `MssqlCdcWatermarkMissingError`, `MssqlCdcUnsupportedEngineError`, `MssqlCdcReadOnlyReplicaError` and `MssqlCdcStuckError`. Before this, the waker threw or passed these to `onError`, but none of them could be imported. Their `err.name` values are unchanged.
  - **mssql-cdc-relay:** `CdcRelayError`, `CdcNotEnabledError`, `CdcRetentionExceededError`, `WatermarkBelowMinLsnError` and `CdcCaptureJobStoppedError` are deprecated. Nothing ever threw them, so code catching them never matched. Use `MssqlCdcCaptureDisabledError` instead of `CdcNotEnabledError`, and `MssqlCdcRetentionOverrunError` instead of `CdcRetentionExceededError` or `WatermarkBelowMinLsnError`. The waker does not detect a stopped capture job, so `CdcCaptureJobStoppedError` has no replacement. They will be removed in the next major version.
  - **all, eventferry:** re-export the six `MssqlCdc*` error classes.

### Patch Changes

- Updated dependencies [a1b8b6e]
  - @eventferry/mssql-cdc-relay@2.1.0

## 3.3.6

### Patch Changes

- 3066032: Make eventferry findable on npm: every package description now says "transactional outbox", and the new unscoped `eventferry` package re-exports `@eventferry/all` so `npm i eventferry` works. Also fixes two export names in the `@eventferry/all` README that did not exist (`createListenNotifyWaker` → `PostgresNotifyWaker`, `MysqlPollingWaker` → `MysqlBinlogRelay`).
- Updated dependencies [3066032]
  - @eventferry/core@3.4.2
  - @eventferry/kafka@3.5.4
  - @eventferry/kafka-iam@0.2.5
  - @eventferry/mssql@1.2.3
  - @eventferry/mssql-cdc-relay@2.0.3
  - @eventferry/mysql@3.4.1
  - @eventferry/postgres@3.3.6
  - @eventferry/schema-registry@3.4.2

## 3.3.5

### Patch Changes

- Updated dependencies [4c601a3]
  - @eventferry/postgres@3.3.5
  - @eventferry/kafka@3.5.3
  - @eventferry/kafka-iam@0.2.4

## 3.3.4

### Patch Changes

- Updated dependencies [208abf6]
  - @eventferry/mysql@3.4.0

## 3.3.3

### Patch Changes

- Updated dependencies [f637125]
  - @eventferry/mysql@3.3.6

## 3.3.2

### Patch Changes

- Updated dependencies [6970756]
  - @eventferry/core@3.4.1
  - @eventferry/kafka@3.5.2
  - @eventferry/kafka-iam@0.2.3
  - @eventferry/schema-registry@3.4.1
  - @eventferry/postgres@3.3.4
  - @eventferry/mysql@3.3.5
  - @eventferry/mssql@1.2.2
  - @eventferry/mssql-cdc-relay@2.0.2

## 3.3.1

### Patch Changes

- Updated dependencies [4c9ff9e]
  - @eventferry/kafka@3.5.1
  - @eventferry/mysql@3.3.4
  - @eventferry/mssql@1.2.1
  - @eventferry/mssql-cdc-relay@2.0.1
  - @eventferry/postgres@3.3.3
  - @eventferry/kafka-iam@0.2.2

## 3.3.0

### Minor Changes

- cca1747: Two previously-deferred SQL Server features land in PR #41:

  **`MssqlServiceBrokerWaker` + `createServiceBrokerSetupSql`** in `@eventferry/mssql` — Service Broker-driven sub-second wake for the polling Relay. Opt-in (the core polling path is unchanged). Setup SQL is idempotent and refuses to run on Azure SQL Database (`EngineEdition = 5`) where Service Broker is unsupported per Microsoft Learn — the waker constructor auto-probes the engine at start and throws a clear error pointing operators to the polling fallback. The waker uses a DEDICATED `mssql.ConnectionPool` so the main pool never blocks on `WAITFOR (RECEIVE ...)`. The setup helper provisions the initiator + target queues, the activation-procedure-driven cleanup that prevents `sys.conversation_endpoints` from growing unbounded (Rusanu's leak fix), and the AFTER INSERT trigger that drops a wakeup per statement (not per row).

  **New package `@eventferry/mssql-cdc-relay`** at 0.1.0 — Change Data Capture-driven `Waker`. Reads `sys.fn_cdc_get_max_lsn()` on a small poll loop and wakes the core Relay when the LSN advances past the persisted watermark. Watermark is stored in a tiny table (`<schema>.<watermarkTable>`) keyed by `capture_instance`, holding the last-processed `BINARY(10)` LSN. `createCdcEnablementSql({ table, schema, captureInstance, watermarkSchema, watermarkTable })` emits the idempotent `EXEC sys.sp_cdc_enable_db` + `EXEC sys.sp_cdc_enable_table` + watermark table DDL. Failure modes surface as typed errors (`CdcNotEnabledError`, `CdcRetentionExceededError`, `WatermarkBelowMinLsnError`, `CdcCaptureJobStoppedError`) — the waker NEVER throws into the relay's claim loop. **Azure SQL Database is unsupported** (CDC requires SQL Server Agent, unavailable there); Azure SQL Managed Instance and on-prem SQL Server 2008+ work.

  **`@eventferry/all`** meta-package now installs and re-exports **every** `@eventferry/*` package — adding `@eventferry/mssql-cdc-relay` and `@eventferry/kafka-iam` alongside the prior set (core + postgres + mysql + mssql + kafka + schema-registry). Cross-adapter name collisions resolve via the existing `Mysql*` / `Mssql*` prefix convention. The optional native peers (`pg`, `mysql2`, `mssql`, `kafkajs` or `@confluentinc/kafka-javascript`, `@kafkajs/confluent-schema-registry`, `aws-msk-iam-sasl-signer-js`) remain optional — install only the ones for the engines and brokers you use.

  The Phase A design (3 lenses: correctness, concurrency, edge-cases) caught **45 bugs across 17+12+16** issues that were folded into the final implementation. The integration suite still uses the original 17 MSSQL tests from PR #41 — broker waker + CDC integration testing requires special container configuration (Service Broker enabled, SQL Server Agent running) and is tracked as a follow-up.

### Patch Changes

- Updated dependencies [cca1747]
  - @eventferry/mssql@1.2.0
  - @eventferry/mssql-cdc-relay@2.0.0

## 3.2.6

### Patch Changes

- Updated dependencies [51e5359]
  - @eventferry/mysql@3.3.3

## 3.2.5

### Patch Changes

- Updated dependencies [715523f]
- Updated dependencies [fb0549d]
- Updated dependencies [08d3384]
- Updated dependencies [90b69c6]
- Updated dependencies [ba81a78]
- Updated dependencies [0f328d2]
  - @eventferry/core@3.4.0
  - @eventferry/kafka@3.5.0
  - @eventferry/schema-registry@3.4.0
  - @eventferry/mysql@3.3.2
  - @eventferry/postgres@3.3.2

## 3.2.4

### Patch Changes

- Updated dependencies [3e0c5ee]
- Updated dependencies [ac7a964]
- Updated dependencies [4007a8e]
- Updated dependencies [d983d90]
  - @eventferry/kafka@3.4.0
  - @eventferry/schema-registry@3.3.0

## 3.2.3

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
  - @eventferry/postgres@3.3.1
  - @eventferry/mysql@3.3.1
  - @eventferry/kafka@3.3.1
  - @eventferry/schema-registry@3.2.3

## 3.2.2

### Patch Changes

- Updated dependencies [cdc20cf]
  - @eventferry/core@3.3.0
  - @eventferry/postgres@3.3.0
  - @eventferry/mysql@3.3.0
  - @eventferry/kafka@3.3.0
  - @eventferry/schema-registry@3.2.2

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
  - @eventferry/postgres@3.2.1
  - @eventferry/mysql@3.2.1
  - @eventferry/kafka@3.2.1
  - @eventferry/schema-registry@3.2.1

## 3.2.0

### Patch Changes

- Updated dependencies [0208275]
- Updated dependencies [ae64a98]
  - @eventferry/kafka@3.2.0
  - @eventferry/core@3.2.0
  - @eventferry/mysql@3.2.0
  - @eventferry/postgres@3.2.0
  - @eventferry/schema-registry@3.2.0

## 3.1.0

### Patch Changes

- Updated dependencies [da39b08]
- Updated dependencies [bbb1792]
  - @eventferry/core@3.1.0
  - @eventferry/kafka@3.1.0
  - @eventferry/mysql@3.1.0
  - @eventferry/postgres@3.1.0
  - @eventferry/schema-registry@3.1.0

## 3.0.0

### Patch Changes

- Updated dependencies [f0c7483]
  - @eventferry/core@3.0.0
  - @eventferry/kafka@3.0.0
  - @eventferry/mysql@3.0.0
  - @eventferry/postgres@3.0.0
  - @eventferry/schema-registry@3.0.0

## 2.0.0

### Patch Changes

- Updated dependencies [0085bb1]
  - @eventferry/mysql@2.0.0
  - @eventferry/core@2.0.0
  - @eventferry/kafka@2.0.0
  - @eventferry/postgres@2.0.0
  - @eventferry/schema-registry@2.0.0

## 1.0.4

### Patch Changes

- Updated dependencies [64d115d]
  - @eventferry/core@1.0.4
  - @eventferry/kafka@1.0.4
  - @eventferry/postgres@1.0.4
  - @eventferry/schema-registry@1.0.4

## 1.0.3

### Patch Changes

- Updated dependencies [aaca9a2]
  - @eventferry/core@1.0.3
  - @eventferry/kafka@1.0.3
  - @eventferry/postgres@1.0.3
  - @eventferry/schema-registry@1.0.3

## 1.0.2

### Patch Changes

- 89f1867: Declare `engines.node` (>=18) so npm shows the supported Node version and tooling can warn on unsupported runtimes.
- Updated dependencies [89f1867]
  - @eventferry/core@1.0.2
  - @eventferry/postgres@1.0.2
  - @eventferry/kafka@1.0.2
  - @eventferry/schema-registry@1.0.2

## 1.0.1

### Patch Changes

- docs: polish per-package READMEs (npm page content). No code changes.
- Updated dependencies
  - @eventferry/core@1.0.1
  - @eventferry/postgres@1.0.1
  - @eventferry/kafka@1.0.1
  - @eventferry/schema-registry@1.0.1

## 1.0.0

### Minor Changes

- 7168285: New meta-package `@eventferry/all`: installs and re-exports the whole toolkit
  (`@eventferry/core` + `@eventferry/postgres` + `@eventferry/kafka` +
  `@eventferry/schema-registry`) from a single entry point. `npm i @eventferry/all`
  and import everything (`Relay`, `PostgresStore`, `KafkaPublisher`,
  `SchemaRegistrySerializer`, `defineOutbox`, …) from `@eventferry/all`.

### Patch Changes

- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
- Updated dependencies [b06f8ec]
  - @eventferry/kafka@1.0.0
  - @eventferry/postgres@1.0.0
  - @eventferry/core@1.0.0
  - @eventferry/schema-registry@1.0.0
