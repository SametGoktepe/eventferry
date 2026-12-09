# eventferry

## 1.2.3

### Patch Changes

- a919240: The repository moved to the Eventferry organization. The package metadata now points to the new repository and docs site: `homepage` is https://eventferry.github.io/eventferry/, and `repository` and `bugs` point to https://github.com/Eventferry/eventferry. The previous docs address returns 404. The code is unchanged.
- Updated dependencies [a919240]
  - @eventferry/all@3.4.3

## 1.2.2

### Patch Changes

- @eventferry/all@3.4.2

## 1.2.1

### Patch Changes

- @eventferry/all@3.4.1

## 1.2.0

### Minor Changes

- a1b8b6e: Export the errors `MssqlCdcWaker` actually raises, so they can be matched with `instanceof`.

  - **mssql-cdc-relay:** the package root now exports `MssqlCdcRetentionOverrunError`, `MssqlCdcCaptureDisabledError`, `MssqlCdcWatermarkMissingError`, `MssqlCdcUnsupportedEngineError`, `MssqlCdcReadOnlyReplicaError` and `MssqlCdcStuckError`. Before this, the waker threw or passed these to `onError`, but none of them could be imported. Their `err.name` values are unchanged.
  - **mssql-cdc-relay:** `CdcRelayError`, `CdcNotEnabledError`, `CdcRetentionExceededError`, `WatermarkBelowMinLsnError` and `CdcCaptureJobStoppedError` are deprecated. Nothing ever threw them, so code catching them never matched. Use `MssqlCdcCaptureDisabledError` instead of `CdcNotEnabledError`, and `MssqlCdcRetentionOverrunError` instead of `CdcRetentionExceededError` or `WatermarkBelowMinLsnError`. The waker does not detect a stopped capture job, so `CdcCaptureJobStoppedError` has no replacement. They will be removed in the next major version.
  - **all, eventferry:** re-export the six `MssqlCdc*` error classes.

### Patch Changes

- Updated dependencies [a1b8b6e]
  - @eventferry/all@3.4.0

## 1.1.0

### Minor Changes

- 3066032: Make eventferry findable on npm: every package description now says "transactional outbox", and the new unscoped `eventferry` package re-exports `@eventferry/all` so `npm i eventferry` works. Also fixes two export names in the `@eventferry/all` README that did not exist (`createListenNotifyWaker` → `PostgresNotifyWaker`, `MysqlPollingWaker` → `MysqlBinlogRelay`).

### Patch Changes

- Updated dependencies [3066032]
  - @eventferry/all@3.3.6
