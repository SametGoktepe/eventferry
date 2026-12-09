---
"@eventferry/mssql-cdc-relay": minor
"@eventferry/all": minor
"eventferry": minor
---

Export the errors `MssqlCdcWaker` actually raises, so they can be matched with `instanceof`.

- **mssql-cdc-relay:** the package root now exports `MssqlCdcRetentionOverrunError`, `MssqlCdcCaptureDisabledError`, `MssqlCdcWatermarkMissingError`, `MssqlCdcUnsupportedEngineError`, `MssqlCdcReadOnlyReplicaError` and `MssqlCdcStuckError`. Before this, the waker threw or passed these to `onError`, but none of them could be imported. Their `err.name` values are unchanged.
- **mssql-cdc-relay:** `CdcRelayError`, `CdcNotEnabledError`, `CdcRetentionExceededError`, `WatermarkBelowMinLsnError` and `CdcCaptureJobStoppedError` are deprecated. Nothing ever threw them, so code catching them never matched. Use `MssqlCdcCaptureDisabledError` instead of `CdcNotEnabledError`, and `MssqlCdcRetentionOverrunError` instead of `CdcRetentionExceededError` or `WatermarkBelowMinLsnError`. The waker does not detect a stopped capture job, so `CdcCaptureJobStoppedError` has no replacement. They will be removed in the next major version.
- **all, eventferry:** re-export the six `MssqlCdc*` error classes.
