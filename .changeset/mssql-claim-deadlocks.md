---
"@eventferry/mssql": patch
---

Fix SQL Server deadlocks (error 1205) when several relays share one outbox table. Before this, concurrent relays regularly had `claimBatch` or `markDone` chosen as the deadlock victim. A failed `markDone` left a published row in `processing`, and the reaper later published it again.

- `claimBatch` now updates its claim CTE directly. The join back to the table read rows with `UPDLOCK` but without `READPAST`, so two claimers waited on each other's rows.
- `markDone` now seeks the acked ids (`FORCESEEK`) instead of scanning the table, so it no longer waits on rows that a concurrent `claimBatch` holds.

The shared conformance kit in `@eventferry/integration` found both deadlocks, and it now runs eight concurrent relays against SQL Server 2022.
