---
"@eventferry/mssql": patch
"@eventferry/mssql-cdc-relay": patch
---

Fix the ESM builds under plain Node. `mssql` is CommonJS, so `import * as mssql` gave a namespace without `Request`, `ConnectionPool` or the type helpers, and `MssqlStore.enqueue` threw `mssql.Request is not a constructor` (likewise `MssqlCdcWaker` and `MssqlServiceBrokerWaker`). Both packages now use the default import, which works in the ESM and CJS builds. CommonJS consumers were not affected.
