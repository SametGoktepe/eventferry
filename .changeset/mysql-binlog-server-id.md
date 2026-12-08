---
"@eventferry/mysql": patch
---

`MysqlBinlogRelay` now honours `binlog.serverId` (and the pid-derived default). It was passed to the zongji constructor, which hands it to mysql2 as an ignored connection option, so every reader registered as replica server-id 1 and two readers on one MySQL server disconnected each other. It is now passed to `zongji.start()`, where zongji reads it.
