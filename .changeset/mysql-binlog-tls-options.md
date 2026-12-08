---
"@eventferry/mysql": minor
---

`MysqlBinlogRelay`: add `ssl` and `allowPublicKeyRetrieval` to `BinlogReplicationConfig`, both forwarded to the binlog connections. Since mysql2 3.23.1, a MySQL 8 `caching_sha2_password` user on plain TCP fails to connect with "...needs the server's RSA public key..." whenever the server's auth cache is cold. Connect over TLS with `ssl` (recommended), or opt in with `allowPublicKeyRetrieval: true` on a trusted network. Defaults are unchanged: no TLS, no key retrieval.
