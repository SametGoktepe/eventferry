---
title: "Outbox table migrations and upgrades"
description: How to create, rename and extend the eventferry outbox table, re-run the idempotent migration SQL, and upgrade @eventferry packages with independent SemVer.
---

# Migrations and upgrades

This page covers schema migrations for the outbox table, how to upgrade `@eventferry/*` packages, and the changeset workflow used to ship releases.

eventferry packages are versioned **independently** with SemVer: a minor release of `@eventferry/kafka` does not force a bump of `@eventferry/postgres`. Each package ships a `CHANGELOG.md` in its npm tarball, so you can read what changed before upgrading.

---

## Outbox table migrations

### Initial install

```ts
import { createMigrationSql } from "@eventferry/postgres";  // or @eventferry/mysql, @eventferry/mssql

await pool.query(createMigrationSql("outbox"));
```

`createMigrationSql(table)` returns the DDL for the table and its indexes as a single string. Run it once per environment through your existing migration tool (Prisma, Drizzle, Kysely, plain `pg`, and so on). eventferry never runs migrations itself. SQL Server runs the string as a batch (`pool.request().batch(...)`); see [`@eventferry/mssql`](https://github.com/SametGoktepe/eventferry/tree/main/packages/mssql) for its schema and native JSON options.

### Re-running the migration

The generated SQL is idempotent (`IF NOT EXISTS` / `OR REPLACE` guards), so it is safe to run again on an existing table.

- **PostgreSQL:** besides creating missing objects, `createMigrationSql` carries an upgrade path for tables created by earlier releases: it adds the `claimed_at` column if it is missing and drops the old `idx_<table>_due` index in favour of the current `idx_<table>_ready` and `idx_<table>_agg_order` indexes.
- **MySQL / MariaDB:** `createMigrationSql` only creates a table that does not exist yet. It does not alter an existing table, so if a release adds a column or index, read that package's changelog for the `ALTER` statements to run.

To upgrade an existing schema, check the `CHANGELOG.md` of the adapter package for the version range you are crossing. Do not assume a schema change is needed: many releases are code-only.

### Optional SQL helpers

These are separate from the main migration so you only apply what you use:

| Helper | Package | Purpose |
|---|---|---|
| `createRetentionIndexSql(table)` | postgres, mysql, mssql | Index on `processed_at` that speeds up `purgeDone` on high-volume tables. |
| `createNotifyTriggerSql(table, channel)` | postgres | Trigger that fires `NOTIFY` on insert, for `PostgresNotifyWaker`. |
| `createPublicationSql(table, publication)` | postgres | Publication for the WAL streaming relay. |

### Adding your own columns

The columns eventferry needs are fixed by the package. If you want extra columns for your own bookkeeping (for example `tenant_id`), add them in a separate migration **after** the eventferry one, and make them nullable or give them a default, because eventferry's own `INSERT` does not set them:

```sql
ALTER TABLE outbox ADD COLUMN tenant_id TEXT;
CREATE INDEX idx_outbox_tenant ON outbox (tenant_id) WHERE status IN (0, 3);
```

The store reads and writes a fixed list of columns, so extra columns are ignored: they do not appear on the `OutboxRecord` your hooks receive. To correlate with them, use fields eventferry does carry (`aggregateId`, `headers`, the payload).

### Rename the table

Pick whatever name fits. `createMigrationSql` accepts any valid identifier and derives the index names from it:

```ts
await pool.query(createMigrationSql("event_outbox_v2"));

const store = new PostgresStore({ pool, table: "event_outbox_v2" });
```

Use this for multi-domain shards (`outbox_orders`, `outbox_users`); each table gets its own store and relay.

---

## Version upgrade rules

### Same major: additive

Within a major version (for example `@eventferry/kafka` 3.4 to 3.5), the public API is additive. New options default to the previous behaviour and existing options keep their meaning.

```bash
npm i @eventferry/kafka@latest
```

No code change should be required. Read the `CHANGELOG.md` for new options worth enabling.

### Crossing a major: read the release notes

A major bump signals a breaking change, such as a renamed option, a changed default or a removed deprecated path. The changelog for that release spells out the migration step.

### Cross-package compatibility

The adapters (`@eventferry/postgres`, `@eventferry/mysql`, `@eventferry/mssql`, `@eventferry/kafka`, `@eventferry/schema-registry`) depend on `@eventferry/core` as a regular dependency, and `@eventferry/kafka-iam` depends on `@eventferry/kafka`. Your package manager installs the version each one declares. If you see two copies of `@eventferry/core` in your tree, align the versions with `npm dedupe` or your package manager's equivalent, so that the `Relay` and the store you pass to it agree on the same interfaces.

Peer dependencies are the drivers and optional libraries you bring yourself: `pg`, `mysql2`, `mssql`, `kafkajs` or `@confluentinc/kafka-javascript`, and the optional `pg-logical-replication` and `@vlasky/zongji`. See [Packages](/packages) for the full list.

### Switching relay mode on a live outbox

Moving between polling and a streaming relay is an operational change rather than a schema change. A replication slot (Postgres) or a binlog reader (MySQL) only sees commits made after it starts, so already-`pending` rows must be drained with one polling pass. The steps are on [PostgreSQL to Kafka](/postgres-to-kafka) and [MySQL binlog to Kafka](/mysql-binlog-to-kafka#position-persistence-and-restarts).

---

## Changeset workflow (contributor reference)

eventferry uses [Changesets](https://github.com/changesets/changesets) for releases. If you contribute a PR that changes a published package:

```bash
# Inside the repo:
pnpm changeset
# interactive prompt: which packages, which bump kind, what changed
```

This writes a markdown file under `.changeset/`. The release workflow on `main` then:

1. Sees the changeset and opens or updates a `Version Packages` PR, which bumps versions and writes each package's `CHANGELOG.md`.
2. On merging that PR, runs `pnpm changeset publish`, which publishes the packages to npm using OIDC trusted publishing with build provenance (no long-lived npm token).

Versions are independent: a changeset for `@eventferry/kafka` bumps that package and the packages that depend on it, not the whole repo. `@eventferry/all` is a meta-package that re-exports the inner packages, so it moves when they do.

---

## Downgrade

Possible, but rarely needed. Redeploy the older package version and leave the schema as it is. Do not drop columns to "undo" a migration: `ALTER TABLE ... DROP COLUMN` takes locks on Postgres and rewrites the table on MySQL, and an older release simply ignores columns it does not know about. The exception is a release that required new columns or indexes: check its changelog before downgrading past it.

---

## What's next

- **Production rollout checklist** → [Operations Guide](/operations-guide)
- **Specific upgrade incident recipes** → [Troubleshooting](/troubleshooting)
- **Roadmap items that may affect future migrations** → [Roadmap](/roadmap)
