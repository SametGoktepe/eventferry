# @eventferry/nestjs

## 0.1.2

### Patch Changes

- a919240: The repository moved to the Eventferry organization. The package metadata now points to the new repository and docs site: `homepage` is https://eventferry.github.io/eventferry/, and `repository` and `bugs` point to https://github.com/Eventferry/eventferry. The previous docs address returns 404. The code is unchanged.
- Updated dependencies [a919240]
  - @eventferry/core@3.4.3

## 0.1.1

### Patch Changes

- 3ad3e1d: Drop the unused `@nestjs/core` peer dependency. The module only imports `@nestjs/common`; every Nest app already installs `@nestjs/core`, so nothing changes for users. This also republishes the package from CI with npm provenance.

## 0.1.0

### Minor Changes

- b28747f: New package `@eventferry/nestjs`: a NestJS module for the transactional outbox.

  - `EventferryModule.forRoot()` / `forRootAsync()` wire a store (`PostgresStore`, `MysqlStore` or `MssqlStore`), a typed registry and a `Relay` with a publisher such as `KafkaPublisher`. The module is global.
  - `OutboxService<Registry, Tx>` is injectable. It gives a typed, validated `enqueue` that runs inside your own DB transaction, plus `validate` and `decode` for consumers.
  - The relay starts on `onApplicationBootstrap`. It drains its in-flight batch on `beforeApplicationShutdown`, before any module's `onApplicationShutdown` closes a DB pool.

### Patch Changes

- Updated dependencies [3066032]
  - @eventferry/core@3.4.2
