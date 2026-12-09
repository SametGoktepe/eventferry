---
title: "API reference: outbox store, relay and Kafka publisher"
description: API reference for the eventferry transactional outbox packages - public exports of core, Postgres, MySQL, SQL Server, Kafka, Schema Registry and MSK IAM.
---

# API reference

Public exports per package, plus the main interfaces. This is a typed-reference index; for narrative explanations, follow the links into the deeper pages.

The canonical source for exact signatures is each package's `dist/index.d.ts` (shipped in the npm tarball). Every package README also lists its full option set.

---

## `@eventferry/core`

```ts
import {
  // Orchestration
  Relay,
  type RelayOptions,
  type RelayHooks,
  type RetryConfig,
  type BackoffStrategy,                   // "fixed" | "linear" | "exponential"
  type DlqConfig,
  type Waker,
  computeBackoff,
  nextRetryAt,
  buildPublishable,

  // Type-safe events
  defineOutbox,
  type OutboxRegistry,
  type TopicDefinition,
  type EnqueueInput,
  type OutboxConsumer,
  type OutboxProducer,
  OutboxValidationError,

  // Types
  type OutboxRecord,
  type OutboxMessageInput,
  type OutboxStore,
  type Publisher,
  type PublishableMessage,
  type PublishResult,
  type PublishErrorKind,
  type Serializer,
  type OutboxStatus,
  type Logger,
  type Tracing,
  JsonSerializer,
  ConsoleLogger,
  NoopLogger,

  // Standard Schema interop
  type StandardSchemaV1,
} from "@eventferry/core";
```

| Surface | Page |
|---|---|
| `Relay` + retry / DLQ config | [Core Concepts](/transactional-outbox-nodejs), [Reliability and Error Handling](/reliability-and-error-handling), [Dead-Letter Queue](/dead-letter-queue) |
| `defineOutbox`, `OutboxValidationError` | [Type-Safe Events](/type-safe-events) |
| `PublishErrorKind` taxonomy | [Reliability and Error Handling](/reliability-and-error-handling) |

---

## `@eventferry/postgres`

```ts
import {
  PostgresStore,
  type PostgresStoreOptions,
  type PurgeDoneOptions,
  createMigrationSql,
  createNotifyTriggerSql,
  createPublicationSql,
  createRetentionIndexSql,

  PostgresStreamingRelay,
  type PostgresStreamingRelayOptions,

  PostgresNotifyWaker,
  type PostgresNotifyWakerOptions,
} from "@eventferry/postgres";
```

Page: [PostgreSQL to Kafka](/postgres-to-kafka)

---

## `@eventferry/mysql`

```ts
import {
  MysqlStore,
  type MysqlStoreOptions,
  type PurgeDoneOptions,
  createMigrationSql,
  createRetentionIndexSql,

  MysqlBinlogRelay,
  type MysqlBinlogRelayOptions,
} from "@eventferry/mysql";
```

Also exported: the structural types `MysqlPool`, `MysqlConnection`, `MysqlQueryable`, `BinlogReplicationConfig`, `BinlogPosition`, `BinlogStream`, `BinlogStreamHandlers` and `DecodedInsert`.

Page: [MySQL binlog to Kafka](/mysql-binlog-to-kafka)

---

## `@eventferry/mssql`

```ts
import {
  MssqlStore,
  type MssqlStoreOptions,
  type PurgeDoneOptions,
  createMigrationSql,
  createRetentionIndexSql,
  createServiceBrokerSetupSql,

  MssqlServiceBrokerWaker,
  type MssqlServiceBrokerWakerOptions,

  rowToRecord,
  type OutboxRow,
} from "@eventferry/mssql";
```

Page: [SQL Server to Kafka](/sql-server-cdc-to-kafka)

---

## `@eventferry/mssql-cdc-relay`

```ts
import {
  MssqlCdcWaker,
  type MssqlCdcWakerOptions,
  MssqlCdcRelay,
  createCdcEnablementSql,

  compareLsn,
  lsnToHex,
  lsnFromHex,
  ZERO_LSN,
  type Lsn,

  // errors the waker raises (2.1.0+)
  MssqlCdcRetentionOverrunError,
  MssqlCdcCaptureDisabledError,
  MssqlCdcWatermarkMissingError,
  MssqlCdcUnsupportedEngineError,
  MssqlCdcReadOnlyReplicaError,
  MssqlCdcStuckError,

  // deprecated: never thrown
  CdcRelayError,
  CdcNotEnabledError,
  CdcRetentionExceededError,
  WatermarkBelowMinLsnError,
  CdcCaptureJobStoppedError,
} from "@eventferry/mssql-cdc-relay";
```

Page: [SQL Server to Kafka](/sql-server-cdc-to-kafka)

---

## `@eventferry/kafka`

```ts
import {
  // Publisher
  KafkaPublisher,
  type KafkaPublisherOptions,
  type DriverKind,                         // "kafkajs" | "confluent"

  // Connection config
  type KafkaConnectionConfig,
  type TlsConfig,
  type SaslConfig,
  type SaslPasswordConfig,
  type SaslOauthbearerConfig,
  type OauthBearerToken,

  // Producer behavior
  type ProducerBehaviorConfig,
  type KafkaJsPartitionerChoice,           // "default" | "legacy" | "java-compatible"
  type LibrdkafkaStats,

  // Hooks + tracing
  type KafkaPublisherHooks,
  type KafkaTracer,
  type SpanLike,
  type SpanAttributeValue,
  NoopKafkaTracer,

  // Admin
  type KafkaAdmin,
  type KafkaDriverAdmin,
  type TopicCreateSpec,
  type TopicMetadata,
  type PartitionMetadata,
  type PartitionGrowSpec,

  // Health
  type HealthStatus,

  // Driver layer (advanced)
  KafkaJsDriver,
  ConfluentDriver,
  type KafkaDriver,
  buildConfluentClientConfig,
  classifyKafkajsError,
  classifyConfluentError,
} from "@eventferry/kafka";
```

Subpath:

```ts
import {
  decode,
  decodeHeaders,
  extractTraceContext,
  type IncomingKafkaMessage,
  type IncomingHeaders,
  type DecodedHeaders,
  type DecodedMessage,
  type DecodeOptions,
  type Decoder,
  type TraceContext,
} from "@eventferry/kafka/consume";
```

| Surface | Page |
|---|---|
| `KafkaPublisher` configuration | [Kafka Publisher](/kafka-publisher) |
| `TlsConfig`, `SaslConfig` | [Authentication and TLS](/authentication-and-tls) |
| `ProducerBehaviorConfig` knobs | [Kafka Publisher](/kafka-publisher) |
| `KafkaPublisherHooks`, `KafkaTracer` | [Observability](/observability) |
| `KafkaAdmin`, `TopicCreateSpec`, etc. | [Admin Operations](/admin-operations) |
| `HealthStatus` | [Observability](/observability) |
| `decode`, `extractTraceContext` | [Consuming Events](/consuming-events) |
| `classifyKafkajsError`, `classifyConfluentError` | [Reliability and Error Handling](/reliability-and-error-handling) |

---

## `@eventferry/schema-registry`

```ts
import {
  SchemaRegistrySerializer,
  type SchemaRegistrySerializerOptions,
  type SchemaSpec,
  type SchemaType,                         // "AVRO" | "PROTOBUF" | "JSON"
  type SubjectNameStrategy,                // "TopicNameStrategy" | "RecordNameStrategy" | "TopicRecordNameStrategy"
  type SchemaRegistryAuth,
  type SchemaRegistryClient,
} from "@eventferry/schema-registry";
```

Page: [Schema Registry](/schema-registry)

---

## `@eventferry/kafka-iam`

```ts
import {
  createMskIamSasl,
  type MskIamSaslOptions,
  type MskIamSigner,
} from "@eventferry/kafka-iam";
```

Page: [AWS MSK IAM](/aws-msk-iam)

---

## `@eventferry/all`

Re-exports everything from `core`, `postgres`, `kafka` and `schema-registry` flat, plus prefixed exports from `mysql`, `mssql`, `mssql-cdc-relay` and `kafka-iam`. MySQL and SQL Server names that would collide with the flat Postgres ones are renamed:

| Package | Original | Name in `@eventferry/all` |
|---|---|---|
| `@eventferry/mysql` | `createMigrationSql` | `createMysqlMigrationSql` |
| `@eventferry/mysql` | `createRetentionIndexSql` | `createMysqlRetentionIndexSql` |
| `@eventferry/mysql` | `PurgeDoneOptions`, `DecodedInsert` | `MysqlPurgeDoneOptions`, `MysqlDecodedInsert` |
| `@eventferry/mssql` | `createMigrationSql` | `createMssqlMigrationSql` |
| `@eventferry/mssql` | `createRetentionIndexSql` | `createMssqlRetentionIndexSql` |
| `@eventferry/mssql` | `rowToRecord`, `OutboxRow` | `mssqlRowToRecord`, `MssqlOutboxRow` |
| `@eventferry/mssql` | `PurgeDoneOptions` | `MssqlPurgeDoneOptions` |

```ts
import {
  Relay,
  PostgresStore,
  MysqlStore,
  MssqlStore,
  KafkaPublisher,
  SchemaRegistrySerializer,
  createMskIamSasl,
  defineOutbox,
  // ...everything from the inner packages
} from "@eventferry/all";
```

Everything else (for example `MysqlStore`, `MssqlStore`, `createServiceBrokerSetupSql`, `MssqlCdcWaker`) keeps its original name.

Page: [eventferry packages](/packages)

---

## Method index by interface

### `OutboxStore`

The contract the `Relay` needs from a database adapter (from `@eventferry/core`):

```ts
interface OutboxStore {
  claimBatch(batchSize: number): Promise<OutboxRecord[]>;
  markDone(recordIds: string[]): Promise<void>;
  markFailed(
    recordId: string,
    nextRetryAt: Date | null,
    status: "failed" | "dead",
  ): Promise<void>;
  requeue?(recordId: string, retryAt: Date): Promise<void>;   // optional
  init?(): Promise<void>;
  close?(): Promise<void>;
}
```

`enqueue` and `purgeDone` are not part of this interface; each built-in store provides them:

```ts
store.enqueue(tx, message: OutboxMessageInput & { traceId?: string }): Promise<string>;
store.purgeDone(opts: { olderThanMs: number; batchSize?: number; maxRows?: number }): Promise<number>;
```

`tx` is your open transaction handle. `batchSize` defaults to 1000 rows per delete.

### `Publisher`

```ts
interface Publisher {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  publish(messages: PublishableMessage[]): Promise<PublishResult[]>;
  publishToDlq?(message: PublishableMessage, error: Error): Promise<void>;
}
```

`KafkaPublisher` implements it and additionally exposes a `transactional` getter, `admin()`, `ensureTopics()` and `healthCheck()`.

### `KafkaDriver`

```ts
interface KafkaDriver {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  sendBatch(messages: PublishableMessage[]): Promise<PublishResult[]>;
  readonly transactional: boolean;
  admin?(): Promise<KafkaDriverAdmin>;
}
```

### `KafkaAdmin`

```ts
interface KafkaAdmin {
  listTopics(): Promise<string[]>;
  describeTopics(topics: string[]): Promise<TopicMetadata[]>;
  createTopics(specs: TopicCreateSpec[]): Promise<void>;
  createPartitions(specs: PartitionGrowSpec[]): Promise<void>;
  close(): Promise<void>;
}
```

### `KafkaTracer`

```ts
interface KafkaTracer {
  startPublishSpan(name: string, attributes: Record<string, SpanAttributeValue>): SpanLike;
  inject?(span: SpanLike, headers: Record<string, string>): void;
}
```

### `Serializer`

```ts
interface Serializer {
  readonly contentType: string;
  serialize(record: OutboxRecord): Buffer | Promise<Buffer>;
}
```

---

## `PublishErrorKind` reference

```ts
type PublishErrorKind =
  | "retriable"      // transient — retry per backoff
  | "fatal"          // skip retry, DLQ immediately
  | "poison"         // record-level rejection, DLQ immediately
  | "backpressure"   // requeue without attempts++
  | "quota"          // retry with quotaMultiplier × backoff
  | "fenced";        // producer epoch fenced, DLQ immediately
```

Full mapping table → [Reliability and Error Handling](/reliability-and-error-handling).

---

## `HealthStatus`

```ts
interface HealthStatus {
  ok: boolean;
  latencyMs: number;
  timestamp: number;
  error?: Error;
}
```

`publisher.healthCheck({ timeoutMs })` returns this. See [Observability](/observability).
