---
title: Roadmap
description: "eventferry roadmap: PostgreSQL, MySQL/MariaDB and SQL Server outbox adapters ship today, MongoDB is next, then CockroachDB, SQLite, Oracle and DynamoDB."
---

# Roadmap

What's shipped, what's planned, and what's explicitly out of scope. This page is a summary. The full plan, with per-database design notes and the Kafka adapter phases, lives in [ROADMAP.md](https://github.com/SametGoktepe/eventferry/blob/main/ROADMAP.md) in the repository.

---

## Databases

The relay in `@eventferry/core` never talks to a database directly. It talks to a small `OutboxStore` contract, so every new database is a new `@eventferry/<db>` adapter.

| Database            | Package                | Status                                   |
| ------------------- | ---------------------- | ---------------------------------------- |
| PostgreSQL          | `@eventferry/postgres` | Shipped. See [Postgres to Kafka](/postgres-to-kafka). |
| MySQL / MariaDB     | `@eventferry/mysql`    | Shipped. See [MySQL Binlog to Kafka](/mysql-binlog-to-kafka). |
| SQL Server          | `@eventferry/mssql`    | Shipped. See [SQL Server CDC to Kafka](/sql-server-cdc-to-kafka). |
| MongoDB             | `@eventferry/mongodb`  | Next                                     |
| CockroachDB         | `@eventferry/cockroach`| Later                                    |
| SQLite / libSQL     | `@eventferry/sqlite`   | Later                                    |
| Oracle              | `@eventferry/oracle`   | Later, prioritized by demand             |
| DynamoDB            | `@eventferry/dynamodb` | Exploratory                              |

Cassandra and ScyllaDB are marked not recommended: without multi-partition ACID transactions the dual-write guarantee cannot be honored cleanly.

Every adapter, shipped or planned, must pass one shared conformance test suite, so behavior stays identical across databases: transactional enqueue, no double-claim under concurrent relays, per-aggregate ordering, the crash-recovery reaper, the retry to dead-letter lifecycle, and `purgeDone` retention.

---

## Shipped

The current capability matrix:

| Surface | Status |
|---|---|
| Postgres, MySQL / MariaDB and SQL Server stores with concurrency-safe claims (`SKIP LOCKED` on Postgres and MySQL, `READPAST` on SQL Server) | ✅ |
| Polling relay, Postgres `LISTEN/NOTIFY` waker, Postgres streaming relay, MySQL binlog relay | ✅ |
| SQL Server wake-ups via Service Broker (`@eventferry/mssql`) or CDC (`@eventferry/mssql-cdc-relay`) | ✅ |
| Idempotent + transactional Kafka producer | ✅ |
| `kafkajs` + `@confluentinc/kafka-javascript` drivers | ✅ |
| mTLS, SASL/PLAIN, SCRAM, OAUTHBEARER | ✅ |
| AWS MSK IAM helper (`@eventferry/kafka-iam`) | ✅ |
| Producer tuning passthrough (`lingerMs`, `batchSize`, …) | ✅ |
| OpenTelemetry tracing hook + W3C propagation | ✅ |
| Lifecycle hooks (`onConnect`, `onPublish`, `onError`, …) | ✅ |
| Error classification (`PublishErrorKind` taxonomy) | ✅ |
| Explicit per-message partition override | ✅ |
| DLQ enrichment + routing | ✅ |
| Backpressure + quota multiplier | ✅ |
| Schema Registry serializer (Avro / Protobuf / JSON) | ✅ |
| Subject naming strategies (Topic / Record / TopicRecord) | ✅ |
| Schema Registry basic + bearer auth | ✅ |
| Avro key serialization | ✅ |
| `autoRegister: false` for production registries | ✅ |
| Admin operations (`publisher.admin()`, `ensureTopics`) | ✅ |
| `validateTopicsOnConnect` startup check | ✅ |
| `publisher.healthCheck()` reachability probe | ✅ |
| `decode` + `extractTraceContext` consumer helpers | ✅ |
| `defineOutbox(registry)` typed events both sides | ✅ |
| Power-user escape hatches (`rawProducerConfig`, `customPartitioner`, …) | ✅ |
| Compression level (`compressionLevel`) | ✅ |
| librdkafka stats hook (`onStats`) | ✅ |
| Producer-fenced restart + `onProducerFenced` hook | ✅ |
| Concurrent fence-recovery dedup | ✅ |
| TLS CA pinning + SNI documentation | ✅ |

---

## Planned

Targeted for upcoming releases. Each item is a single-PR-sized addition unless flagged otherwise.

### Reliability

- [ ] **`onMessageRetried` hook**: fires per per-record retry attempt. Currently only `onFailed(record, err, willRetry)` fires once at failure; observability stacks want a per-retry counter.
- [ ] **Configurable per-topic retry policy**: `retry: { perTopic: { "orders.created": { maxAttempts: 10 } } }`. Today `retry` is global.
- [ ] **Coherence check at construction**: warn when `deliveryTimeoutMs` is larger than the relay's claim timeout, which risks a reaper double-publish.

### Schema / contracts

- [ ] **Compatibility mode probe**: at `connect()`, verify each configured topic's compatibility mode against the registry and warn if `NONE`. Catches "no schema enforcement" misconfigurations early.
- [ ] **Reference schema support**: pass-through to upstream for Protobuf nested types, with documented examples.

### Observability

- [ ] **OpenTelemetry messaging metrics**: separate from spans, the OTel `messaging.client.published.messages` counter. Waiting for the OTel SDK to stabilize the API.
- [ ] **Prometheus metrics helper**: a small optional package (`@eventferry/kafka-metrics`) that registers the standard signals as `prom-client` gauges and counters.

### Admin

- [ ] **`describeAcls` probe at startup**: optional. Verify the configured principal can `Write` on each known topic. Catches silent SASL auth that fails per-record.

---

## Out of scope (explicit)

These will not ship from eventferry. They're either out of the publisher-focused scope, or well-served by existing tools.

| Surface | Why out |
|---|---|
| Kafka Streams runtime | Different problem domain entirely. |
| Kafka Connect runtime | Different operational model. Connect is the right tool for many-to-many CDC; eventferry is for app-emitted domain events. |
| ksqlDB integration | Stream processing is downstream of publishing. |
| Consumer group management | eventferry is publisher-only by design. |
| JMX metrics exporter | The Node ecosystem uses Prometheus / OTel; eventferry ships hooks and you wire your stack. |
| Built-in scheduler for `purgeDone` | Use cron / a sidecar / a Kubernetes CronJob. eventferry does not run a scheduler inside the publisher's process. |

---

## Demand-gated (open an issue with your use case)

These get built when someone needs them and is willing to pilot:

- **SASL/GSSAPI (Kerberos)**: enterprise on-prem only. librdkafka supports it natively, so the work is exposing the right config on the `confluent` driver.
- **Apicurio Registry adapter**: a separate package (`@eventferry/schema-registry-apicurio`) that conforms to the same `Serializer` interface.
- **AWS Glue Schema Registry**: a different wire format, in a separate package (`@eventferry/schema-registry-aws`).
- **MirrorMaker / DR-aware failover**: multi-cluster bootstrap and topic-rename handling.
- **NATS / RabbitMQ / Pulsar publishers**: same shape as `KafkaPublisher`. NATS would come first, based on community signal.
- **DELEGATION_TOKEN auth**: niche, big-platform-only.

---

## How to influence the roadmap

- **Open an issue** with your use case and what you've already tried. Concrete user stories move items up the queue.
- **Submit a PR** for additions. For anything non-trivial, open an issue first so the design can be agreed before you write code.

Issues and PRs go to [github.com/SametGoktepe/eventferry](https://github.com/SametGoktepe/eventferry/issues).

---

## Versioning policy

| Bump | Trigger |
|---|---|
| **Patch** | Bug fix, docs, internal refactor. No public API change. |
| **Minor** | Additive public API. New option with a backward-compatible default. |
| **Major** | Renamed / removed public API, changed default, dropped Node major. Rare. |

Packages are versioned independently, so a major bump in one package does not force majors elsewhere. See [Migrations and Upgrades](/migrations-and-upgrades) for the schema-diff policy across versions.

---

## What's next

- **Operational rollout** → [Operations Guide](/operations-guide)
- **Migration path between versions** → [Migrations and Upgrades](/migrations-and-upgrades)
- **Symptom-driven help** → [Troubleshooting](/troubleshooting)
- **FAQ** → [FAQ](/faq)
