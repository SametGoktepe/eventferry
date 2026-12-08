---
layout: home
title: "eventferry: transactional outbox for Node.js and TypeScript"
titleTemplate: false
description: "eventferry is a transactional outbox library for Node.js and TypeScript. It relays events from PostgreSQL, MySQL or SQL Server to Kafka or Redpanda."

hero:
  name: eventferry
  text: Transactional outbox for Node.js & TypeScript
  tagline: Write your data and your events in one database transaction. eventferry ferries the events to Kafka or Redpanda, at least once, in per-aggregate order, with retries and dead-lettering.
  image:
    src: /logo.svg
    alt: eventferry logo
  actions:
    - theme: brand
      text: Get started
      link: /getting-started
    - theme: alt
      text: How the outbox works
      link: /transactional-outbox-nodejs
    - theme: alt
      text: View on GitHub
      link: https://github.com/SametGoktepe/eventferry

features:
  - title: Atomic
    details: Your data and its event commit together, or not at all. No lost events, no phantom events.
  - title: Three databases, one contract
    details: PostgreSQL, MySQL / MariaDB and SQL Server all implement the same OutboxStore interface.
    link: /packages
    linkText: Packages
  - title: Strict per-aggregate ordering
    details: Events for the same entity are published in order, even with many relays and retries.
    link: /delivery-guarantees
    linkText: Delivery guarantees
  - title: Retries and dead-lettering
    details: Fixed, linear or exponential backoff with jitter, a typed errorKind taxonomy, and dead-letter routing for poison messages.
    link: /dead-letter-queue
    linkText: Dead-letter queues
  - title: Low-latency modes
    details: Postgres LISTEN/NOTIFY and WAL streaming, MySQL binlog streaming, SQL Server Service Broker and CDC wakers.
    link: /postgres-to-kafka
    linkText: PostgreSQL to Kafka
  - title: Zero-dependency core
    details: Database drivers and Kafka clients (kafkajs or @confluentinc/kafka-javascript) are peer dependencies you already have.
    link: /kafka-publisher
    linkText: Kafka publisher
---

## What is eventferry?

eventferry implements the [transactional outbox pattern](/transactional-outbox-nodejs) so you don't have to hand-roll it.

Publishing to Kafka straight from your request handler has a gap. If the process crashes between `COMMIT` and `producer.send()`, the event is lost. If you publish first and the transaction rolls back, you've announced something that never happened. This is the **dual-write problem**.

With eventferry you write the event into an **outbox table in the same transaction** as your business data. A background **relay** then claims those rows and publishes them to the broker. The database is the source of truth: an event exists if and only if its transaction committed.

```bash
# PostgreSQL
npm i @eventferry/core @eventferry/postgres @eventferry/kafka pg kafkajs

# MySQL / MariaDB
npm i @eventferry/core @eventferry/mysql @eventferry/kafka mysql2 kafkajs

# SQL Server (on-prem, Azure SQL Database or Managed Instance)
npm i @eventferry/core @eventferry/mssql @eventferry/kafka mssql kafkajs
```

## Pick your path

- **New to the pattern?** Start with [Transactional outbox in Node.js](/transactional-outbox-nodejs), then [Getting started](/getting-started).
- **PostgreSQL:** [PostgreSQL to Kafka without Debezium](/postgres-to-kafka): polling, `LISTEN/NOTIFY` and WAL streaming.
- **MySQL / MariaDB:** [MySQL binlog to Kafka in Node.js](/mysql-binlog-to-kafka).
- **SQL Server / Azure SQL:** [SQL Server CDC to Kafka in Node.js](/sql-server-cdc-to-kafka).
- **Comparing options?** [eventferry vs Debezium vs other outbox libraries](/eventferry-vs-debezium).

eventferry is MIT-licensed. Source, issues and releases are on [GitHub](https://github.com/SametGoktepe/eventferry); packages are published under the [`@eventferry`](https://www.npmjs.com/search?q=%40eventferry) scope on npm.
