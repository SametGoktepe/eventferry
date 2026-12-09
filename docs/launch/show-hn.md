# Show HN draft

Not posted. Read [HN's Show HN guidelines](https://news.ycombinator.com/showhn.html) once more before submitting. The parts that matter here:

- Show HN is for something people can try. Link the GitHub repo (it has a Docker example that runs in a couple of minutes), not the docs landing page.
- The project must be your own work and you must be around to answer questions. Post when you have the next few hours free.
- Don't ask anyone to upvote or comment.
- Version announcements ("X 3.4 is out") don't qualify; this is the first Show HN for the project, so it does.

## Title

Pick one (HN titles are capped at 80 characters; both fit):

```
Show HN: Eventferry – Transactional outbox for Node.js and Kafka, no Debezium
```

```
Show HN: Eventferry – Postgres/MySQL/SQL Server to Kafka outbox for Node.js
```

## URL

```
https://github.com/SametGoktepe/eventferry
```

## First comment

Post this as a comment right after submitting. Fill the one placeholder or delete that sentence.

> Hi HN. eventferry is a transactional outbox library for Node.js / TypeScript. You insert the event into an outbox table in the same transaction as your business write, and a relay publishes it to Kafka or Redpanda. It works with PostgreSQL, MySQL / MariaDB and SQL Server. MIT licensed.
>
> Why I built it: [PLACEHOLDER: one or two sentences in your own words on what pushed you to write it, e.g. the service and the bug you hit]. The usual answer to "outbox + Kafka" is Debezium, which is a good tool but runs on Kafka Connect, a JVM service to deploy and operate. I wanted the pattern as an npm dependency instead.
>
> Some design decisions people may want to poke at:
>
> - Claims use `FOR UPDATE SKIP LOCKED` (`READPAST` on SQL Server), so you can run any number of relays against one table.
> - Ordering is per aggregate: a row is only claimable if no earlier row for the same `aggregateId` is pending, in flight or failed. So one order's events stay in sequence across relays and retries, and different orders still publish in parallel. Dead-lettered rows stop blocking, so one poison message doesn't stall its aggregate forever.
> - Crash recovery is a visibility timeout inside the claim query: a row stuck in `processing` past `claimTimeoutMs` is claimable again. The cutoff is computed on the database server, so app clock skew doesn't matter.
> - Publish failures are classified into an `errorKind` (`retriable`, `fatal`, `poison`, `backpressure`, `quota`, `fenced`) that drives retry vs. DLQ vs. back-off, instead of matching error strings.
> - For lower latency there's a Postgres `LISTEN/NOTIFY` waker, Postgres WAL streaming, MySQL binlog streaming, and SQL Server Service Broker / CDC wakers.
>
> What it doesn't do, so nobody has to ask:
>
> - Delivery is at-least-once end to end. The idempotent producer removes duplicates from producer retries and an opt-in transactional producer makes each batch atomic on the broker, but a crash between the broker ack and marking the row done still republishes it. Consumers dedupe on the `message-id` header.
> - The streaming relays (WAL, binlog) give up strict per-aggregate order when a retried failure lands after later rows of the same aggregate. The polling relay, with or without a waker, keeps it.
> - The MySQL binlog relay doesn't persist its position yet, so after a restart you drain older pending rows with one polling pass.
> - It's a publisher, not a consumer framework, and Kafka-protocol only. MongoDB is on the roadmap, not shipped.
>
> To try it: `examples/postgres-kafka` in the repo runs Postgres + Redpanda in Docker (`docker compose up -d --wait && npm install && npm start`). Docs: https://sametgoktepe.github.io/eventferry/
>
> It's early: few users so far, and I'd value criticism of the ordering and recovery design most. Happy to answer questions.

## Prepared answers

Likely questions, with answers taken from the docs. Paraphrase rather than paste.

**"Why not just use Debezium?"** If you already run Kafka Connect, or need CDC from tables you don't own, use Debezium. eventferry is for a Node.js service that owns both the write and the event and doesn't want a JVM service for it. Details: https://sametgoktepe.github.io/eventferry/eventferry-vs-debezium

**"How is this different from pg-boss / BullMQ?"** Those are job queues. They don't publish to Kafka, and a BullMQ job written to Redis isn't part of your SQL transaction, so it reintroduces the dual write.

**"Why not Kafka transactions?"** Your database write isn't part of the Kafka transaction, so you still need an outbox.

**"How does it compare to pg-transactional-outbox?"** See `comparison-pg-transactional-outbox.md` in this folder. Short version: that library is Postgres-only, broker-agnostic (you write the publisher), and also implements the inbox pattern; eventferry is Kafka-only, covers three databases, and ships the Kafka publisher, DLQ and Schema Registry support.

**"Is it production-ready?"** Say what's true: unit tests, plus an integration suite on every PR against real PostgreSQL, MySQL, MariaDB, SQL Server and Redpanda containers, including adversarial suites for the Postgres and MySQL stores. [PLACEHOLDER: add any production use only if it is real and you can talk about it; otherwise say it's early.]

**"Benchmarks?"** There are none published. Don't quote numbers you haven't measured. [PLACEHOLDER: if you run one before launch, link the method and the hardware.]
