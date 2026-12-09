---
title: "Troubleshooting the outbox relay and Kafka publisher"
description: "Troubleshooting the eventferry transactional outbox: growing depth, reclaimed rows, DLQ floods, producer fencing, connect failures and validation errors."
---

# Troubleshooting

Symptom → cause → fix, with the diagnostic SQL or log line to look for. Examples use Postgres syntax; adjust for MySQL and SQL Server.

---

## "Outbox depth keeps growing"

### Diagnose

```sql
SELECT
  status,
  count(*) AS n,
  min(created_at) AS oldest,
  max(created_at) AS newest
FROM outbox
GROUP BY status;
```

Status codes: `0=pending 1=processing 2=done 3=failed 4=dead`.

| Where the rows pile up | Cause |
|---|---|
| `status=0 (pending)` | Relay isn't claiming — relay process down, or DB connection pool exhausted. |
| `status=1 (processing)` | Relay claimed but not finishing — publisher hung, or `claimTimeoutMs` is shorter than a typical publish, so rows are reclaimed while the original relay is still publishing. |
| `status=3 (failed)` | Retries firing but not succeeding — broker auth broken, or a genuine outage with `next_retry_at` far in the future. |

### Fix

- **Pending pileup, no relay process** → restart the relay and find out why it died (check for out-of-memory kills and database connection drops).
- **Processing pileup with reclaim churn** → raise `claimTimeoutMs` above your slowest batch publish. The default is 60 s.
- **Failed pileup** → check the `dlq-error-class` and `dlq-reason` headers on records that already reached the DLQ topic. They tell you what is wrong upstream.

---

## "The same row keeps being reclaimed"

### Diagnose

```sql
SELECT id, attempts, claimed_at, next_retry_at, status
FROM outbox
WHERE id = <suspect-id>;
```

If `claimed_at` was stamped recently (say 30 s ago) and `claimTimeoutMs` is 60 s, the row should not be reclaimable. If it is being reclaimed anyway, the publish is **slower than `claimTimeoutMs`**: another relay picks the row up while the original is still trying, and the record is published twice. Consumers should dedupe on the `message-id` header.

### Fix

- Raise `claimTimeoutMs` well above your p99 batch publish time. The default (60 s) is too low when batches are large or the broker is slow.
- Reduce `batchSize` so each batch finishes faster.
- Time your batches (for example from `onBatchClaimed` to the last `onPublished`). If a batch takes 90 s, the timeout is too low, not the relay broken.

---

## "Steady DLQ flow with `KafkaJSConnectionError`"

### Diagnose

Look at the `dlq-reason` and `dlq-error-class` headers on the most recent DLQ records:

```ts
// In your DLQ consumer
console.log(m.headers["dlq-reason"]);
// e.g. "Connection error: ECONNREFUSED 10.0.5.12:9093"
```

### Fix

This is a network or broker availability issue, not a defect in the relay. The relay retried `maxAttempts` times, the broker was unreachable each time, and the row was routed to the DLQ.

- Check broker logs for the same window.
- Raise `retry.maxAttempts` (default 5) or `retry.maxMs` so a long broker restart doesn't exhaust the retry budget.
- Use `validateTopicsOnConnect` so a broker or topic problem fails at startup instead of per record.

---

## "Publish fails with `TopicAuthorizationException` after Terraform deploy"

### Diagnose

```
dlq-error-class: TopicAuthorizationException
dlq-reason: Not authorized to write to topic [orders.created]
```

### Fix

The IAM or ACL identity the relay runs as lacks write permission on the target topic. This is a broker-side permissions problem.

- (MSK IAM) Check the IAM policy allows `kafka-cluster:WriteData` on the topic ARN. See [AWS MSK IAM](/aws-msk-iam).
- (Confluent Cloud) Verify the API key's ACLs include `WRITE` on the topic.
- (Self-managed) Run `kafka-acls.sh --list --topic orders.created --principal User:CN=...`.

---

## "Producer fences in a loop"

### Diagnose

```ts
new KafkaPublisher({
  hooks: {
    onProducerFenced: (err) => log.warn("fenced", { err: err.message }),
  },
});
```

A steady non-zero fence rate usually means two producer instances share the same `transactionalId`. The broker fences the older producer when the newer one initialises, so two instances that keep restarting can fence each other repeatedly.

### Fix

Make `transactionalId` unique per instance:

```ts
new KafkaPublisher({
  transactional: true,
  transactionalId: () => `${process.env.POD_NAME}-${process.env.HOSTNAME}`,
});
```

Do not enable `autoRecoverFromFence: true` on a multi-instance setup: it can hide the collision. Leave it off (the default), let the fence surface, and rely on unique IDs. See [Transactions and EOS](/transactions-and-eos).

---

## "`publisher.connect()` fails or hangs"

### Diagnose

`connect()` opens the producer and, if `validateTopicsOnConnect` is set, checks the topics through an admin client. A failure or stall there usually means a hostname, TLS or SASL configuration problem.

Typical errors (exact text depends on the driver):
```
KafkaJSConnectionError: Connection error: getaddrinfo ENOTFOUND broker.bad-dns
KafkaJSConnectionError: Connection error: unable to verify the first certificate
KafkaJSSASLAuthenticationError: SASL PLAIN authentication failed: Invalid credentials
```

### Fix

Match the error to a config fix:

- `getaddrinfo ENOTFOUND` → wrong broker hostname. Check the bootstrap list.
- `unable to verify the first certificate` → broker cert isn't signed by a CA the trust store knows. Pass your CA via `ssl.ca`. See [Authentication and TLS](/authentication-and-tls).
- `Invalid credentials` → check SASL username/password. For OAUTHBEARER, check the token your provider returns.

---

## "MySQL binlog relay never wakes up on insert"

### Diagnose

```sql
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';
SHOW VARIABLES LIKE 'binlog_row_image';
SHOW GRANTS FOR CURRENT_USER();
```

Expected:
```
log_bin: ON
binlog_format: ROW
binlog_row_image: FULL
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO ...
```

### Fix

Anything not matching → fix the MySQL config or the user's grants, then restart the relay. `MysqlBinlogRelay` also needs the optional `@vlasky/zongji` peer installed. See [MySQL to Kafka](/mysql-binlog-to-kafka) for the full `[mysqld]` block.

---

## "`PostgresStreamingRelay` needs `wal_level=logical`"

### Diagnose

```sql
SHOW wal_level;
-- → "replica"  (wrong for the streaming relay)
-- → "logical"  (right)
```

### Fix

```sql
ALTER SYSTEM SET wal_level = logical;
-- Restart Postgres (wal_level change requires a restart, not just reload).
```

On managed Postgres (RDS, Cloud SQL), the equivalent knob is a parameter group / flag toggle + a database restart. Check your provider's docs.

If you can't change `wal_level`, use `PostgresNotifyWaker` instead: it wakes the polling relay via `LISTEN/NOTIFY` without any cluster configuration. See [PostgreSQL to Kafka](/postgres-to-kafka).

---

## "`OutboxValidationError` thrown but my schema looks right"

### Diagnose

```ts
try {
  await events.enqueue(client, "orders.created", { aggregateId, payload });
} catch (err) {
  if (err instanceof OutboxValidationError) {
    console.error(err.topic, JSON.stringify(err.issues, null, 2));
  }
}
```

`err.issues` is the Standard Schema issues array. Each issue has `message` and (usually) a `path` showing the field that failed.

### Fix

Common cases:

- Typo in `topic` — `"orders.created"` vs `"orders.create"`. The registry throws an `OutboxValidationError` with an `unknown topic` issue.
- An extra field on the payload that a strict schema (for example Zod `.strict()`) rejects.
- `bigint` in payload — JSON can't serialize bigint. Stringify it before enqueue, parse on consume.

---

## "I don't see my issue here"

[Open an issue](https://github.com/SametGoktepe/eventferry/issues) with:

- Package names and versions (for example `@eventferry/kafka`).
- Reproducer (minimal code + container setup if possible).
- The full error message and any relevant log lines.
- What you've already tried.

The [integration test suite](https://github.com/SametGoktepe/eventferry/tree/main/packages/integration) runs against real databases and brokers and shows working setups. If your configuration differs from what is tested there, start by comparing.
