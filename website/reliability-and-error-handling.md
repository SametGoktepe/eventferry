---
title: "Retries, backoff and Kafka error handling"
description: "How eventferry retries failed Kafka publishes with exponential backoff and jitter, and how errorKind decides between retry, requeue and dead-letter."
---

# Retries, backoff and Kafka error handling

How eventferry classifies publish failures and reacts to each kind. The `errorKind` taxonomy lets the relay tell a transient blip from a poison record from a fenced producer: failures that look alike on the wire but want very different responses.

---

## The `errorKind` union

Every failed `PublishResult` can carry an `errorKind`:

```ts
type PublishErrorKind =
  | "retriable" // default for unclassified errors
  | "fatal" // no retry: DLQ + dead
  | "poison" // record-level rejection: DLQ + dead
  | "backpressure" // requeue WITHOUT counting an attempt
  | "quota" // retry with a longer backoff
  | "fenced"; // producer epoch fenced: DLQ + dead (after the publisher's own recovery, if enabled)
```

The relay reads `errorKind` to decide between retry, requeue and dead-letter. If the publisher does not classify an error, or a custom publisher leaves `errorKind` unset, the relay treats it as `"retriable"`. The bias is deliberate: at worst you retry an error that should have been skipped.

---

## Per-kind reaction

| Kind | Counts as an attempt | Delay before retry | Goes to the DLQ |
| --- | :--: | --- | --- |
| `retriable` | yes | normal backoff | after `maxAttempts` |
| `quota` | yes | normal backoff times `quotaMultiplier` (default 5) | after `maxAttempts` |
| `backpressure` | **no** | `backpressureDelayMs` (default 1000) | never (requeued indefinitely) |
| `fatal` | yes (terminal) | none | immediately |
| `poison` | yes (terminal) | none | immediately |
| `fenced` | yes (terminal) | none | immediately |

"DLQ" here means: a copy is published to `dlq.topic` if one is configured, and the row becomes `dead` either way. See [Dead-letter queues](/dead-letter-queue).

### `retriable`

Transient: network blips, leader election, `REQUEST_TIMED_OUT`, not-enough-replicas, broker or coordinator unavailable. The relay increments `attempts`, schedules `next_retry_at` from the backoff policy, and dead-letters the row once `maxAttempts` is reached.

### `fatal`

The producer or its credentials are broken, so retrying cannot help: topic or cluster authorization failures, SASL authentication failures, unsupported protocol versions. The relay skips the backoff entirely and goes straight to the DLQ and `dead`.

### `poison`

The record itself is rejectable: oversized messages (`MESSAGE_TOO_LARGE`), corrupt or invalid records, unsupported compression, invalid topic name. Same handling as `fatal`. A record that the configured serializer refuses to encode is also treated as `poison`. When a batch fails on several poison records, the publisher re-sends them one by one so that only the genuinely bad record is dead-lettered.

### `backpressure`

The producer's own outbound buffer is full (librdkafka `ERR__QUEUE_FULL`). This is a "slow down" signal, not a record-level failure, so burning a retry attempt would be unfair. The relay calls the store's `requeue` instead of `markFailed`:

- status becomes `failed`
- `claimed_at` is cleared, so the claim-timeout reaper does not race it
- `attempts` is **unchanged**
- `next_retry_at` becomes `now + backpressureDelayMs`

If a custom store does not implement `requeue`, the relay falls back to `markFailed`, which does increment `attempts`.

### `quota`

The broker is throttling the producer (`THROTTLING_QUOTA_EXCEEDED`). Retrying at the normal pace would make it worse, so the computed backoff is multiplied by `quotaMultiplier` (default 5). The resulting delay is capped at `maxMs * 10`. Quota failures do count as attempts.

### `fenced`

The broker fenced the producer epoch (`PRODUCER_FENCED`, `INVALID_PRODUCER_EPOCH` and related). It is split out of `fatal` because some fences are transient (broker restart, partition recovery). With `autoRecoverFromFence: true` on `KafkaPublisher`, the publisher reconnects and re-sends the batch once before giving up. A `fenced` result that still reaches the relay is terminal, handled exactly like `fatal`. See [Transactions and EOS](/transactions-and-eos).

---

## Configuring retries

Pass a partial `retry` object to the `Relay`; omitted fields keep their defaults.

```ts
new Relay({
  store,
  publisher,
  retry: {
    maxAttempts: 5, // default
    strategy: "exponential", // default: "fixed" | "linear" | "exponential"
    baseMs: 200, // default
    maxMs: 30_000, // default: cap on the computed delay
    jitter: true, // default
    backpressureDelayMs: 1_000, // default
    quotaMultiplier: 5, // default
  },
});
```

| Option | Default | Notes |
| --- | --- | --- |
| `maxAttempts` | `5` | Total publish attempts including the first: one try, four retries, then dead. |
| `strategy` | `"exponential"` | `fixed` always waits `baseMs`; `linear` waits `baseMs * attempt`; `exponential` waits `baseMs * 2^(attempt-1)`. |
| `baseMs` | `200` | Base delay for the strategy. |
| `maxMs` | `30000` | Upper bound on the computed delay. Also the delay before a record is retried after a failed DLQ publish. |
| `jitter` | `true` | Full jitter: the actual delay is a random value between 0 and the computed delay. Decorrelates concurrent relays. |
| `backpressureDelayMs` | `1000` | Fixed delay for `errorKind: "backpressure"`. |
| `quotaMultiplier` | `5` | Multiplier on the computed backoff for `errorKind: "quota"`. |

### Backoff arithmetic

With the defaults, the delay after the n-th failed attempt is at most:

```
attempt 1 fails -> up to 200 ms
attempt 2 fails -> up to 400 ms
attempt 3 fails -> up to 800 ms
attempt 4 fails -> up to 1.6 s
attempt 5 fails -> maxAttempts reached: dead (+ DLQ)
```

Each delay is then randomized by jitter, so the real wait is somewhere between zero and those bounds. The defaults suit short blips. For a broker rolling restart or a long maintenance window, raise `baseMs`, `maxMs` and `maxAttempts` so the budget outlasts the outage; otherwise rows reach the DLQ while the broker is simply down.

> [!NOTE]
> Retries block the aggregate. A `failed` row holds back later rows of the same aggregate until it succeeds or becomes `dead`, which is what keeps per-aggregate ordering intact. See [Delivery guarantees](/delivery-guarantees).

---

## How errors are classified

`KafkaPublisher` classifies errors inside its two drivers: one maps `kafkajs` errors (by error name, protocol `type` and `code`), the other maps `@confluentinc/kafka-javascript` / librdkafka error codes. The tables live in `packages/kafka/src/kafkajs-classifier.ts` and `packages/kafka/src/confluent-classifier.ts` in the [repository](https://github.com/SametGoktepe/eventferry/tree/main/packages/kafka). Unknown errors fall back to `retriable`.

A custom `Publisher` sets `errorKind` on its `PublishResult` directly. Leaving it unset means `retriable`, which is the safe default; opt into other kinds only for errors you have classified.

---

## End-to-end failure flow

```
Publish attempt fails
        |
        v
   errorKind
        |
        |-- retriable / quota ---> markFailed: attempts + 1, next_retry_at scheduled
        |                          (dead + DLQ once attempts reach maxAttempts)
        |
        |-- backpressure --------> requeue: attempts unchanged, retry after backpressureDelayMs
        |
        '-- fatal / poison / fenced -> DLQ copy (if configured), then status dead
```

If the DLQ publish itself fails, the row is not dropped: it goes back to `failed` and is retried after `maxMs`.

---

## What's next

- [Dead-letter queues](/dead-letter-queue): headers, configuration, triage and replay
- [Transactions and EOS](/transactions-and-eos): producer fencing in depth
- [Kafka publisher](/kafka-publisher): producer tuning
- [Observability](/observability): hooks for failure and DLQ metrics
