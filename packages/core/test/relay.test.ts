import { describe, expect, it } from "vitest";
import { Relay } from "../src/relay.js";
import { NoopLogger } from "../src/serializer.js";
import type {
  OutboxRecord,
  OutboxStore,
  PublishErrorKind,
  PublishResult,
  PublishableMessage,
  Publisher,
  Serializer,
  Waker,
} from "../src/types.js";

function makeRecord(over: Partial<OutboxRecord> = {}): OutboxRecord {
  return {
    id: "1",
    messageId: "m1",
    topic: "t",
    aggregateType: "order",
    aggregateId: "a1",
    key: null,
    payload: { hello: "world" },
    headers: {},
    traceId: null,
    status: "pending",
    attempts: 0,
    nextRetryAt: null,
    createdAt: new Date(),
    processedAt: null,
    ...over,
  };
}

class FakeStore implements OutboxStore {
  done: string[] = [];
  failed: { id: string; retryAt: Date | null; status: string }[] = [];
  private queue: OutboxRecord[];

  constructor(records: OutboxRecord[]) {
    this.queue = [...records];
  }

  /** Add records after construction (to test wake-driven claiming). */
  add(...records: OutboxRecord[]): void {
    this.queue.push(...records);
  }
  async claimBatch(n: number): Promise<OutboxRecord[]> {
    return this.queue.splice(0, n);
  }
  async markDone(ids: string[]): Promise<void> {
    this.done.push(...ids);
  }
  async markFailed(
    id: string,
    retryAt: Date | null,
    status: "failed" | "dead",
  ): Promise<void> {
    this.failed.push({ id, retryAt, status });
  }

  requeueCalls: { id: string; retryAt: Date }[] = [];
  async requeue(id: string, retryAt: Date): Promise<void> {
    this.requeueCalls.push({ id, retryAt });
  }
}

class FakePublisher implements Publisher {
  published: PublishableMessage[] = [];
  dlq: PublishableMessage[] = [];
  connects = 0;
  disconnects = 0;
  constructor(
    private readonly failIds: Set<string> = new Set(),
    private readonly errorKindById: Map<string, PublishErrorKind> = new Map(),
  ) {}

  async connect(): Promise<void> {
    this.connects++;
  }
  async disconnect(): Promise<void> {
    this.disconnects++;
  }
  async publish(messages: PublishableMessage[]): Promise<PublishResult[]> {
    return messages.map((m) => {
      if (this.failIds.has(m.recordId)) {
        const errorKind = this.errorKindById.get(m.recordId);
        return {
          recordId: m.recordId,
          ok: false,
          error: new Error("boom"),
          ...(errorKind ? { errorKind } : {}),
        };
      }
      this.published.push(m);
      return { recordId: m.recordId, ok: true };
    });
  }
  async publishToDlq(message: PublishableMessage): Promise<void> {
    this.dlq.push(message);
  }
}

describe("Relay.tick", () => {
  it("publishes a claimed batch and marks done", async () => {
    const store = new FakeStore([makeRecord({ id: "1" }), makeRecord({ id: "2" })]);
    const pub = new FakePublisher();
    const relay = new Relay({ store, publisher: pub, logger: new NoopLogger() });

    const processed = await relay.tick();

    expect(processed).toBe(2);
    expect(pub.published).toHaveLength(2);
    expect(store.done.sort()).toEqual(["1", "2"]);
  });

  it("uses aggregateId as default partition key", async () => {
    const store = new FakeStore([makeRecord({ id: "1", aggregateId: "agg-9" })]);
    const pub = new FakePublisher();
    const relay = new Relay({ store, publisher: pub, logger: new NoopLogger() });

    await relay.tick();

    expect(pub.published[0]?.key).toBe("agg-9");
  });

  it("schedules retry on failure while attempts remain", async () => {
    const store = new FakeStore([makeRecord({ id: "1", attempts: 0 })]);
    const pub = new FakePublisher(new Set(["1"]));
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: { maxAttempts: 3, baseMs: 10, maxMs: 100, strategy: "fixed" },
    });

    await relay.tick();

    expect(store.done).toHaveLength(0);
    expect(store.failed).toHaveLength(1);
    expect(store.failed[0]?.status).toBe("failed");
    expect(store.failed[0]?.retryAt).toBeInstanceOf(Date);
  });

  it("routes to DLQ and marks dead when attempts exhausted", async () => {
    const store = new FakeStore([makeRecord({ id: "1", attempts: 4 })]);
    const pub = new FakePublisher(new Set(["1"]));
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: { maxAttempts: 5, baseMs: 10, maxMs: 100, strategy: "fixed" },
      dlq: { topic: "t.dlq" },
    });

    await relay.tick();

    expect(store.failed[0]?.status).toBe("dead");
    expect(store.failed[0]?.retryAt).toBeNull();
    expect(pub.dlq).toHaveLength(1);
    expect(pub.dlq[0]?.topic).toBe("t.dlq");
    // The original destination is preserved as a header for triage.
    expect(pub.dlq[0]?.headers["original-topic"]).toBe("t");
  });

  it("fatal errorKind short-circuits retries straight to DLQ + dead", async () => {
    // First attempt out of 5 allowed — under normal classification this would
    // schedule a retry. Fatal classification must skip all retries.
    const store = new FakeStore([makeRecord({ id: "1", attempts: 0 })]);
    const pub = new FakePublisher(
      new Set(["1"]),
      new Map([["1", "fatal"]]),
    );
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: { maxAttempts: 5, baseMs: 10, maxMs: 100, strategy: "fixed" },
      dlq: { topic: "t.dlq" },
    });

    await relay.tick();

    expect(store.failed).toHaveLength(1);
    expect(store.failed[0]?.status).toBe("dead");
    expect(store.failed[0]?.retryAt).toBeNull();
    expect(pub.dlq).toHaveLength(1);
  });

  it("poison errorKind short-circuits retries straight to DLQ + dead", async () => {
    const store = new FakeStore([makeRecord({ id: "1", attempts: 0 })]);
    const pub = new FakePublisher(
      new Set(["1"]),
      new Map([["1", "poison"]]),
    );
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: { maxAttempts: 5, baseMs: 10, maxMs: 100, strategy: "fixed" },
      dlq: { topic: "t.dlq" },
    });

    await relay.tick();

    expect(store.failed[0]?.status).toBe("dead");
    expect(pub.dlq).toHaveLength(1);
  });

  it("retriable errorKind preserves existing retry behavior", async () => {
    const store = new FakeStore([makeRecord({ id: "1", attempts: 0 })]);
    const pub = new FakePublisher(
      new Set(["1"]),
      new Map([["1", "retriable"]]),
    );
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: { maxAttempts: 5, baseMs: 10, maxMs: 100, strategy: "fixed" },
    });

    await relay.tick();

    expect(store.failed[0]?.status).toBe("failed");
    expect(store.failed[0]?.retryAt).toBeInstanceOf(Date);
  });

  it("backpressure re-queues via store.requeue without bumping attempts", async () => {
    const store = new FakeStore([makeRecord({ id: "bp", attempts: 0 })]);
    const pub = new FakePublisher(
      new Set(["bp"]),
      new Map<string, "backpressure">([["bp", "backpressure"]]),
    );
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: {
        maxAttempts: 5,
        baseMs: 10,
        maxMs: 100,
        strategy: "fixed",
        backpressureDelayMs: 750,
      },
    });

    await relay.tick();

    // No markFailed (would bump attempts); used the requeue path instead.
    expect(store.failed).toHaveLength(0);
    expect(store.requeueCalls).toHaveLength(1);
    expect(store.requeueCalls[0]?.id).toBe("bp");
    // retryAt within ~50ms of the configured backpressureDelayMs from now.
    const now = Date.now();
    const at = store.requeueCalls[0]!.retryAt.getTime();
    expect(at - now).toBeGreaterThanOrEqual(700);
    expect(at - now).toBeLessThanOrEqual(900);
  });

  it("backpressure falls back to markFailed when store has no requeue method", async () => {
    const store = new FakeStore([makeRecord({ id: "bp", attempts: 0 })]);
    // Strip the optional method so we exercise the fallback branch.
    (store as unknown as { requeue?: unknown }).requeue = undefined;
    const pub = new FakePublisher(
      new Set(["bp"]),
      new Map<string, "backpressure">([["bp", "backpressure"]]),
    );
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: {
        maxAttempts: 5,
        baseMs: 10,
        maxMs: 100,
        strategy: "fixed",
        backpressureDelayMs: 500,
      },
    });

    await relay.tick();

    expect(store.failed).toHaveLength(1);
    expect(store.failed[0]?.status).toBe("failed");
    expect(store.failed[0]?.retryAt).toBeInstanceOf(Date);
  });

  it("quota stretches the backoff by the configured multiplier and counts as an attempt", async () => {
    const store = new FakeStore([makeRecord({ id: "qt", attempts: 0 })]);
    const pub = new FakePublisher(
      new Set(["qt"]),
      new Map<string, "quota">([["qt", "quota"]]),
    );
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: {
        maxAttempts: 5,
        baseMs: 100,
        maxMs: 100, // fixed base of 100ms
        strategy: "fixed",
        jitter: false, // make the delay deterministic
        quotaMultiplier: 10,
      },
    });

    await relay.tick();

    // Quota → counted as attempt, scheduled retry via markFailed with longer delay.
    expect(store.failed).toHaveLength(1);
    expect(store.failed[0]?.status).toBe("failed");
    const now = Date.now();
    const at = store.failed[0]!.retryAt!.getTime();
    // 100ms base × 10 multiplier = 1000ms; allow ±200ms wiggle for scheduling.
    expect(at - now).toBeGreaterThanOrEqual(800);
    expect(at - now).toBeLessThanOrEqual(1200);
  });

  it("DLQ enrichment: includes attempts, error-class, original aggregate + message id, original topic", async () => {
    const store = new FakeStore([makeRecord({ id: "x", attempts: 4, aggregateId: "a-99", messageId: "m-77" })]);
    const pub = new FakePublisher(new Set(["x"]));
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: { maxAttempts: 5, baseMs: 10, maxMs: 100, strategy: "fixed" },
      dlq: { topic: "t.dlq" },
    });

    await relay.tick();

    expect(pub.dlq).toHaveLength(1);
    const headers = pub.dlq[0]!.headers;
    expect(headers["original-topic"]).toBe("t");
    expect(headers["dlq-attempts"]).toBe("5");
    expect(headers["dlq-original-aggregate-id"]).toBe("a-99");
    expect(headers["dlq-original-message-id"]).toBe("m-77");
    // No stack trace by default
    expect(headers["dlq-error-stack"]).toBeUndefined();
  });

  it("DLQ enrichment: includes truncated stack when opt-in is on", async () => {
    const store = new FakeStore([makeRecord({ id: "x", attempts: 4 })]);
    const pub = new FakePublisher(new Set(["x"]));
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: { maxAttempts: 5, baseMs: 10, maxMs: 100, strategy: "fixed" },
      dlq: {
        topic: "t.dlq",
        includeStackTraces: true,
        maxStackBytes: 200,
      },
    });

    await relay.tick();

    const headers = pub.dlq[0]!.headers;
    expect(headers["dlq-error-stack"]).toBeDefined();
    expect(Buffer.byteLength(headers["dlq-error-stack"]!, "utf8"))
      .toBeLessThanOrEqual(200);
  });

  it("undefined errorKind retains pre-classification behavior (backward compat)", async () => {
    // No errorKind on the result — older publisher implementations.
    const store = new FakeStore([makeRecord({ id: "1", attempts: 0 })]);
    const pub = new FakePublisher(new Set(["1"]));
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      retry: { maxAttempts: 5, baseMs: 10, maxMs: 100, strategy: "fixed" },
    });

    await relay.tick();

    expect(store.failed[0]?.status).toBe("failed");
    expect(store.failed[0]?.retryAt).toBeInstanceOf(Date);
  });

  it("handles partial batch failure", async () => {
    const store = new FakeStore([
      makeRecord({ id: "1" }),
      makeRecord({ id: "2" }),
      makeRecord({ id: "3" }),
    ]);
    const pub = new FakePublisher(new Set(["2"]));
    const relay = new Relay({ store, publisher: pub, logger: new NoopLogger() });

    await relay.tick();

    expect(store.done.sort()).toEqual(["1", "3"]);
    expect(store.failed).toHaveLength(1);
    expect(store.failed[0]?.id).toBe("2");
  });

  it("returns 0 when nothing to claim", async () => {
    const store = new FakeStore([]);
    const pub = new FakePublisher();
    const relay = new Relay({ store, publisher: pub, logger: new NoopLogger() });
    expect(await relay.tick()).toBe(0);
  });
});

describe("Relay lifecycle", () => {
  const flush = () => new Promise((r) => setTimeout(r, 30));

  it("connects, drains the backlog, then disconnects on stop", async () => {
    const store = new FakeStore([makeRecord({ id: "1" }), makeRecord({ id: "2" })]);
    const pub = new FakePublisher();
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      pollIntervalMs: 5,
    });

    await relay.start();
    expect(pub.connects).toBe(1);
    await flush();
    await relay.stop();

    expect(store.done.sort()).toEqual(["1", "2"]);
    expect(pub.published).toHaveLength(2);
    expect(pub.disconnects).toBe(1);
  });

  it("start is idempotent and stop on an unstarted relay is a no-op", async () => {
    const store = new FakeStore([]);
    const pub = new FakePublisher();
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      pollIntervalMs: 5,
    });

    await relay.stop(); // not running yet
    expect(pub.disconnects).toBe(0);

    await relay.start();
    await relay.start(); // second call ignored
    expect(pub.connects).toBe(1);

    await relay.stop();
    expect(pub.disconnects).toBe(1);
  });

  it("survives a loop error, reports it via onError, and keeps draining", async () => {
    let calls = 0;
    const good = makeRecord({ id: "1" });
    const errors: Error[] = [];
    const store: OutboxStore = {
      async claimBatch() {
        calls++;
        if (calls === 1) throw new Error("transient db blip");
        if (calls === 2) return [good];
        return [];
      },
      async markDone() {},
      async markFailed() {},
    };
    const pub = new FakePublisher();
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      pollIntervalMs: 5,
      hooks: { onError: (e) => errors.push(e) },
    });

    await relay.start();
    await flush();
    await relay.stop();

    expect(errors.map((e) => e.message)).toContain("transient db blip");
    expect(pub.published.map((m) => m.recordId)).toContain("1");
  });
});

class FakeWaker implements Waker {
  onWake?: () => void;
  starts = 0;
  stops = 0;
  async start(onWake: () => void): Promise<void> {
    this.onWake = onWake;
    this.starts++;
  }
  async stop(): Promise<void> {
    this.stops++;
  }
  fire(): void {
    this.onWake?.();
  }
}

describe("Relay waker", () => {
  const flush = () => new Promise((r) => setTimeout(r, 30));

  it("claims promptly on a wake signal instead of waiting for the poll", async () => {
    const store = new FakeStore([]); // starts empty -> relay goes idle
    const pub = new FakePublisher();
    const waker = new FakeWaker();
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      pollIntervalMs: 60_000, // would never fire within the test on its own
      waker,
    });

    await relay.start();
    expect(waker.starts).toBe(1);
    await flush(); // let it drain the initial empty claim and park on the wait

    // New work arrives; a wake should pull it through well before pollIntervalMs.
    store.add(makeRecord({ id: "w1" }));
    waker.fire();
    await flush();

    expect(store.done).toEqual(["w1"]);
    expect(pub.published.map((m) => m.recordId)).toEqual(["w1"]);

    await relay.stop();
    expect(waker.stops).toBe(1);
  });

  it("stops promptly even with a huge poll interval (wait is interruptible)", async () => {
    const store = new FakeStore([]);
    const pub = new FakePublisher();
    const waker = new FakeWaker();
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      pollIntervalMs: 60_000,
      waker,
    });

    await relay.start();
    await flush();
    // If stop() did not interrupt the 60s wait, this would hang the test.
    await relay.stop();
    expect(waker.stops).toBe(1);
  });

  it("does not lose a wake that arrives during processing", async () => {
    const store = new FakeStore([makeRecord({ id: "a" })]);
    const pub = new FakePublisher();
    const waker = new FakeWaker();
    const relay = new Relay({
      store,
      publisher: pub,
      logger: new NoopLogger(),
      pollIntervalMs: 60_000,
      waker,
    });

    await relay.start();
    // Queue more work and fire immediately; the signal must not be dropped even
    // if it races the in-flight cycle.
    store.add(makeRecord({ id: "b" }));
    waker.fire();
    await flush();

    expect(store.done.sort()).toEqual(["a", "b"]);
    await relay.stop();
  });
});

describe("Relay failure isolation", () => {
  const quiet = new NoopLogger();
  const flush = () => new Promise((r) => setTimeout(r, 30));

  class PickySerializer implements Serializer {
    readonly contentType = "application/x-picky";
    constructor(private readonly badIds: Set<string>) {}
    serialize(record: OutboxRecord): Buffer {
      if (this.badIds.has(record.id)) throw new Error("schema rejected");
      return Buffer.from("ok");
    }
  }

  class DlqDownPublisher extends FakePublisher {
    override async publishToDlq(): Promise<void> {
      throw new Error("dlq down");
    }
  }

  class MarkFailedDownStore extends FakeStore {
    override async markFailed(): Promise<void> {
      throw new Error("db down");
    }
  }

  it("dead-letters a record that fails to serialize without blocking its batch", async () => {
    const store = new FakeStore([
      makeRecord({ id: "1" }),
      makeRecord({ id: "2" }),
      makeRecord({ id: "3" }),
    ]);
    const pub = new FakePublisher();
    const relay = new Relay({
      store,
      publisher: pub,
      logger: quiet,
      serializer: new PickySerializer(new Set(["2"])),
      dlq: { topic: "dlq" },
    });

    expect(await relay.tick()).toBe(3);

    expect(pub.published.map((m) => m.recordId)).toEqual(["1", "3"]);
    expect(store.done.sort()).toEqual(["1", "3"]);
    expect(store.failed).toEqual([{ id: "2", retryAt: null, status: "dead" }]);
    // The DLQ copy falls back to the raw JSON payload so triage keeps the data.
    expect(pub.dlq).toHaveLength(1);
    expect(pub.dlq[0]!.headers["content-type"]).toBe("application/json");
    expect(JSON.parse(pub.dlq[0]!.value.toString())).toEqual({ hello: "world" });
  });

  it("does not call publish when every record in the batch failed to serialize", async () => {
    const store = new FakeStore([makeRecord({ id: "1" })]);
    let publishCalls = 0;
    class CountingPublisher extends FakePublisher {
      override async publish(m: PublishableMessage[]): Promise<PublishResult[]> {
        publishCalls++;
        return super.publish(m);
      }
    }
    const relay = new Relay({
      store,
      publisher: new CountingPublisher(),
      logger: quiet,
      serializer: new PickySerializer(new Set(["1"])),
    });

    await relay.tick();

    expect(publishCalls).toBe(0);
    expect(store.failed).toEqual([{ id: "1", retryAt: null, status: "dead" }]);
  });

  it("throwing hooks do not skip markDone or failure bookkeeping", async () => {
    const store = new FakeStore([
      makeRecord({ id: "1" }),
      makeRecord({ id: "2", attempts: 4 }), // last attempt → dead
    ]);
    const pub = new FakePublisher(new Set(["2"]));
    const boom = () => {
      throw new Error("hook broke");
    };
    const relay = new Relay({
      store,
      publisher: pub,
      logger: quiet,
      hooks: {
        onBatchClaimed: boom,
        onPublished: boom,
        onFailed: boom,
        onDead: boom,
      },
    });

    await expect(relay.tick()).resolves.toBe(2);

    expect(store.done).toEqual(["1"]);
    expect(store.failed).toEqual([{ id: "2", retryAt: null, status: "dead" }]);
  });

  it("marks successes done before failure bookkeeping that may throw", async () => {
    const store = new MarkFailedDownStore([
      makeRecord({ id: "1" }),
      makeRecord({ id: "2" }),
    ]);
    const pub = new FakePublisher(new Set(["2"]));
    const relay = new Relay({ store, publisher: pub, logger: quiet });

    await expect(relay.tick()).rejects.toThrow("db down");

    expect(store.done).toEqual(["1"]);
  });

  it("keeps a terminal record retryable when the DLQ publish fails", async () => {
    const store = new FakeStore([makeRecord({ id: "1" })]);
    const pub = new DlqDownPublisher(new Set(["1"]), new Map([["1", "poison"]]));
    const dead: string[] = [];
    const relay = new Relay({
      store,
      publisher: pub,
      logger: quiet,
      dlq: { topic: "dlq" },
      hooks: { onDead: (r) => dead.push(r.id) },
    });
    const before = Date.now();

    await relay.tick();

    expect(dead).toEqual([]);
    expect(store.failed).toHaveLength(1);
    expect(store.failed[0]!.status).toBe("failed");
    expect(store.failed[0]!.retryAt!.getTime()).toBeGreaterThan(before);
  });

  it("treats fenced as terminal like fatal instead of burning the retry budget", async () => {
    const store = new FakeStore([makeRecord({ id: "1", attempts: 0 })]);
    const pub = new FakePublisher(new Set(["1"]), new Map([["1", "fenced"]]));
    const relay = new Relay({
      store,
      publisher: pub,
      logger: quiet,
      dlq: { topic: "dlq" },
    });

    await relay.tick();

    expect(store.failed).toEqual([{ id: "1", retryAt: null, status: "dead" }]);
    expect(pub.dlq).toHaveLength(1);
  });

  it("a failed start() tears down what started and can be retried", async () => {
    const pub = new FakePublisher();
    let wakerStarts = 0;
    let wakerStops = 0;
    const waker: Waker = {
      async start() {
        wakerStarts++;
        if (wakerStarts === 1) throw new Error("listen failed");
      },
      async stop() {
        wakerStops++;
      },
    };
    const relay = new Relay({
      store: new FakeStore([]),
      publisher: pub,
      logger: quiet,
      pollIntervalMs: 5,
      waker,
    });

    await expect(relay.start()).rejects.toThrow("listen failed");
    expect(pub.disconnects).toBe(1);
    expect(wakerStops).toBe(1); // a half-started waker must not leak its connection

    await relay.start();
    expect(pub.connects).toBe(2);
    await relay.stop();
    expect(pub.disconnects).toBe(2);
  });

  it("a concurrent start() shares the outcome of the start already in flight", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const waker: Waker = {
      async start() {
        await gate;
        throw new Error("listen failed");
      },
      async stop() {},
    };
    const relay = new Relay({
      store: new FakeStore([]),
      publisher: new FakePublisher(),
      logger: quiet,
      waker,
    });
    const first = relay.start();
    const second = relay.start();
    release();
    await expect(first).rejects.toThrow("listen failed");
    await expect(second).rejects.toThrow("listen failed");
  });

  it("dead-letters without a DLQ copy when no serializer can encode the record", async () => {
    // BigInt defeats both the configured serializer and the JSON fallback.
    const store = new FakeStore([makeRecord({ id: "1", payload: { n: 1n } })]);
    const pub = new FakePublisher();
    const relay = new Relay({
      store,
      publisher: pub,
      logger: quiet,
      serializer: new PickySerializer(new Set(["1"])),
      dlq: { topic: "dlq" },
    });

    await relay.tick();

    // Retrying cannot help, so it must not loop as "DLQ down" forever.
    expect(store.failed).toEqual([{ id: "1", retryAt: null, status: "dead" }]);
    expect(pub.dlq).toHaveLength(0);
  });

  it("stop() resets state even when teardown throws, so the relay can restart", async () => {
    let failOnce = true;
    class BadDisconnectPublisher extends FakePublisher {
      override async disconnect(): Promise<void> {
        await super.disconnect();
        if (failOnce) {
          failOnce = false;
          throw new Error("disconnect failed");
        }
      }
    }
    let closes = 0;
    class ClosingStore extends FakeStore {
      async close(): Promise<void> {
        closes++;
      }
    }
    const pub = new BadDisconnectPublisher();
    const relay = new Relay({
      store: new ClosingStore([]),
      publisher: pub,
      logger: quiet,
      pollIntervalMs: 5,
    });

    await relay.start();
    await expect(relay.stop()).rejects.toThrow("disconnect failed");
    expect(closes).toBe(1); // later teardown steps still ran

    await relay.start();
    expect(pub.connects).toBe(2);
    await relay.stop();
  });

  it("keeps polling when the onError hook itself throws", async () => {
    let calls = 0;
    const store: OutboxStore = {
      async claimBatch() {
        calls++;
        if (calls === 1) throw new Error("transient db blip");
        if (calls === 2) return [makeRecord({ id: "1" })];
        return [];
      },
      async markDone() {},
      async markFailed() {},
    };
    const pub = new FakePublisher();
    const relay = new Relay({
      store,
      publisher: pub,
      logger: quiet,
      pollIntervalMs: 5,
      hooks: {
        onError: () => {
          throw new Error("hook broke");
        },
      },
    });

    await relay.start();
    await flush();
    await expect(relay.stop()).resolves.toBeUndefined();

    expect(pub.published.map((m) => m.recordId)).toContain("1");
  });
});
