import { describe, expect, it } from "vitest";
import {
  NoopLogger,
  Relay,
  type OutboxMessageInput,
  type OutboxRecord,
  type OutboxStatus,
  type OutboxStore,
  type PublishableMessage,
  type Publisher,
} from "@eventferry/core";

/**
 * Shared `OutboxStore` conformance kit. Every `@eventferry/<db>` adapter must
 * pass it, so all databases behave identically. To run it against a new
 * adapter, add `test/<db>-conformance.integration.test.ts` that implements
 * {@link ConformanceTarget} and calls {@link describeStoreConformance}.
 */

/** The store surface the kit drives: the core contract plus retention. */
export type ConformanceStore = OutboxStore & {
  purgeDone(opts: { olderThanMs: number; batchSize?: number }): Promise<number>;
};

export interface TransactionalWrite {
  /** Primary key of the business row inserted in the same transaction. */
  businessId: string;
  /** Events to `enqueue` inside that transaction, in order. */
  events: OutboxMessageInput[];
  outcome: "commit" | "rollback";
  /** Runs after the writes while the transaction is still open. */
  whileOpen?: () => Promise<void>;
}

/** One isolated outbox (fresh, empty tables) plus the hooks the kit needs. */
export interface ConformanceFixture {
  /** A new store on this fixture's outbox. One instance per simulated relay. */
  newStore(opts?: { claimTimeoutMs?: number }): ConformanceStore;
  /**
   * In ONE database transaction: insert the business row, `enqueue` every
   * event, run `whileOpen`, then commit or roll back. Roll back if anything throws.
   */
  writeInTransaction(write: TransactionalWrite): Promise<void>;
  businessRowExists(businessId: string): Promise<boolean>;
  /** Read an outbox row straight from storage, bypassing the store. Null once deleted. */
  readRow(id: string): Promise<{ status: OutboxStatus; attempts: number } | null>;
}

export interface ConformanceTarget {
  /** Create fresh, empty outbox + business tables. Called once per test. */
  createFixture(): Promise<ConformanceFixture>;
}

const RELAYS = 8;
const VISIBILITY_TIMEOUT_MS = 1_000;
const BACKOFF_MS = 500;
const POISON_TOPIC = "orders.poison";
const HOUR_MS = 3_600_000;

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

function event(aggregateId: string, n: number, topic = "orders.created"): OutboxMessageInput {
  return { topic, aggregateType: "order", aggregateId, payload: { n } };
}

const label = (r: OutboxRecord) => `${r.aggregateId}:${(r.payload as { n: number }).n}`;

let businessSeq = 0;
/** Commit `events` together with a fresh business row. */
async function commit(fx: ConformanceFixture, ...events: OutboxMessageInput[]): Promise<void> {
  businessSeq += 1;
  await fx.writeInTransaction({ businessId: `biz-${businessSeq}`, events, outcome: "commit" });
}

/** Poll `fn` until it reports true. Retry windows are timed by the database clock, so tests poll instead of sleeping a fixed time. */
async function until(what: string, fn: () => Promise<boolean>, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await fn())) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(50);
  }
}

async function claimEventually(store: ConformanceStore, what: string): Promise<OutboxRecord[]> {
  let claimed: OutboxRecord[] = [];
  await until(what, async () => (claimed = await store.claimBatch(10)).length > 0);
  return claimed;
}

export function describeStoreConformance(target: ConformanceTarget): void {
  describe("OutboxStore conformance", () => {
    it("transactional enqueue is atomic with the business write", async () => {
      const fx = await target.createFixture();
      const relay = fx.newStore();
      const events = [event("order-1", 1), event("invoice-1", 2, "invoices.requested")];
      // A relay polling while the business transaction is open must not see its events.
      const whileOpen = async () => {
        expect(await relay.claimBatch(10)).toEqual([]);
      };

      await fx.writeInTransaction({ businessId: "order-1", events, outcome: "rollback", whileOpen });
      expect(await fx.businessRowExists("order-1")).toBe(false);
      expect(await relay.claimBatch(10)).toEqual([]);

      await fx.writeInTransaction({ businessId: "order-2", events, outcome: "commit", whileOpen });
      expect(await fx.businessRowExists("order-2")).toBe(true);
      const claimed = await relay.claimBatch(10);
      expect(claimed.map((r) => [r.topic, r.aggregateId, r.payload, r.status])).toEqual([
        ["orders.created", "order-1", { n: 1 }, "processing"],
        ["invoices.requested", "invoice-1", { n: 2 }, "processing"],
      ]);
    });

    it("claimBatch never double-claims under N concurrent relays", async () => {
      const fx = await target.createFixture();
      const total = 40;
      await commit(fx, ...Array.from({ length: total }, (_, i) => event(`agg-${i}`, i)));

      const claimed: string[] = [];
      const deadline = Date.now() + 20_000;
      await Promise.all(
        Array.from({ length: RELAYS }, async () => {
          const store = fx.newStore();
          while (claimed.length < total && Date.now() < deadline) {
            claimed.push(...(await store.claimBatch(3)).map((r) => r.id));
          }
        }),
      );

      expect(new Set(claimed).size).toBe(claimed.length);
      expect(claimed).toHaveLength(total);
      expect(await fx.newStore().claimBatch(total)).toEqual([]);
    });

    it("strict per-aggregate ordering: a successor waits until its head is done or dead", async () => {
      const fx = await target.createFixture();
      const store = fx.newStore();
      await commit(fx, event("A", 1), event("B", 1), event("A", 2), event("A", 3));

      const first = await store.claimBatch(10);
      expect(first.map(label)).toEqual(["A:1", "B:1"]); // one head per aggregate
      expect(await store.claimBatch(10)).toEqual([]); // A:2 waits behind the in-flight A:1

      // A failed head still blocks, and its retry comes before any successor.
      const a1 = first[0]!.id;
      await store.markFailed(a1, new Date(Date.now() + BACKOFF_MS), "failed");
      expect(await store.claimBatch(10)).toEqual([]);
      expect((await claimEventually(store, "A:1 retry")).map(label)).toEqual(["A:1"]);

      await store.markDone([a1]);
      const second = await store.claimBatch(10);
      expect(second.map(label)).toEqual(["A:2"]);

      // A dead (dead-lettered) head stops blocking: one poison event must not stall its aggregate.
      await store.markFailed(second[0]!.id, null, "dead");
      expect((await store.claimBatch(10)).map(label)).toEqual(["A:3"]);
    });

    it("strict per-aggregate ordering holds across N concurrent relays", async () => {
      const fx = await target.createFixture();
      const aggregates = 4;
      const perAggregate = 10; // enough claim/ack cycles to surface claim-vs-ack deadlocks
      // Interleaved, so no aggregate's rows are contiguous.
      const events = Array.from({ length: perAggregate }, (_, n) =>
        Array.from({ length: aggregates }, (_, a) => event(`agg-${a}`, n)),
      ).flat();
      await commit(fx, ...events);

      const claimOrder = new Map<string, number[]>();
      const inFlight = new Set<string>();
      const overlaps: string[] = [];
      let acked = 0;
      const deadline = Date.now() + 30_000;
      await Promise.all(
        Array.from({ length: RELAYS }, async () => {
          const store = fx.newStore();
          while (acked < events.length && Date.now() < deadline) {
            const batch = await store.claimBatch(3);
            for (const r of batch) {
              if (inFlight.has(r.aggregateId)) overlaps.push(label(r));
              inFlight.add(r.aggregateId);
              claimOrder.set(r.aggregateId, [
                ...(claimOrder.get(r.aggregateId) ?? []),
                (r.payload as { n: number }).n,
              ]);
            }
            await sleep(5); // "publish": keeps the rows in flight while other relays poll
            // Leave the in-flight set before acking: once markDone commits, the successor is fair game.
            for (const r of batch) inFlight.delete(r.aggregateId);
            await store.markDone(batch.map((r) => r.id));
            acked += batch.length;
          }
        }),
      );

      expect(overlaps).toEqual([]);
      expect(acked).toBe(events.length);
      const inEnqueueOrder = Array.from({ length: perAggregate }, (_, n) => n);
      for (let a = 0; a < aggregates; a += 1) {
        expect(claimOrder.get(`agg-${a}`)).toEqual(inEnqueueOrder);
      }
    });

    it("the reaper reclaims a row stuck in processing past the visibility timeout", async () => {
      const fx = await target.createFixture();
      await commit(fx, event("A", 1));
      const crashed = fx.newStore({ claimTimeoutMs: VISIBILITY_TIMEOUT_MS });
      const survivor = fx.newStore({ claimTimeoutMs: VISIBILITY_TIMEOUT_MS });

      const started = Date.now();
      const [claimed] = await crashed.claimBatch(10); // ...and that relay dies without acking
      expect(claimed).toBeDefined();
      expect(await survivor.claimBatch(10)).toEqual([]); // still inside the timeout

      const reclaimed = await claimEventually(survivor, "the reaper to reclaim the row");
      // 100 ms of slack for millisecond-rounded timestamps (MySQL DATETIME(3)).
      expect(Date.now() - started).toBeGreaterThanOrEqual(VISIBILITY_TIMEOUT_MS - 100);
      expect(reclaimed.map((r) => [r.id, r.status, r.payload])).toEqual([
        [claimed!.id, "processing", { n: 1 }],
      ]);
      // The reclaim renews the lease, so the next poll does not steal it again.
      expect(await survivor.claimBatch(10)).toEqual([]);

      await survivor.markDone([claimed!.id]);
      expect(await fx.readRow(claimed!.id)).toMatchObject({ status: "done" });
    });

    it("the retry/backoff → dead → DLQ lifecycle is honored", async () => {
      const fx = await target.createFixture();
      await commit(fx, event("A", 1, POISON_TOPIC), event("A", 2));

      const attempts: Array<{ topic: string; recordId: string }> = [];
      const dlq: PublishableMessage[] = [];
      const publisher: Publisher = {
        connect: async () => {},
        disconnect: async () => {},
        publish: async (messages) =>
          messages.map(({ topic, recordId }) => {
            attempts.push({ topic, recordId });
            return topic === POISON_TOPIC
              ? { recordId, ok: false, error: new Error("broker rejected the message") }
              : { recordId, ok: true };
          }),
        publishToDlq: async (message) => {
          dlq.push(message);
        },
      };
      const relay = new Relay({
        store: fx.newStore(),
        publisher,
        logger: new NoopLogger(),
        dlq: { topic: "orders.dlq" },
        retry: { maxAttempts: 3, strategy: "fixed", baseMs: BACKOFF_MS, maxMs: BACKOFF_MS, jitter: false },
      });
      const nextAttempt = (n: number) => until(`publish attempt ${n}`, async () => (await relay.tick()) > 0);

      expect(await relay.tick()).toBe(1); // only the head: A:2 waits behind it
      const headId = attempts[0]!.recordId;
      expect(await fx.readRow(headId)).toEqual({ status: "failed", attempts: 1 });
      expect(await relay.tick()).toBe(0); // backoff: not due yet

      await nextAttempt(2);
      expect(await fx.readRow(headId)).toEqual({ status: "failed", attempts: 2 });

      await nextAttempt(3); // budget exhausted → DLQ, then dead
      expect(await fx.readRow(headId)).toEqual({ status: "dead", attempts: 3 });
      expect(dlq.map((m) => [m.topic, m.recordId, JSON.parse(m.value.toString("utf8"))])).toEqual([
        ["orders.dlq", headId, { n: 1 }],
      ]);

      // Dead is terminal and releases the aggregate: the successor publishes next.
      expect(await relay.tick()).toBe(1);
      const successor = attempts.at(-1)!;
      expect(attempts.map((a) => a.topic)).toEqual([POISON_TOPIC, POISON_TOPIC, POISON_TOPIC, "orders.created"]);
      expect(await fx.readRow(successor.recordId)).toMatchObject({ status: "done" });

      // Not even an aggressive reaper revives a dead row.
      await sleep(50);
      expect(await fx.newStore({ claimTimeoutMs: 1 }).claimBatch(10)).toEqual([]);
    });

    it("purgeDone removes only published rows, and only past the retention window", async () => {
      const fx = await target.createFixture();
      const store = fx.newStore();
      const names = ["processing", "failed", "dead", "done-1", "done-2"];
      await commit(fx, ...names.map((name, i) => event(name, i)));
      const ids = new Map((await store.claimBatch(10)).map((r) => [r.aggregateId, r.id]));
      const id = (name: string) => ids.get(name)!;
      await commit(fx, event("pending", 99));

      await store.markFailed(id("failed"), new Date(Date.now() + HOUR_MS), "failed");
      await store.markFailed(id("dead"), null, "dead");
      await store.markDone([id("done-1"), id("done-2")]);

      expect(await store.purgeDone({ olderThanMs: HOUR_MS })).toBe(0); // still inside retention

      await sleep(250); // let processed_at fall strictly behind "now" (ms-precision clocks)
      // batchSize 1 drives the batching loop.
      expect(await store.purgeDone({ olderThanMs: 0, batchSize: 1 })).toBe(2);

      expect(await fx.readRow(id("done-1"))).toBeNull();
      expect(await fx.readRow(id("done-2"))).toBeNull();
      expect(await fx.readRow(id("processing"))).toMatchObject({ status: "processing" });
      expect(await fx.readRow(id("failed"))).toMatchObject({ status: "failed" });
      expect(await fx.readRow(id("dead"))).toMatchObject({ status: "dead" });
      expect((await store.claimBatch(10)).map((r) => r.aggregateId)).toEqual(["pending"]);
    });
  });
}
