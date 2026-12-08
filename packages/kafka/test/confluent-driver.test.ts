import { describe, expect, it } from "vitest";
import { ConfluentDriver } from "../src/confluent-driver.js";
import type { PublishableMessage } from "@eventferry/core";

function msg(over: Partial<PublishableMessage> = {}): PublishableMessage {
  return {
    topic: "orders",
    key: "agg-1",
    value: Buffer.from("{}"),
    headers: {},
    recordId: "1",
    messageId: "m1",
    ...over,
  };
}

// Mirrors @confluentinc/kafka-javascript's compat layer, which throws
// ERR__INVALID_ARG when these keys appear on send options.
function assertNoGlobalSendOptions(args: any) {
  for (const k of ["acks", "timeout", "compression"]) {
    if (Object.hasOwn(args, k)) throw new Error(`send option ${k} not allowed`);
  }
}

/** confluent's KafkaJS-compatible API sends one call per topic. */
class FakeProducer {
  connected = false;
  sends: any[] = [];
  txnSends: any[] = [];
  committed = 0;
  aborted = 0;
  constructor(private readonly failOnSend = false) {}

  async connect() {
    this.connected = true;
  }
  async disconnect() {
    this.connected = false;
  }
  async send(args: any) {
    if (this.failOnSend) throw new Error("send failed");
    assertNoGlobalSendOptions(args);
    this.sends.push(args);
  }
  async transaction() {
    const self = this;
    return {
      async send(args: any) {
        if (self.failOnSend) throw new Error("txn send failed");
        assertNoGlobalSendOptions(args);
        self.txnSends.push(args);
      },
      async commit() {
        self.committed++;
      },
      async abort() {
        self.aborted++;
      },
    };
  }
}

class TestConfluentDriver extends ConfluentDriver {
  readonly fake: FakeProducer;
  constructor(
    opts: ConstructorParameters<typeof ConfluentDriver>[0],
    fake = new FakeProducer(),
  ) {
    super(opts);
    this.fake = fake;
  }
  protected override async createProducer() {
    return this.fake as any;
  }
}

describe("ConfluentDriver", () => {
  it("throws if sendBatch is called before connect", async () => {
    const d = new TestConfluentDriver({ brokers: ["x"] });
    await expect(d.sendBatch([msg()])).rejects.toThrow(/not connected/);
  });

  it("sends once per topic without per-send acks/compression", async () => {
    const d = new TestConfluentDriver({
      brokers: ["x"],
      acks: 1,
      compression: "snappy",
    });
    await d.connect();
    const results = await d.sendBatch([
      msg({ recordId: "1", topic: "a" }),
      msg({ recordId: "2", topic: "b" }),
    ]);
    expect(results.every((r) => r.ok)).toBe(true);
    expect(d.fake.sends).toHaveLength(2);
  });

  it("sends transactional batches without per-send acks/compression", async () => {
    const d = new TestConfluentDriver({
      brokers: ["x"],
      transactional: true,
      transactionalId: "tx-1",
      compression: "gzip",
    });
    await d.connect();
    const results = await d.sendBatch([msg()]);
    expect(results[0]?.ok).toBe(true);
    expect(d.fake.txnSends).toHaveLength(1);
  });

  it("reports failure when a send throws", async () => {
    const d = new TestConfluentDriver({ brokers: ["x"] }, new FakeProducer(true));
    await d.connect();
    const results = await d.sendBatch([msg()]);
    expect(results[0]?.ok).toBe(false);
  });

  describe("transactional", () => {
    it("requires a transactionalId", () => {
      expect(
        () => new TestConfluentDriver({ brokers: ["x"], transactional: true }),
      ).toThrow(/transactionalId/);
    });

    it("commits on success and aborts on failure", async () => {
      const ok = new TestConfluentDriver({
        brokers: ["x"],
        transactional: true,
        transactionalId: "tx-1",
      });
      await ok.connect();
      await ok.sendBatch([msg()]);
      expect(ok.fake.committed).toBe(1);

      const bad = new TestConfluentDriver(
        { brokers: ["x"], transactional: true, transactionalId: "tx-1" },
        new FakeProducer(true),
      );
      await bad.connect();
      const results = await bad.sendBatch([msg()]);
      expect(results[0]?.ok).toBe(false);
      expect(bad.fake.aborted).toBe(1);
    });
  });
});

describe("ConfluentDriver per-topic results", () => {
  class TopicFailProducer extends FakeProducer {
    override async send(args: any) {
      if (args.topic === "bad") throw new Error("topic send failed");
      await super.send(args);
    }
  }

  it("a failing topic does not fail records of other topics", async () => {
    const d = new TestConfluentDriver({ brokers: ["x"] }, new TopicFailProducer());
    await d.connect();
    const results = await d.sendBatch([
      msg({ recordId: "1", topic: "good" }),
      msg({ recordId: "2", topic: "bad" }),
      msg({ recordId: "3", topic: "later" }),
    ]);
    expect(results.map((r) => [r.recordId, r.ok])).toEqual([
      ["1", true],
      ["2", false],
      ["3", true],
    ]);
  });

  it("returns results in input order even when topics interleave", async () => {
    const d = new TestConfluentDriver({ brokers: ["x"] });
    await d.connect();
    const results = await d.sendBatch([
      msg({ recordId: "1", topic: "a" }),
      msg({ recordId: "2", topic: "b" }),
      msg({ recordId: "3", topic: "a" }),
    ]);
    expect(results.map((r) => r.recordId)).toEqual(["1", "2", "3"]);
  });

  it("overlapping connect() calls share one producer", async () => {
    let created = 0;
    class Counting extends TestConfluentDriver {
      protected override async createProducer() {
        created++;
        return new FakeProducer() as any;
      }
    }
    const d = new Counting({ brokers: ["x"] });
    await Promise.all([d.connect(), d.connect()]);
    expect(created).toBe(1);
  });

  it("a failed connect disconnects the half-open producer", async () => {
    const broken = new FakeProducer();
    let disconnects = 0;
    broken.connect = async () => {
      throw new Error("broker down");
    };
    broken.disconnect = async () => {
      disconnects++;
    };
    const d = new TestConfluentDriver({ brokers: ["x"] }, broken);
    await expect(d.connect()).rejects.toThrow("broker down");
    expect(disconnects).toBe(1);
  });

  it("a failed connect leaves the driver disconnected", async () => {
    const broken = new FakeProducer();
    broken.connect = async () => {
      throw new Error("broker down");
    };
    const d = new TestConfluentDriver({ brokers: ["x"] }, broken);
    await expect(d.connect()).rejects.toThrow("broker down");
    await expect(d.sendBatch([msg()])).rejects.toThrow(/not connected/);
  });
});
