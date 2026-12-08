import { describe, expect, it } from "vitest";
import type { PublishableMessage, PublishResult } from "@eventferry/core";
import { KafkaPublisher } from "../src/publisher.js";
import type { KafkaDriver, KafkaDriverAdmin } from "../src/driver.js";
import type { KafkaTracer, SpanLike } from "../src/tracing.js";

function msg(recordId: string): PublishableMessage {
  return {
    topic: "orders",
    key: "k",
    value: Buffer.from("{}"),
    headers: {},
    recordId,
    messageId: `m${recordId}`,
  };
}

/** Fails the whole batch with one error kind whenever it contains a bad id. */
class BatchFailDriver implements KafkaDriver {
  readonly transactional = false;
  batches: string[][] = [];
  connects = 0;
  disconnects = 0;
  constructor(
    private readonly badIds: Set<string> = new Set(),
    private readonly kind: PublishResult["errorKind"] = "poison",
  ) {}
  async connect() {
    this.connects++;
  }
  async disconnect() {
    this.disconnects++;
  }
  async sendBatch(messages: PublishableMessage[]): Promise<PublishResult[]> {
    this.batches.push(messages.map((m) => m.recordId));
    const bad = messages.some((m) => this.badIds.has(m.recordId));
    return messages.map((m) =>
      bad
        ? { recordId: m.recordId, ok: false, error: new Error("too large"), errorKind: this.kind }
        : { recordId: m.recordId, ok: true },
    );
  }
}

describe("KafkaPublisher poison isolation", () => {
  it("re-sends a poisoned batch one record at a time so only the bad record fails", async () => {
    const driver = new BatchFailDriver(new Set(["2"]));
    const pub = new KafkaPublisher({ brokers: ["x"], customDriver: driver });

    const results = await pub.publish([msg("1"), msg("2"), msg("3")]);

    expect(results.map((r) => [r.recordId, r.ok, r.errorKind])).toEqual([
      ["1", true, undefined],
      ["2", false, "poison"],
      ["3", true, undefined],
    ]);
  });

  it("does not split batches for non-poison failures", async () => {
    const driver = new BatchFailDriver(new Set(["2"]), "retriable");
    const pub = new KafkaPublisher({ brokers: ["x"], customDriver: driver });

    const results = await pub.publish([msg("1"), msg("2")]);

    expect(driver.batches).toHaveLength(1);
    expect(results.every((r) => !r.ok)).toBe(true);
  });
});

describe("KafkaPublisher tracer guard", () => {
  const throwingSpan: SpanLike = {
    setAttribute() {},
    setAttributes() {},
    setStatus() {
      throw new Error("setStatus broke");
    },
    recordException() {
      throw new Error("recordException broke");
    },
    end() {
      throw new Error("end broke");
    },
  };

  it("a throwing span does not turn an acked publish into a failure", async () => {
    const tracer: KafkaTracer = { startPublishSpan: () => throwingSpan };
    const pub = new KafkaPublisher({
      brokers: ["x"],
      customDriver: new BatchFailDriver(),
      tracer,
    });
    const results = await pub.publish([msg("1")]);
    expect(results).toEqual([{ recordId: "1", ok: true }]);
  });

  it("a throwing startPublishSpan or inject still sends the batch", async () => {
    const driver = new BatchFailDriver();
    const tracer: KafkaTracer = {
      startPublishSpan: () => {
        throw new Error("tracer down");
      },
      inject: () => {
        throw new Error("inject broke");
      },
    };
    const pub = new KafkaPublisher({ brokers: ["x"], customDriver: driver, tracer });
    const results = await pub.publish([msg("1")]);
    expect(results).toEqual([{ recordId: "1", ok: true }]);
  });

  it("a throwing recordException does not hide the driver error", async () => {
    const tracer: KafkaTracer = { startPublishSpan: () => throwingSpan };
    const driver = new BatchFailDriver();
    driver.sendBatch = async () => {
      throw new Error("driver crashed");
    };
    const pub = new KafkaPublisher({ brokers: ["x"], customDriver: driver, tracer });
    await expect(pub.publish([msg("1")])).rejects.toThrow("driver crashed");
  });
});

describe("KafkaPublisher connect lifecycle", () => {
  it("disconnects the driver when validateTopicsOnConnect fails", async () => {
    const admin: KafkaDriverAdmin = {
      async connect() {},
      async close() {},
      async listTopics() {
        return [];
      },
      async describeTopics() {
        return [];
      },
      async createTopics() {},
      async createPartitions() {},
    } as unknown as KafkaDriverAdmin;
    const driver = new (class extends BatchFailDriver {
      async admin() {
        return admin;
      }
    })();
    const pub = new KafkaPublisher({
      brokers: ["x"],
      customDriver: driver,
      validateTopicsOnConnect: ["orders"],
    });

    await expect(pub.connect()).rejects.toThrow(/orders/);
    expect(driver.disconnects).toBe(1);
  });

  it("reconnects on the next publish when fence recovery could not reconnect", async () => {
    let fenced = true;
    let failConnect = false;
    const driver = new (class extends BatchFailDriver {
      override async connect() {
        await super.connect();
        if (failConnect) {
          failConnect = false;
          throw new Error("reconnect failed");
        }
      }
      override async sendBatch(m: PublishableMessage[]) {
        if (fenced) {
          fenced = false;
          failConnect = true;
          return m.map((x) => ({
            recordId: x.recordId,
            ok: false,
            error: new Error("fenced"),
            errorKind: "fenced" as const,
          }));
        }
        return super.sendBatch(m);
      }
    })();
    const pub = new KafkaPublisher({
      brokers: ["x"],
      customDriver: driver,
      autoRecoverFromFence: true,
    });

    const first = await pub.publish([msg("1")]);
    expect(first[0]?.errorKind).toBe("fenced");
    expect(driver.connects).toBe(1); // recovery tried and failed

    const second = await pub.publish([msg("1")]);
    expect(driver.connects).toBe(2); // reconnected before sending
    expect(second).toEqual([{ recordId: "1", ok: true }]);
  });
});
