import { beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { OutboxStore, Publisher } from "@eventferry/core";
import { rowToRecord } from "../src/row.js";
import {
  MysqlBinlogRelay,
  type BinlogPosition,
  type BinlogReplicationConfig,
  type BinlogStream,
} from "../src/binlog-relay.js";

// Fake @vlasky/zongji: records start options and lets the test emit events.
class FakeZongJi {
  static last: FakeZongJi | null = null;
  startOpts: Record<string, unknown> | null = null;
  ctorOpts: Record<string, unknown>;
  static autoReady = true;
  private listeners: Record<string, (evt: unknown) => void> = {};
  private onceListeners: Record<string, (evt?: unknown) => void> = {};
  constructor(opts: Record<string, unknown>) {
    this.ctorOpts = opts;
    FakeZongJi.last = this;
  }
  on(name: string, fn: (evt: unknown) => void) {
    this.listeners[name] = fn;
  }
  once(name: string, fn: (evt?: unknown) => void) {
    this.onceListeners[name] = fn;
  }
  start(opts: Record<string, unknown>) {
    this.startOpts = opts;
    if (FakeZongJi.autoReady) this.onceListeners["ready"]?.();
  }
  fireReady() {
    this.onceListeners["ready"]?.();
  }
  stop() {}
  emit(name: string, evt: Record<string, unknown>) {
    this.listeners["binlog"]?.({ ...evt, getEventName: () => name });
  }
}
vi.mock("@vlasky/zongji", () => ({ default: FakeZongJi }));

const BASE: BinlogReplicationConfig = {
  host: "h",
  user: "u",
  password: "p",
  database: "app",
};

function streamFor(binlog: BinlogReplicationConfig): BinlogStream {
  const relay = new MysqlBinlogRelay({
    store: {} as OutboxStore,
    publisher: {} as Publisher,
    binlog,
  });
  // createBinlogStream is the protected seam that builds the real zongji stream.
  return (relay as unknown as { createBinlogStream(): BinlogStream }).createBinlogStream();
}

async function start(binlog: BinlogReplicationConfig) {
  const commits: BinlogPosition[] = [];
  await streamFor(binlog).start({
    onInsert: () => {},
    onCommit: async (p) => {
      commits.push(p);
    },
    onError: () => {},
  });
  return { zongji: FakeZongJi.last!, commits };
}

describe("zongji binlog stream", () => {
  // Resolve the mock once up front: an import() racing a still-pending first
  // import of a mocked module can get the REAL zongji (seen on slow CI).
  beforeAll(async () => {
    await import("@vlasky/zongji");
  });

  beforeEach(() => {
    FakeZongJi.last = null;
    FakeZongJi.autoReady = true;
  });

  it("start() resolves only after zongji has pinned its position (ready)", async () => {
    FakeZongJi.autoReady = false;
    let resolved = false;
    const p = start(BASE).then(() => {
      resolved = true;
    });
    await vi.waitFor(() => expect(FakeZongJi.last).not.toBeNull());
    expect(resolved).toBe(false);
    FakeZongJi.last!.fireReady();
    await p;
    expect(resolved).toBe(true);
  });

  it("tails from end-of-log when no startPosition is given", async () => {
    const { zongji } = await start(BASE);
    expect(zongji.startOpts).toMatchObject({ startAtEnd: true });
    expect(zongji.startOpts).not.toHaveProperty("filename");
  });

  it("resumes from startPosition without startAtEnd", async () => {
    const { zongji } = await start({
      ...BASE,
      startPosition: { filename: "bin.000007", position: 1234 },
    });
    expect(zongji.startOpts).toMatchObject({ filename: "bin.000007", position: 1234 });
    expect(zongji.startOpts).not.toHaveProperty("startAtEnd");
  });

  // zongji reads serverId from start() options only; in the constructor it goes
  // to mysql2 and is ignored, so every reader would register as server-id 1.
  it("passes an explicit serverId to start(), not the constructor", async () => {
    const { zongji } = await start({ ...BASE, serverId: 4242 });
    expect(zongji.startOpts).toMatchObject({ serverId: 4242 });
    expect(zongji.ctorOpts).not.toHaveProperty("serverId");
  });

  it("passes a derived serverId to start() when none is configured", async () => {
    const { zongji } = await start(BASE);
    expect(zongji.startOpts?.["serverId"]).toEqual(expect.any(Number));
    expect(zongji.startOpts?.["serverId"]).toBeGreaterThan(1);
    expect(zongji.ctorOpts).not.toHaveProperty("serverId");
  });

  it("decodes JSON columns once, so a JSON-string payload survives", async () => {
    const inserts: unknown[] = [];
    await streamFor(BASE).start({
      onInsert: (i) => inserts.push(rowToRecord(i.row).payload),
      onCommit: async () => {},
      onError: () => {},
    });
    // zongji hands JSON columns over as JSON text.
    FakeZongJi.last!.emit("writerows", {
      rows: [{ id: 1, payload: JSON.stringify("abc"), headers: "{}" }],
    });
    expect(inserts).toEqual(["abc"]);
  });

  it("asks zongji for JSON text (0.7+ returns parsed values without jsonStrings)", async () => {
    const { zongji } = await start(BASE);
    expect(zongji.ctorOpts).toMatchObject({ jsonStrings: true });
  });

  it("forwards ssl and allowPublicKeyRetrieval to the zongji connection", async () => {
    const ssl = { ca: "-----BEGIN CERTIFICATE-----", rejectUnauthorized: true };
    const { zongji } = await start({ ...BASE, ssl, allowPublicKeyRetrieval: true });
    expect(zongji.ctorOpts).toMatchObject({ ssl, allowPublicKeyRetrieval: true });
  });

  it("leaves allowPublicKeyRetrieval off the connection when unset", async () => {
    // Older mysql2 warns about any option key it does not know.
    const { zongji } = await start(BASE);
    expect(zongji.ctorOpts).not.toHaveProperty("allowPublicKeyRetrieval");
  });

  it("follows the binlog file named by a ROTATE event", async () => {
    const { zongji, commits } = await start(BASE);
    zongji.emit("rotate", { binlogName: "bin.000002", position: 4 });
    zongji.emit("xid", { nextPosition: 120 });
    expect(commits).toEqual([{ filename: "bin.000002", position: 120 }]);
  });
});
