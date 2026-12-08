import { beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { OutboxStore, Publisher } from "@eventferry/core";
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
  static autoReady = true;
  private listeners: Record<string, (evt: unknown) => void> = {};
  private onceListeners: Record<string, (evt?: unknown) => void> = {};
  constructor() {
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

  it("follows the binlog file named by a ROTATE event", async () => {
    const { zongji, commits } = await start(BASE);
    zongji.emit("rotate", { binlogName: "bin.000002", position: 4 });
    zongji.emit("xid", { nextPosition: 120 });
    expect(commits).toEqual([{ filename: "bin.000002", position: 120 }]);
  });
});
