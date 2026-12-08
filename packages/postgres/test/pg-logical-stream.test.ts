import { EventEmitter } from "node:events";
import { describe, expect, it, vi } from "vitest";
import type { OutboxStore, Publisher } from "@eventferry/core";
import {
  PostgresStreamingRelay,
  type ReplicationStream,
} from "../src/streaming-relay.js";

// Fake pg (slot lookup) + pg-logical-replication (the WAL service).
vi.mock("pg", () => ({
  default: undefined,
  Client: class {
    async connect() {}
    async query() {
      return { rows: [{ "?column?": 1 }] };
    }
    async end() {}
  },
}));

class FakeService extends EventEmitter {
  static last: FakeService | null = null;
  constructor() {
    super();
    FakeService.last = this;
  }
  subscribe() {
    return new Promise(() => {});
  }
  async acknowledge() {}
  async stop() {}
}
vi.mock("pg-logical-replication", () => ({
  LogicalReplicationService: FakeService,
  PgoutputPlugin: class {},
}));

describe("pg-logical-replication stream", () => {
  it("forwards keepalives that request a reply, and only those", async () => {
    const relay = new PostgresStreamingRelay({
      store: {} as OutboxStore,
      publisher: {} as Publisher,
      replication: { connectionString: "postgres://x", slot: "s", publication: "p" },
    });
    const stream = (
      relay as unknown as { createReplicationStream(): ReplicationStream }
    ).createReplicationStream();
    const onKeepalive = vi.fn();
    await stream.start({
      onInsert: () => {},
      onCommit: () => {},
      onError: () => {},
      onKeepalive,
    });
    FakeService.last!.emit("heartbeat", "0/10", Date.now(), false);
    FakeService.last!.emit("heartbeat", "0/20", Date.now(), true);
    expect(onKeepalive.mock.calls).toEqual([["0/20"]]);
  });
});
