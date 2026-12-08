import {
  buildPublishable,
  ConsoleLogger,
  JsonSerializer,
  Relay,
} from "@eventferry/core";
import type {
  DlqConfig,
  Logger,
  OutboxStore,
  Publisher,
  RelayHooks,
  RetryConfig,
  Serializer,
} from "@eventferry/core";
import type { SslOptions } from "mysql2";
import { setTimeout as sleep } from "node:timers/promises";
import { rowToRecord, type OutboxRow } from "./row.js";

/**
 * Connection + reader settings for the MySQL binlog stream.
 *
 * Requires the server to be configured for row-based replication:
 *   - `binlog_format=ROW`
 *   - `binlog_row_image=FULL`
 *   - `gtid_mode=ON` (optional but recommended for resumption)
 * and a user with `REPLICATION SLAVE` + `REPLICATION CLIENT` grants.
 */
export interface BinlogReplicationConfig {
  host: string;
  port?: number;
  user: string;
  password: string;
  /** Database that owns the outbox table. Used to scope row events. */
  database: string;
  /** Outbox table to capture. Default "outbox". */
  table?: string;
  /**
   * MySQL replica server-id. MUST be unique within the cluster (real replicas
   * + every binlog reader). Defaults to a deterministic value derived from
   * pid; override in clustered setups.
   */
  serverId?: number;
  /**
   * Resume from this binlog position. If omitted, the reader starts from the
   * current end-of-log ("tail" mode) — new rows only. Persist the position
   * yourself (e.g. in your app's KV store) by subscribing to commit events.
   */
  startPosition?: BinlogPosition;
  /**
   * TLS for the binlog connections, passed to mysql2's `ssl` option: an SSL
   * profile name (e.g. `"Amazon RDS"`) or mysql2 `SslOptions` (`ca`, `cert`,
   * `key`, `rejectUnauthorized` (default true), ...). Default: no TLS. Over
   * TLS, `caching_sha2_password` (the MySQL 8 default) needs no RSA key
   * exchange, so this is the recommended way to authenticate.
   */
  ssl?: string | SslOptions;
  /**
   * Let mysql2 request the server's RSA public key over a non-TLS connection.
   * mysql2 >= 3.23.1 refuses by default, so without TLS a MySQL 8
   * `caching_sha2_password` user fails with "...needs the server's RSA public
   * key..." whenever the server's auth cache is cold. The key is not
   * verified, so a man-in-the-middle can recover the password: prefer `ssl`.
   * Default: false.
   */
  allowPublicKeyRetrieval?: boolean;
}

/** A binlog coordinate. (file, offset) — MySQL's analogue of a Postgres LSN. */
export interface BinlogPosition {
  readonly filename: string;
  readonly position: number;
}

/** A decoded INSERT on the outbox table, with the binlog position it occurred at. */
export interface DecodedInsert {
  readonly position: BinlogPosition;
  readonly row: OutboxRow;
}

export interface BinlogStreamHandlers {
  onInsert: (insert: DecodedInsert) => void;
  onCommit: (position: BinlogPosition) => void | Promise<void>;
  onError: (err: Error) => void;
}

/**
 * The binlog source the streaming relay consumes. Implemented over @vlasky/zongji
 * by default; overridable as a test seam, or to plug a custom reader / managed
 * service (RDS Streams, ProxySQL bridge, etc.).
 */
export interface BinlogStream {
  start(handlers: BinlogStreamHandlers): Promise<void>;
  /**
   * Note the position has been durably handled downstream. MySQL has no native
   * server-side ack like logical replication, so the default implementation
   * just tracks the position in memory. Override to persist it.
   */
  acknowledge(position: BinlogPosition): Promise<void>;
  stop(): Promise<void>;
}

export interface MysqlBinlogRelayOptions {
  /**
   * Outbox store. Construct with `{ claimFailedOnly: true }` so the internal
   * retry loop only drains failures (pending rows are owned by the binlog stream).
   */
  store: OutboxStore;
  publisher: Publisher;
  binlog: BinlogReplicationConfig;
  retry?: Partial<RetryConfig>;
  dlq?: DlqConfig;
  serializer?: Serializer;
  logger?: Logger;
  hooks?: RelayHooks;
  /** Poll interval (ms) for the internal failed-row retry loop. Default 5000. */
  failedPollIntervalMs?: number;
  /** Mark happy-path rows done (status=2) after publish. Default true. */
  markPublished?: boolean;
  /** Max rows published per chunk within a single transaction's worth of events. Default 100. */
  batchSize?: number;
}

/**
 * Publishes outbox events straight from the MySQL binlog (row-based), with no
 * claim query on the happy path. Failures are demoted to `failed` and drained
 * by an internal claim-based retry loop (the core `Relay` over a
 * `claimFailedOnly` store), reusing the existing backoff / DLQ / dead handling.
 *
 * A commit's position is acknowledged only after its batch's side effects
 * commit; a batch that fails outright is demoted to `failed` for the retry
 * loop. The position is not persisted, so a restart tails from the end of the
 * log (or `startPosition`): rows committed while the relay was down stay
 * `pending` until a polling pass drains them. Ordering is best-effort per aggregate — a
 * retried failure lands after later same-aggregate rows; use the polling
 * relay (default `Relay` + `MysqlStore`) when strict ordering matters.
 */
export class MysqlBinlogRelay {
  private readonly store: OutboxStore;
  private readonly publisher: Publisher;
  private readonly serializer: Serializer;
  private readonly log: Logger;
  private readonly hooks: RelayHooks;
  private readonly binlog: BinlogReplicationConfig;
  private readonly markPublished: boolean;
  private readonly batchSize: number;
  private readonly retryRelay: Relay;

  private stream: BinlogStream | null = null;
  private buffer: DecodedInsert[] = [];
  private tail: Promise<void> = Promise.resolve();
  private running = false;
  private stopController = new AbortController();
  /** First demotion retry delay; doubles up to 30s. Overridable by tests. */
  protected readonly demoteRetryBaseMs: number = 1000;

  constructor(opts: MysqlBinlogRelayOptions) {
    this.store = opts.store;
    this.publisher = opts.publisher;
    this.serializer = opts.serializer ?? new JsonSerializer();
    this.log = opts.logger ?? new ConsoleLogger();
    this.hooks = opts.hooks ?? {};
    this.binlog = opts.binlog;
    this.markPublished = opts.markPublished ?? true;
    this.batchSize = opts.batchSize ?? 100;

    this.retryRelay = new Relay({
      store: opts.store,
      publisher: opts.publisher,
      retry: opts.retry,
      dlq: opts.dlq,
      serializer: this.serializer,
      logger: opts.logger,
      hooks: opts.hooks,
      pollIntervalMs: opts.failedPollIntervalMs ?? 5000,
    });
  }

  async start(): Promise<void> {
    if (this.running) return;
    this.running = true;
    this.stopController = new AbortController();
    await this.retryRelay.start();
    this.stream = this.createBinlogStream();
    await this.stream.start({
      onInsert: (insert) => {
        this.buffer.push(insert);
      },
      onCommit: (position) => {
        const batch = this.buffer;
        this.buffer = [];
        this.tail = this.tail.then(() => this.processBatch(batch, position));
        return this.tail;
      },
      onError: (err) => {
        this.log.error("binlog stream error", { error: err.message });
        this.safeHook(() => this.hooks.onError?.(err));
      },
    });
    this.log.info("mysql binlog relay started", {
      database: this.binlog.database,
      table: this.binlog.table ?? "outbox",
    });
  }

  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    this.stopController.abort(); // cut short a demotion retry wait
    await this.stream?.stop();
    await this.tail;
    await this.retryRelay.stop();
    this.log.info("mysql binlog relay stopped");
  }

  /** Build the binlog stream. Overridable as a test seam. */
  protected createBinlogStream(): BinlogStream {
    return createZongjiBinlogStream(this.binlog);
  }

  private async processBatch(
    batch: DecodedInsert[],
    position: BinlogPosition,
  ): Promise<void> {
    try {
      for (let i = 0; i < batch.length; i += this.batchSize) {
        await this.publishChunk(batch.slice(i, i + this.batchSize));
      }
      await this.stream?.acknowledge(position);
    } catch (err) {
      // The binlog position is not persisted, so nothing would ever re-stream
      // this commit: hand its rows to the retry loop instead. Rows already
      // marked done are left alone by markFailed's status guard.
      const error = err instanceof Error ? err : new Error(String(err));
      this.log.error("binlog batch failed; demoting its rows to failed", {
        error: error.message,
      });
      this.safeHook(() => this.hooks.onError?.(error));
      await this.demote(batch);
    }
  }

  /**
   * The retry loop only claims failed rows, so a row left pending here would
   * never be published: keep retrying (with backoff) until stop().
   */
  private async demote(batch: DecodedInsert[]): Promise<void> {
    let ids = batch.map(({ row }) => String(row.id));
    for (let delay = this.demoteRetryBaseMs; ; delay = Math.min(delay * 2, 30_000)) {
      ids = await this.tryDemote(ids);
      if (ids.length === 0) return;
      if (!this.running) break;
      await sleep(delay, undefined, { signal: this.stopController.signal }).catch(
        () => undefined, // aborted by stop(): one last attempt, then give up
      );
    }
    this.log.error("relay stopped before failed binlog rows were demoted; they stay pending", {
      recordIds: ids,
    });
  }

  /** Returns the ids that could not be demoted. */
  private async tryDemote(ids: string[]): Promise<string[]> {
    const left: string[] = [];
    for (const id of ids) {
      try {
        await this.store.markFailed(id, null, "failed");
      } catch (err) {
        left.push(id);
        this.log.warn("could not demote a failed binlog row; will retry", {
          recordId: id,
          error: err instanceof Error ? err.message : String(err),
        });
      }
    }
    return left;
  }

  /** Hooks are observers: a throwing one must not fail a batch. */
  private safeHook(fn: () => void): void {
    try {
      fn();
    } catch (err) {
      this.log.warn("relay hook threw", {
        error: err instanceof Error ? err.message : String(err),
      });
    }
  }

  private async publishChunk(chunk: DecodedInsert[]): Promise<void> {
    const records = chunk.map((c) => rowToRecord(c.row));
    const messages = await Promise.all(
      records.map((r) => buildPublishable(r, this.serializer)),
    );
    const results = await this.publisher.publish(messages);
    const byId = new Map(records.map((r) => [r.id, r]));

    const succeeded: string[] = [];
    for (const result of results) {
      const record = byId.get(result.recordId);
      if (!record) continue;
      if (result.ok) {
        succeeded.push(record.id);
        this.safeHook(() => this.hooks.onPublished?.(result));
      } else {
        await this.store.markFailed(record.id, null, "failed");
        this.safeHook(() =>
          this.hooks.onFailed?.(
            record,
            result.error ?? new Error("publish failed"),
            true,
          ),
        );
      }
    }
    if (this.markPublished && succeeded.length > 0) {
      await this.store.markDone(succeeded);
    }
  }
}

/**
 * Real binlog stream backed by @vlasky/zongji. Covered by the integration suite
 * (it needs a live MySQL with binlog enabled); unit tests use a fake stream.
 */
function createZongjiBinlogStream(config: BinlogReplicationConfig): BinlogStream {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  let zongji: any = null;
  let stopped = false;
  const table = config.table ?? "outbox";

  return {
    async start(handlers: BinlogStreamHandlers): Promise<void> {
      const ZongJi = await importZongji();
      zongji = new ZongJi({
        host: config.host,
        port: config.port ?? 3306,
        user: config.user,
        password: config.password,
        // JSON columns as text, parsed once by rowToRecord. zongji 0.6 always
        // returns text; 0.7+ returns parsed values unless this is set.
        jsonStrings: true,
        ssl: config.ssl,
        // Only when set: older mysql2 warns about option keys it does not know.
        ...(config.allowPublicKeyRetrieval !== undefined && {
          allowPublicKeyRetrieval: config.allowPublicKeyRetrieval,
        }),
      });

      // Track the latest position seen per transaction so a single ROTATE
      // followed by writeRows then xid (commit) gives us a coherent commit point.
      let current: BinlogPosition = config.startPosition ?? {
        filename: "",
        position: 0,
      };

      zongji.on("binlog", (evt: BinlogEventLike) => {
        const name = evt.getEventName?.();
        if (name === "rotate") {
          current = {
            filename: evt.binlogName ?? current.filename,
            position: (evt.position as number) ?? 0,
          };
          return;
        }
        if (name === "writerows") {
          if (
            (evt.tableMap as { [k: string]: { tableName: string } } | undefined) &&
            !rowsAreFor(evt, table)
          ) {
            return;
          }
          const rows = (evt.rows as Array<Record<string, unknown>>) ?? [];
          for (const raw of rows) {
            handlers.onInsert({
              position: current,
              row: normalizeRow(raw),
            });
          }
          current = {
            filename: current.filename,
            position: (evt.nextPosition as number) ?? current.position,
          };
          return;
        }
        if (name === "xid" || name === "query") {
          // xid = commit (InnoDB); query may carry BEGIN/COMMIT for statement-based.
          current = {
            filename: current.filename,
            position: (evt.nextPosition as number) ?? current.position,
          };
          void handlers.onCommit(current);
        }
      });

      zongji.on("error", (err: Error) => {
        if (stopped) return;
        handlers.onError(err);
      });

      const startOpts: Record<string, unknown> = {
        includeEvents: ["tablemap", "writerows", "xid", "rotate", "query"],
        includeSchema: { [config.database]: [table] },
        // zongji reads serverId only from start() options (constructor options go
        // to mysql2, which ignores it), else every reader registers as id 1.
        serverId: config.serverId ?? deriveServerId(),
      };
      if (config.startPosition) {
        startOpts["filename"] = config.startPosition.filename;
        startOpts["position"] = config.startPosition.position;
      } else {
        // Without this zongji dumps from the OLDEST binlog and every historical
        // outbox INSERT is republished.
        startOpts["startAtEnd"] = true;
      }
      // Resolve only once zongji has pinned its start position, so a row
      // committed after relay.start() returns is never missed in tail mode.
      await new Promise<void>((resolve, reject) => {
        zongji.once("ready", resolve);
        zongji.once("error", reject);
        zongji.start(startOpts);
      });
    },
    async acknowledge(_position: BinlogPosition): Promise<void> {
      // MySQL has no native server-side ack. Position tracking lives in the
      // user's KV store via the onCommit hook (or this is replaced by a custom
      // BinlogStream implementation).
    },
    async stop(): Promise<void> {
      stopped = true;
      if (zongji) zongji.stop();
    },
  };
}

/** Minimal shape of a zongji binlog event we look at. */
interface BinlogEventLike {
  getEventName?(): string;
  /** ROTATE: name of the next binlog file. */
  binlogName?: string;
  position?: number;
  nextPosition?: number;
  tableMap?: Record<string, { tableName: string }>;
  rows?: Array<Record<string, unknown>>;
}

function rowsAreFor(evt: BinlogEventLike, table: string): boolean {
  const map = evt.tableMap ?? {};
  for (const tid of Object.keys(map)) {
    const meta = map[tid];
    if (meta?.tableName === table) {
      // zongji exposes schemaName inconsistently across versions; checking the
      // table name alone matches the includeSchema filter we asked for.
      return true;
    }
  }
  // If we have no tableMap context yet (rotate-after-restart edge), accept.
  return Object.keys(map).length === 0 ? true : false;
}

function normalizeRow(raw: Record<string, unknown>): OutboxRow {
  // JSON columns stay as zongji's JSON text: rowToRecord parses them once.
  const headers = (raw["headers"] ?? null) as Record<string, string> | null;
  return {
    id: String(raw["id"]),
    message_id: String(raw["message_id"] ?? ""),
    aggregate_type: String(raw["aggregate_type"] ?? ""),
    aggregate_id: String(raw["aggregate_id"] ?? ""),
    topic: String(raw["topic"] ?? ""),
    key: (raw["key"] as string | null) ?? null,
    payload: raw["payload"] ?? null,
    headers,
    trace_id: (raw["trace_id"] as string | null) ?? null,
    status: Number(raw["status"] ?? 0),
    attempts: Number(raw["attempts"] ?? 0),
    next_retry_at: raw["next_retry_at"]
      ? new Date(raw["next_retry_at"] as string | number | Date)
      : null,
    created_at: raw["created_at"]
      ? new Date(raw["created_at"] as string | number | Date)
      : new Date(0),
    processed_at: raw["processed_at"]
      ? new Date(raw["processed_at"] as string | number | Date)
      : null,
  };
}

/** Deterministic serverId derived from PID so two reader processes on one host
 *  do not clash. Override via {@link BinlogReplicationConfig.serverId}. */
function deriveServerId(): number {
  const pid = typeof process !== "undefined" ? process.pid : 1;
  // Keep in the safe 1..2^32-1 range; bias well above real replica server-ids.
  return (1_000_000 + (pid % 1_000_000)) >>> 0;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
async function importZongji(): Promise<any> {
  try {
    // @vlasky/zongji is an optional peer dep — typed via a `@ts-ignore`
    // because users without the binlog relay should not need the type
    // declarations installed.
    // @ts-ignore -- optional peer dep, types not required for compilation
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const mod: any = await import("@vlasky/zongji");
    return mod.default ?? mod;
  } catch {
    throw new Error(
      'Binlog relay needs the "@vlasky/zongji" package. Run: npm i @vlasky/zongji',
    );
  }
}
