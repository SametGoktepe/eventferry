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
import { rowToRecord, type OutboxRow } from "./row.js";

/** Connection + slot/publication settings for the WAL stream. */
export interface ReplicationConfig {
  /** A replication-capable connection (e.g. a connection string). */
  connectionString: string;
  /** Persistent logical replication slot name. Created if absent. */
  slot: string;
  /** Publication name (see createPublicationSql). */
  publication: string;
  /** Outbox table to capture. Default "outbox". */
  table?: string;
}

export interface PostgresStreamingRelayOptions {
  /** Outbox store. Construct with `{ claimFailedOnly: true }` so the internal
   *  retry loop only drains failures (pending rows are owned by the stream). */
  store: OutboxStore;
  publisher: Publisher;
  replication: ReplicationConfig;
  retry?: Partial<RetryConfig>;
  dlq?: DlqConfig;
  serializer?: Serializer;
  logger?: Logger;
  hooks?: RelayHooks;
  /** Poll interval (ms) for the internal failed-row retry loop. Default 5000. */
  failedPollIntervalMs?: number;
  /** Mark happy-path rows done (status=2) after publish. Default true. */
  markPublished?: boolean;
  /** Max rows published per chunk within a committed transaction. Default 100. */
  batchSize?: number;
}

/** A decoded INSERT on the outbox table, with the WAL position it occurred at. */
export interface DecodedInsert {
  readonly lsn: string;
  readonly row: OutboxRow;
}

export interface ReplicationStreamHandlers {
  onInsert: (insert: DecodedInsert) => void;
  onCommit: (lsn: string) => void | Promise<void>;
  onError: (err: Error) => void;
  /** Server keepalive that requests a reply (else wal_sender_timeout drops us). */
  onKeepalive: (lsn: string) => void | Promise<void>;
}

/** The WAL source the streaming relay consumes. Implemented over
 *  pg-logical-replication; swappable for tests. */
export interface ReplicationStream {
  start(handlers: ReplicationStreamHandlers): Promise<void>;
  acknowledge(lsn: string): Promise<void>;
  stop(): Promise<void>;
}

/**
 * Publishes outbox events straight from the Postgres WAL (logical replication),
 * with no claim query on the happy path. Failures are demoted to `failed` and
 * drained by an internal claim-based retry loop (the core `Relay` over a
 * `claimFailedOnly` store), reusing the existing backoff / DLQ / dead handling.
 *
 * At-least-once: a commit's LSN is acknowledged only after its batch's side
 * effects commit, so a crash re-streams and re-publishes (a duplicate idempotent
 * consumers absorb). Ordering is best-effort per aggregate — a retried failure
 * lands after later same-aggregate rows; use the polling relay for strict order.
 */
export class PostgresStreamingRelay {
  private readonly store: OutboxStore;
  private readonly publisher: Publisher;
  private readonly serializer: Serializer;
  private readonly log: Logger;
  private readonly hooks: RelayHooks;
  private readonly replication: ReplicationConfig;
  private readonly markPublished: boolean;
  private readonly batchSize: number;
  private readonly retryRelay: Relay;

  private stream: ReplicationStream | null = null;
  private buffer: DecodedInsert[] = [];
  private tail: Promise<void> = Promise.resolve();
  private inFlight = 0;
  private lastAckedLsn = "0/0";
  private running = false;
  // Bumped whenever the stream is replaced: events and queued batches from an
  // older stream are dropped, so nothing past a failed commit is acknowledged.
  private generation = 0;
  private restartTimer: ReturnType<typeof setTimeout> | null = null;
  private restartDelayMs = 0;
  /** First restart delay; doubles per consecutive failure up to 30 s. */
  protected readonly streamRestartBaseMs: number = 1000;

  constructor(opts: PostgresStreamingRelayOptions) {
    this.store = opts.store;
    this.publisher = opts.publisher;
    this.serializer = opts.serializer ?? new JsonSerializer();
    this.log = opts.logger ?? new ConsoleLogger();
    this.hooks = opts.hooks ?? {};
    this.replication = opts.replication;
    this.markPublished = opts.markPublished ?? true;
    this.batchSize = opts.batchSize ?? 100;

    // Internal failed-only retry loop: owns publisher connect/disconnect and
    // reuses the engine's retry/backoff/DLQ/dead/reaper for demoted rows.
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
    await this.retryRelay.start(); // connects publisher + starts the failed-only loop
    await this.openStream();
    this.log.info("streaming relay started", { slot: this.replication.slot });
  }

  /** Open a fresh WAL stream; it resumes from the slot's confirmed_flush_lsn. */
  private async openStream(): Promise<void> {
    const gen = ++this.generation;
    const live = () => this.running && gen === this.generation;
    this.buffer = [];
    const stream = this.createReplicationStream();
    this.stream = stream;
    await stream.start({
      onInsert: (insert) => {
        if (live()) this.buffer.push(insert);
      },
      onCommit: (lsn) => {
        if (!live()) return;
        const batch = this.buffer;
        this.buffer = [];
        this.inFlight++;
        this.tail = this.tail.then(() => this.processBatch(batch, lsn, gen));
        return this.tail;
      },
      onError: (err) => {
        if (!live()) return; // the same drop is often reported twice
        this.log.error("replication stream error; restarting", {
          error: err.message,
        });
        this.safeHook(() => this.hooks.onError?.(err));
        this.restartStream();
      },
      onKeepalive: (lsn) => (live() ? this.answerKeepalive(lsn) : undefined),
    });
    // stop() or a restart raced this start: don't leave the stream running.
    if (!live()) await stream.stop();
  }

  /**
   * Replace the stream after an error or a failed batch. A fresh stream starts
   * at the slot's confirmed_flush_lsn, so every unacknowledged commit (the
   * failed one included) is streamed again. Resubscribing the old service
   * would resume from its last *received* LSN and skip them for good.
   */
  private restartStream(): void {
    if (!this.running || this.restartTimer) return;
    this.generation++; // invalidate the old stream's handlers and queued batches
    this.buffer = [];
    const old = this.stream;
    this.stream = null;
    void old?.stop().catch((e: unknown) =>
      this.log.warn("stopping replaced stream failed", { error: String(e) }),
    );
    this.restartDelayMs = Math.min(
      this.restartDelayMs ? this.restartDelayMs * 2 : this.streamRestartBaseMs,
      30_000,
    );
    this.restartTimer = setTimeout(() => {
      this.restartTimer = null;
      if (!this.running) return;
      this.openStream().catch((err: unknown) => {
        this.log.error("reopening replication stream failed", {
          error: err instanceof Error ? err.message : String(err),
        });
        this.restartStream();
      });
    }, this.restartDelayMs);
  }

  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    if (this.restartTimer) clearTimeout(this.restartTimer);
    this.restartTimer = null;
    await this.stream?.stop();
    await this.tail; // drain any in-flight batch
    await this.retryRelay.stop(); // stops the loop + disconnects publisher
    this.log.info("streaming relay stopped");
  }

  /**
   * Reply to a server keepalive. When nothing is buffered, in flight or failed,
   * confirm the keepalive LSN so the slot (and WAL retention) advances while
   * the outbox is idle; otherwise re-send the last acknowledged LSN.
   */
  private async answerKeepalive(lsn: string): Promise<void> {
    const idle = this.buffer.length === 0 && this.inFlight === 0;
    if (idle) this.lastAckedLsn = lsn;
    await this.stream?.acknowledge(this.lastAckedLsn);
  }

  /** Build the WAL stream. Overridable as a test seam. */
  protected createReplicationStream(): ReplicationStream {
    return createPgLogicalStream(this.replication);
  }

  private async processBatch(
    batch: DecodedInsert[],
    lsn: string,
    gen: number,
  ): Promise<void> {
    try {
      if (gen !== this.generation) return; // stream replaced: re-streamed later
      for (let i = 0; i < batch.length; i += this.batchSize) {
        await this.publishChunk(batch.slice(i, i + this.batchSize));
      }
      if (gen !== this.generation) return;
      await this.stream?.acknowledge(lsn);
      this.lastAckedLsn = lsn;
      this.restartDelayMs = 0;
    } catch (err) {
      // A failure here (e.g. a DB write while demoting) must NOT advance the
      // LSN, and neither may any later commit: restart from confirmed_flush.
      const error = err instanceof Error ? err : new Error(String(err));
      this.log.error("streaming batch failed; restarting the stream", {
        error: error.message,
      });
      this.safeHook(() => this.hooks.onError?.(error));
      if (gen === this.generation) this.restartStream();
    } finally {
      this.inFlight--;
    }
  }

  /** Hooks are observers: a throwing one must not fail (and endlessly replay) a batch. */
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
    const built = await Promise.all(
      records.map((r) =>
        buildPublishable(r, this.serializer).then(
          (message) => ({ record: r, message, error: null }),
          (err: unknown) => ({
            record: r,
            message: null,
            error: err instanceof Error ? err : new Error(String(err)),
          }),
        ),
      ),
    );
    // A record that cannot be serialized would fail (and replay) the whole
    // commit forever: demote it so the retry loop dead-letters it as poison.
    for (const { record, error } of built) {
      if (!error) continue;
      await this.store.markFailed(record.id, null, "failed");
      this.safeHook(() => this.hooks.onFailed?.(record, error, true));
    }
    const messages = built.flatMap((b) => (b.message ? [b.message] : []));
    const results = messages.length > 0 ? await this.publisher.publish(messages) : [];
    const byId = new Map(records.map((r) => [r.id, r]));

    const succeeded: string[] = [];
    for (const result of results) {
      const record = byId.get(result.recordId);
      if (!record) continue;
      if (result.ok) {
        succeeded.push(record.id);
        this.safeHook(() => this.hooks.onPublished?.(result));
      } else {
        // Demote to failed (due now); the internal retry loop owns backoff/DLQ.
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

/** Real WAL stream backed by pg-logical-replication + pgoutput. Covered by the
 *  integration suite (it needs a live Postgres); unit tests use a fake stream. */
function createPgLogicalStream(config: ReplicationConfig): ReplicationStream {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  let service: any = null;
  let stopped = false;
  // Unquoted identifiers fold to lower case; pgoutput reports the folded name.
  const table = (config.table ?? "outbox").toLowerCase();

  return {
    async start(handlers: ReplicationStreamHandlers): Promise<void> {
      await ensureSlot(config.connectionString, config.slot);
      const mod = await importPgLogical();
      service = new mod.LogicalReplicationService(
        { connectionString: config.connectionString },
        { acknowledge: { auto: false, timeoutSeconds: 0 } },
      );
      const plugin = new mod.PgoutputPlugin({
        protoVersion: 2,
        publicationNames: [config.publication.toLowerCase()],
      });
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      service.on("data", (lsn: string, msg: any) => {
        if (msg?.tag === "insert" && msg?.relation?.name === table) {
          handlers.onInsert({ lsn, row: normalizeRow(msg.new) });
        } else if (msg?.tag === "commit") {
          void handlers.onCommit(lsn);
        }
      });
      service.on(
        "heartbeat",
        (lsn: string, _timestamp: number, shouldRespond: boolean) => {
          if (!shouldRespond || stopped) return;
          Promise.resolve(handlers.onKeepalive(lsn)).catch((e: Error) =>
            handlers.onError(e),
          );
        },
      );
      // The relay replaces the whole stream on error; resubscribing this
      // service would resume from its last received LSN and skip unacked work.
      service.on("error", (err: Error) => {
        if (!stopped) handlers.onError(err);
      });
      service
        .subscribe(plugin, config.slot)
        .catch((e: Error) => {
          if (!stopped) handlers.onError(e);
        });
    },
    async acknowledge(lsn: string): Promise<void> {
      if (service) await service.acknowledge(lsn);
    },
    async stop(): Promise<void> {
      stopped = true;
      if (service) await service.stop();
    },
  };
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
function normalizeRow(raw: any): OutboxRow {
  const json = (v: unknown) =>
    typeof v === "string" ? JSON.parse(v) : v;
  return {
    id: String(raw.id),
    message_id: raw.message_id,
    aggregate_type: raw.aggregate_type,
    aggregate_id: raw.aggregate_id,
    topic: raw.topic,
    key: raw.key ?? null,
    payload: json(raw.payload),
    headers: (json(raw.headers) as Record<string, string>) ?? {},
    trace_id: raw.trace_id ?? null,
    status: Number(raw.status),
    attempts: Number(raw.attempts),
    next_retry_at: raw.next_retry_at ? new Date(raw.next_retry_at) : null,
    created_at: raw.created_at ? new Date(raw.created_at) : new Date(0),
    processed_at: raw.processed_at ? new Date(raw.processed_at) : null,
  };
}

/** Create the persistent pgoutput slot if it does not already exist. */
async function ensureSlot(
  connectionString: string,
  slot: string,
): Promise<void> {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const pg: any = await import("pg");
  const client = new pg.Client({ connectionString });
  await client.connect();
  try {
    const existing = await client.query(
      "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1",
      [slot],
    );
    if (existing.rows.length === 0) {
      await client.query(
        "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
        [slot],
      );
    }
  } finally {
    await client.end();
  }
}

async function importPgLogical(): Promise<{
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  LogicalReplicationService: any;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  PgoutputPlugin: any;
}> {
  try {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    return (await import("pg-logical-replication")) as any;
  } catch {
    throw new Error(
      'Streaming relay needs the "pg-logical-replication" package. Run: npm i pg-logical-replication',
    );
  }
}
