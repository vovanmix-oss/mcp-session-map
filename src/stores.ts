import { appendFile, mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { dirname } from 'node:path';
import {
  decodeEventId,
  encodeEventId,
  type EventId,
  type JsonRpcMessage,
  type SessionBinding,
  type SessionId,
  type SessionStreamStore,
  type StreamId,
} from './types.js';

export interface StoreConfig {
  defaultTtlMs?: number;
  maxEventsPerStream?: number;
  now?: () => number;
}

export interface FileWalStoreConfig extends StoreConfig {
  /** If true, skips any malformed NDJSON line anywhere in the WAL instead of only a torn final line. */
  ignoreCorruptLines?: boolean;
}

interface StoredEvent {
  seq: number;
  eventId: EventId;
  message: JsonRpcMessage;
  storedAtMs: number;
  expiresAtMs: number;
}

function validateStoreConfig(config: StoreConfig): { defaultTtlMs: number; maxEventsPerStream: number } {
  const defaultTtlMs = config.defaultTtlMs ?? 3_600_000;
  const maxEventsPerStream = config.maxEventsPerStream ?? 1024;
  if (!Number.isFinite(defaultTtlMs) || defaultTtlMs <= 0) {
    throw new RangeError(`defaultTtlMs must be a positive finite number, got ${defaultTtlMs}`);
  }
  if (!Number.isInteger(maxEventsPerStream) || maxEventsPerStream < 1) {
    throw new RangeError(`maxEventsPerStream must be a positive integer >= 1, got ${maxEventsPerStream}`);
  }
  return { defaultTtlMs, maxEventsPerStream };
}

export class MemorySessionEventStore implements SessionStreamStore {
  protected readonly defaultTtlMs: number;
  protected readonly maxEventsPerStream: number;
  protected readonly now: () => number;
  protected readonly streams = new Map<StreamId, { lastSeq: number; events: StoredEvent[] }>();
  protected readonly streamToBinding = new Map<StreamId, SessionBinding>();
  protected readonly sessionToStreams = new Map<SessionId, Set<StreamId>>();

  constructor(config: StoreConfig = {}) {
    const validated = validateStoreConfig(config);
    this.defaultTtlMs = validated.defaultTtlMs;
    this.maxEventsPerStream = validated.maxEventsPerStream;
    this.now = config.now ?? (() => Date.now());
  }

  protected detachStreamFromSession(sessionId: SessionId, streamId: StreamId): void {
    const prevSet = this.sessionToStreams.get(sessionId);
    if (!prevSet) return;
    prevSet.delete(streamId);
    if (prevSet.size === 0) {
      this.sessionToStreams.delete(sessionId);
    }
  }

  protected purgeExpired(): void {
    const t = this.now();
    for (const [sId, binding] of this.streamToBinding) {
      if (binding.expiresAtMs <= t) {
        this.streamToBinding.delete(sId);
        this.detachStreamFromSession(binding.sessionId, sId);
        this.streams.delete(sId);
      }
    }
    for (const [, entry] of this.streams) {
      entry.events = entry.events.filter((e) => e.expiresAtMs > t);
    }
  }

  async bindSessionStream(
    sessionId: SessionId,
    streamId: StreamId,
    options?: { workerOwner?: string; metadata?: Record<string, string>; ttlMs?: number },
  ): Promise<SessionBinding> {
    this.purgeExpired();
    const now = this.now();
    const ttl = options?.ttlMs ?? this.defaultTtlMs;
    const prev = this.streamToBinding.get(streamId);
    if (prev && prev.sessionId !== sessionId) {
      this.detachStreamFromSession(prev.sessionId, streamId);
    }
    const binding: SessionBinding = {
      sessionId,
      streamId,
      ...(options?.workerOwner ? { workerOwner: options.workerOwner } : {}),
      createdAtMs: prev?.createdAtMs ?? now,
      updatedAtMs: now,
      expiresAtMs: now + ttl,
      ...(options?.metadata ? { metadata: { ...options.metadata } } : {}),
    };
    this.streamToBinding.set(streamId, binding);
    let set = this.sessionToStreams.get(sessionId);
    if (!set) {
      set = new Set();
      this.sessionToStreams.set(sessionId, set);
    }
    set.add(streamId);
    return {
      ...binding,
      ...(binding.metadata ? { metadata: { ...binding.metadata } } : {}),
    };
  }

  async resolveSessionForStream(streamId: StreamId): Promise<SessionId | null> {
    this.purgeExpired();
    return this.streamToBinding.get(streamId)?.sessionId ?? null;
  }

  async listStreamsForSession(sessionId: SessionId): Promise<StreamId[]> {
    this.purgeExpired();
    return Array.from(this.sessionToStreams.get(sessionId) ?? []);
  }

  async revokeSession(sessionId: SessionId): Promise<void> {
    const streams = this.sessionToStreams.get(sessionId);
    if (streams) {
      for (const sId of streams) {
        const current = this.streamToBinding.get(sId);
        if (!current || current.sessionId === sessionId) {
          this.streamToBinding.delete(sId);
          this.streams.delete(sId);
        }
      }
      this.sessionToStreams.delete(sessionId);
    }
  }

  async getStreamIdForEventId(eventId: EventId): Promise<StreamId | undefined> {
    this.purgeExpired();
    try {
      const { streamId } = decodeEventId(eventId);
      const bucket = this.streams.get(streamId);
      return bucket && bucket.events.length > 0 ? streamId : undefined;
    } catch {
      return undefined;
    }
  }

  async storeEvent(streamId: StreamId, message: JsonRpcMessage | Record<string, unknown>): Promise<EventId> {
    this.purgeExpired();
    const now = this.now();
    let bucket = this.streams.get(streamId);
    if (!bucket) {
      bucket = { lastSeq: 0, events: [] };
      this.streams.set(streamId, bucket);
    }
    bucket.lastSeq += 1;
    const eventId = encodeEventId(streamId, bucket.lastSeq);
    bucket.events.push({
      seq: bucket.lastSeq,
      eventId,
      message: message as JsonRpcMessage,
      storedAtMs: now,
      expiresAtMs: now + this.defaultTtlMs,
    });
    if (bucket.events.length > this.maxEventsPerStream) {
      bucket.events.splice(0, bucket.events.length - this.maxEventsPerStream);
    }
    const b = this.streamToBinding.get(streamId);
    if (b) {
      b.updatedAtMs = now;
      b.expiresAtMs = now + this.defaultTtlMs;
    }
    return eventId;
  }

  async replayEventsAfter(
    lastEventId: EventId,
    options: { send: (eventId: EventId, message: JsonRpcMessage) => Promise<void> },
  ): Promise<StreamId> {
    this.purgeExpired();
    const { streamId, seq } = decodeEventId(lastEventId);
    const bucket = this.streams.get(streamId);
    if (!bucket) {
      return streamId;
    }
    for (const ev of bucket.events) {
      if (ev.seq > seq && ev.message && 'jsonrpc' in ev.message) {
        await options.send(ev.eventId, ev.message);
      }
    }
    return streamId;
  }
}

type WalRecord =
  | { op: 'bind'; binding: SessionBinding }
  | { op: 'event'; streamId: StreamId; event: StoredEvent }
  | { op: 'revoke'; sessionId: SessionId };

/**
 * Crash-safe append-only NDJSON WAL store allowing local or multi-worker processes sharing
 * a volume to recover full `sessionId <-> streamId` bindings and event buffers across restarts.
 */
export class FileWalSessionEventStore extends MemorySessionEventStore {
  private readonly walPath: string;
  private readonly ignoreCorruptLines: boolean;
  private loaded = false;
  private initPromise: Promise<void> | null = null;
  private writeQueue: Promise<void> = Promise.resolve();
  private skippedCorruptLines = 0;

  private enqueueWrite<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.writeQueue.then(fn, fn);
    this.writeQueue = next.then(() => undefined, () => undefined);
    return next;
  }

  constructor(walPath: string, config: FileWalStoreConfig = {}) {
    super(config);
    this.walPath = walPath;
    this.ignoreCorruptLines = config.ignoreCorruptLines ?? false;
  }

  getRecoveryStats(): { loaded: boolean; skippedCorruptLines: number } {
    return { loaded: this.loaded, skippedCorruptLines: this.skippedCorruptLines };
  }

  async init(): Promise<void> {
    if (this.loaded) return;
    if (this.initPromise) return this.initPromise;
    this.initPromise = this.loadWal().finally(() => {
      this.initPromise = null;
    });
    return this.initPromise;
  }

  private async loadWal(): Promise<void> {
    if (this.loaded) return;
    await mkdir(dirname(this.walPath), { recursive: true });
    if (existsSync(this.walPath)) {
      const content = await readFile(this.walPath, 'utf8');
      const rawLines = content.split('\n').filter((line) => line.trim().length > 0);
      for (let i = 0; i < rawLines.length; i += 1) {
        const line = rawLines[i]!;
        let rec: WalRecord;
        try {
          rec = JSON.parse(line) as WalRecord;
        } catch (err) {
          const isLastLine = i === rawLines.length - 1;
          if (isLastLine || this.ignoreCorruptLines) {
            this.skippedCorruptLines += 1;
            continue;
          }
          throw err;
        }
        if (rec.op === 'bind') {
          const prev = this.streamToBinding.get(rec.binding.streamId);
          if (prev && prev.sessionId !== rec.binding.sessionId) {
            this.detachStreamFromSession(prev.sessionId, rec.binding.streamId);
          }
          this.streamToBinding.set(rec.binding.streamId, rec.binding);
          let set = this.sessionToStreams.get(rec.binding.sessionId);
          if (!set) {
            set = new Set();
            this.sessionToStreams.set(rec.binding.sessionId, set);
          }
          set.add(rec.binding.streamId);
        } else if (rec.op === 'event') {
          let b = this.streams.get(rec.streamId);
          if (!b) {
            b = { lastSeq: 0, events: [] };
            this.streams.set(rec.streamId, b);
          }
          b.lastSeq = Math.max(b.lastSeq, rec.event.seq);
          if (!b.events.some((e) => e.seq === rec.event.seq)) {
            b.events.push(rec.event);
          }
          if (b.events.length > this.maxEventsPerStream) {
            b.events.splice(0, b.events.length - this.maxEventsPerStream);
          }
        } else if (rec.op === 'revoke') {
          await super.revokeSession(rec.sessionId);
        }
      }
      this.purgeExpired();
    }
    this.loaded = true;
  }

  override async bindSessionStream(
    sessionId: SessionId,
    streamId: StreamId,
    options?: { workerOwner?: string; metadata?: Record<string, string>; ttlMs?: number },
  ): Promise<SessionBinding> {
    await this.init();
    return await this.enqueueWrite(async () => {
      const b = await super.bindSessionStream(sessionId, streamId, options);
      await appendFile(this.walPath, JSON.stringify({ op: 'bind', binding: b } satisfies WalRecord) + '\n', 'utf8');
      return b;
    });
  }

  override async getStreamIdForEventId(eventId: EventId): Promise<StreamId | undefined> {
    await this.init();
    return await super.getStreamIdForEventId(eventId);
  }

  override async storeEvent(streamId: StreamId, message: JsonRpcMessage | Record<string, unknown>): Promise<EventId> {
    await this.init();
    return await this.enqueueWrite(async () => {
      const eventId = await super.storeEvent(streamId, message);
      const bucket = this.streams.get(streamId)!;
      const ev = bucket.events[bucket.events.length - 1]!;
      await appendFile(this.walPath, JSON.stringify({ op: 'event', streamId, event: ev } satisfies WalRecord) + '\n', 'utf8');
      return eventId;
    });
  }

  override async resolveSessionForStream(streamId: StreamId): Promise<SessionId | null> {
    await this.init();
    return await super.resolveSessionForStream(streamId);
  }

  override async listStreamsForSession(sessionId: SessionId): Promise<StreamId[]> {
    await this.init();
    return await super.listStreamsForSession(sessionId);
  }

  override async revokeSession(sessionId: SessionId): Promise<void> {
    await this.init();
    await this.enqueueWrite(async () => {
      await super.revokeSession(sessionId);
      await appendFile(this.walPath, JSON.stringify({ op: 'revoke', sessionId } satisfies WalRecord) + '\n', 'utf8');
    });
  }

  override async replayEventsAfter(
    lastEventId: EventId,
    options: { send: (eventId: EventId, message: JsonRpcMessage) => Promise<void> },
  ): Promise<StreamId> {
    await this.init();
    return await super.replayEventsAfter(lastEventId, options);
  }

  /**
   * Atomically compacts the WAL file, dropping expired sessions and evicted ring-buffer events.
   */
  async compact(): Promise<void> {
    await this.init();
    await this.enqueueWrite(async () => {
      this.purgeExpired();
      const lines: string[] = [];
      for (const binding of this.streamToBinding.values()) {
        lines.push(JSON.stringify({ op: 'bind', binding } satisfies WalRecord));
      }
      for (const [streamId, bucket] of this.streams) {
        for (const ev of bucket.events) {
          lines.push(JSON.stringify({ op: 'event', streamId, event: ev } satisfies WalRecord));
        }
      }
      const tmpPath = `${this.walPath}.compact.${process.pid}.${Date.now()}.tmp`;
      await writeFile(tmpPath, lines.length > 0 ? lines.join('\n') + '\n' : '', 'utf8');
      await rename(tmpPath, this.walPath);
    });
  }
}

export interface RedisCommandExecutor {
  exec(command: string, ...args: Array<string | number>): Promise<unknown>;
}

/**
 * Zero-dependency Redis/Valkey adapter (bring your own `ioredis`, `node-redis`, or Upstash client).
 */
export class RedisSessionEventStore implements SessionStreamStore {
  private readonly redis: RedisCommandExecutor;
  private readonly prefix: string;
  private readonly ttlSec: number;
  private readonly maxEventsPerStream: number;
  private readonly now: () => number;

  constructor(
    redis: RedisCommandExecutor,
    config: StoreConfig & { keyPrefix?: string } = {},
  ) {
    const validated = validateStoreConfig(config);
    this.redis = redis;
    this.prefix = config.keyPrefix ?? 'mcp:sessmap:';
    this.ttlSec = Math.max(1, Math.ceil(validated.defaultTtlMs / 1000));
    this.maxEventsPerStream = validated.maxEventsPerStream;
    this.now = config.now ?? (() => Date.now());
  }

  private streamBindingKey(streamId: StreamId): string {
    return `${this.prefix}stream:${streamId}:binding`;
  }

  private sessionSetKey(sessionId: SessionId): string {
    return `${this.prefix}session:${sessionId}:streams`;
  }

  private streamSeqKey(streamId: StreamId): string {
    return `${this.prefix}stream:${streamId}:seq`;
  }

  private streamEventsKey(streamId: StreamId): string {
    return `${this.prefix}stream:${streamId}:events`;
  }

  async bindSessionStream(
    sessionId: SessionId,
    streamId: StreamId,
    options?: { workerOwner?: string; metadata?: Record<string, string>; ttlMs?: number },
  ): Promise<SessionBinding> {
    const now = this.now();
    const ttlMs = options?.ttlMs ?? this.ttlSec * 1000;
    const ttlSec = Math.max(1, Math.ceil(ttlMs / 1000));

    const prevRaw = await this.redis.exec('GET', this.streamBindingKey(streamId));
    let createdAtMs = now;
    if (typeof prevRaw === 'string' && prevRaw) {
      try {
        const prev = JSON.parse(prevRaw) as SessionBinding;
        createdAtMs = prev.createdAtMs ?? now;
        if (prev.sessionId && prev.sessionId !== sessionId) {
          await this.redis.exec('SREM', this.sessionSetKey(prev.sessionId), streamId);
        }
      } catch {
        // Ignore corrupt prior binding JSON and overwrite cleanly
      }
    }

    const binding: SessionBinding = {
      sessionId,
      streamId,
      ...(options?.workerOwner ? { workerOwner: options.workerOwner } : {}),
      createdAtMs,
      updatedAtMs: now,
      expiresAtMs: now + ttlMs,
      ...(options?.metadata ? { metadata: options.metadata } : {}),
    };
    await this.redis.exec('SET', this.streamBindingKey(streamId), JSON.stringify(binding), 'EX', ttlSec);
    await this.redis.exec('SADD', this.sessionSetKey(sessionId), streamId);
    await this.redis.exec('EXPIRE', this.sessionSetKey(sessionId), ttlSec);
    return binding;
  }

  async resolveSessionForStream(streamId: StreamId): Promise<SessionId | null> {
    const raw = await this.redis.exec('GET', this.streamBindingKey(streamId));
    if (typeof raw !== 'string' || !raw) return null;
    const parsed = JSON.parse(raw) as SessionBinding;
    return parsed.sessionId;
  }

  async listStreamsForSession(sessionId: SessionId): Promise<StreamId[]> {
    const members = await this.redis.exec('SMEMBERS', this.sessionSetKey(sessionId));
    return Array.isArray(members) ? members.map(String) : [];
  }

  async revokeSession(sessionId: SessionId): Promise<void> {
    const streams = await this.listStreamsForSession(sessionId);
    for (const sId of streams) {
      const owner = await this.resolveSessionForStream(sId);
      if (!owner || owner === sessionId) {
        await this.redis.exec('DEL', this.streamBindingKey(sId), this.streamSeqKey(sId), this.streamEventsKey(sId));
      }
    }
    await this.redis.exec('DEL', this.sessionSetKey(sessionId));
  }

  async getStreamIdForEventId(eventId: EventId): Promise<StreamId | undefined> {
    try {
      const { streamId } = decodeEventId(eventId);
      const exists = Number(await this.redis.exec('EXISTS', this.streamSeqKey(streamId)));
      return exists > 0 ? streamId : undefined;
    } catch {
      return undefined;
    }
  }

  async storeEvent(streamId: StreamId, message: JsonRpcMessage | Record<string, unknown>): Promise<EventId> {
    const seqNum = Number(await this.redis.exec('INCR', this.streamSeqKey(streamId)));
    const eventId = encodeEventId(streamId, seqNum);
    const entry = JSON.stringify({ seq: seqNum, eventId, message });
    await this.redis.exec('ZADD', this.streamEventsKey(streamId), seqNum, entry);
    if (seqNum > this.maxEventsPerStream) {
      await this.redis.exec('ZREMRANGEBYSCORE', this.streamEventsKey(streamId), '-inf', seqNum - this.maxEventsPerStream);
    }
    await this.redis.exec('EXPIRE', this.streamSeqKey(streamId), this.ttlSec);
    await this.redis.exec('EXPIRE', this.streamEventsKey(streamId), this.ttlSec);
    return eventId;
  }

  async replayEventsAfter(
    lastEventId: EventId,
    options: { send: (eventId: EventId, message: JsonRpcMessage) => Promise<void> },
  ): Promise<StreamId> {
    const { streamId, seq } = decodeEventId(lastEventId);
    const rows = await this.redis.exec('ZRANGEBYSCORE', this.streamEventsKey(streamId), `(${seq}`, '+inf');
    if (Array.isArray(rows)) {
      for (const raw of rows) {
        const parsed = JSON.parse(String(raw)) as { eventId: EventId; message: JsonRpcMessage };
        if (parsed.message && 'jsonrpc' in parsed.message) {
          await options.send(parsed.eventId, parsed.message);
        }
      }
    }
    return streamId;
  }
}

export type SqlDialect = 'sqlite' | 'postgres';

export interface SqlExecutor {
  query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<T[]>;
  execute(sql: string, params?: unknown[]): Promise<void>;
}

export interface SqlStoreConfig extends StoreConfig {
  dialect?: SqlDialect;
  tablePrefix?: string;
}

/**
 * Zero-dependency SQL adapter (bring your own `node:sqlite`, `better-sqlite3`, `pg`, or `postgres` executor).
 */
export class SqlSessionEventStore implements SessionStreamStore {
  private readonly sql: SqlExecutor;
  private readonly dialect: SqlDialect;
  private readonly bindingsTable: string;
  private readonly eventsTable: string;
  private readonly defaultTtlMs: number;
  private readonly maxEventsPerStream: number;
  private readonly now: () => number;
  private schemaReady = false;
  private schemaPromise: Promise<void> | null = null;
  private writeQueue: Promise<void> = Promise.resolve();

  private enqueueWrite<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.writeQueue.then(fn, fn);
    this.writeQueue = next.then(() => undefined, () => undefined);
    return next;
  }

  constructor(sql: SqlExecutor, config: SqlStoreConfig = {}) {
    const validated = validateStoreConfig(config);
    const rawPrefix = config.tablePrefix ?? 'mcp_';
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(rawPrefix)) {
      throw new RangeError(`tablePrefix must be a valid SQL identifier prefix, got '${rawPrefix}'`);
    }
    this.sql = sql;
    this.dialect = config.dialect ?? 'sqlite';
    this.bindingsTable = `${rawPrefix}session_bindings`;
    this.eventsTable = `${rawPrefix}stream_events`;
    this.defaultTtlMs = validated.defaultTtlMs;
    this.maxEventsPerStream = validated.maxEventsPerStream;
    this.now = config.now ?? (() => Date.now());
  }

  private p(index: number): string {
    return this.dialect === 'postgres' ? `$${index}` : '?';
  }

  async ensureSchema(): Promise<void> {
    if (this.schemaReady) return;
    if (this.schemaPromise) return this.schemaPromise;
    this.schemaPromise = (async () => {
      await this.sql.execute(
        `CREATE TABLE IF NOT EXISTS ${this.bindingsTable} (` +
          `stream_id TEXT PRIMARY KEY, ` +
          `session_id TEXT NOT NULL, ` +
          `worker_owner TEXT, ` +
          `metadata_json TEXT, ` +
          `created_at_ms BIGINT NOT NULL, ` +
          `updated_at_ms BIGINT NOT NULL, ` +
          `expires_at_ms BIGINT NOT NULL` +
          `)`,
      );
      await this.sql.execute(
        `CREATE INDEX IF NOT EXISTS idx_${this.bindingsTable}_session ON ${this.bindingsTable} (session_id)`,
      );
      await this.sql.execute(
        `CREATE TABLE IF NOT EXISTS ${this.eventsTable} (` +
          `stream_id TEXT NOT NULL, ` +
          `seq BIGINT NOT NULL, ` +
          `event_id TEXT NOT NULL, ` +
          `message_json TEXT NOT NULL, ` +
          `stored_at_ms BIGINT NOT NULL, ` +
          `expires_at_ms BIGINT NOT NULL, ` +
          `PRIMARY KEY (stream_id, seq)` +
          `)`,
      );
      this.schemaReady = true;
    })().finally(() => {
      this.schemaPromise = null;
    });
    return this.schemaPromise;
  }

  async purgeExpired(): Promise<void> {
    await this.ensureSchema();
    const t = this.now();
    await this.sql.execute(`DELETE FROM ${this.bindingsTable} WHERE expires_at_ms <= ${this.p(1)}`, [t]);
    await this.sql.execute(`DELETE FROM ${this.eventsTable} WHERE expires_at_ms <= ${this.p(1)}`, [t]);
  }

  async bindSessionStream(
    sessionId: SessionId,
    streamId: StreamId,
    options?: { workerOwner?: string; metadata?: Record<string, string>; ttlMs?: number },
  ): Promise<SessionBinding> {
    await this.purgeExpired();
    const now = this.now();
    const ttl = options?.ttlMs ?? this.defaultTtlMs;
    const existing = await this.sql.query<{ created_at_ms: number }>(
      `SELECT created_at_ms FROM ${this.bindingsTable} WHERE stream_id = ${this.p(1)}`,
      [streamId],
    );
    const createdAtMs = existing.length > 0 ? Number(existing[0]!.created_at_ms) : now;
    const expiresAtMs = now + ttl;
    const metadataJson = options?.metadata ? JSON.stringify(options.metadata) : null;

    await this.sql.execute(
      `INSERT INTO ${this.bindingsTable} (stream_id, session_id, worker_owner, metadata_json, created_at_ms, updated_at_ms, expires_at_ms) ` +
        `VALUES (${this.p(1)}, ${this.p(2)}, ${this.p(3)}, ${this.p(4)}, ${this.p(5)}, ${this.p(6)}, ${this.p(7)}) ` +
        `ON CONFLICT(stream_id) DO UPDATE SET ` +
        `session_id = excluded.session_id, ` +
        `worker_owner = excluded.worker_owner, ` +
        `metadata_json = excluded.metadata_json, ` +
        `updated_at_ms = excluded.updated_at_ms, ` +
        `expires_at_ms = excluded.expires_at_ms`,
      [streamId, sessionId, options?.workerOwner ?? null, metadataJson, createdAtMs, now, expiresAtMs],
    );

    return {
      sessionId,
      streamId,
      ...(options?.workerOwner ? { workerOwner: options.workerOwner } : {}),
      createdAtMs,
      updatedAtMs: now,
      expiresAtMs,
      ...(options?.metadata ? { metadata: options.metadata } : {}),
    };
  }

  async resolveSessionForStream(streamId: StreamId): Promise<SessionId | null> {
    await this.purgeExpired();
    const rows = await this.sql.query<{ session_id: string }>(
      `SELECT session_id FROM ${this.bindingsTable} WHERE stream_id = ${this.p(1)} AND expires_at_ms > ${this.p(2)}`,
      [streamId, this.now()],
    );
    return rows.length > 0 ? String(rows[0]!.session_id) : null;
  }

  async listStreamsForSession(sessionId: SessionId): Promise<StreamId[]> {
    await this.purgeExpired();
    const rows = await this.sql.query<{ stream_id: string }>(
      `SELECT stream_id FROM ${this.bindingsTable} WHERE session_id = ${this.p(1)} AND expires_at_ms > ${this.p(2)} ORDER BY stream_id ASC`,
      [sessionId, this.now()],
    );
    return rows.map((r) => String(r.stream_id));
  }

  async revokeSession(sessionId: SessionId): Promise<void> {
    await this.ensureSchema();
    const rows = await this.sql.query<{ stream_id: string }>(
      `SELECT stream_id FROM ${this.bindingsTable} WHERE session_id = ${this.p(1)}`,
      [sessionId],
    );
    for (const r of rows) {
      await this.sql.execute(`DELETE FROM ${this.eventsTable} WHERE stream_id = ${this.p(1)}`, [r.stream_id]);
    }
    await this.sql.execute(`DELETE FROM ${this.bindingsTable} WHERE session_id = ${this.p(1)}`, [sessionId]);
  }

  async getStreamIdForEventId(eventId: EventId): Promise<StreamId | undefined> {
    await this.purgeExpired();
    try {
      const { streamId } = decodeEventId(eventId);
      const rows = await this.sql.query<{ found: number }>(
        `SELECT 1 AS found FROM ${this.eventsTable} WHERE stream_id = ${this.p(1)} AND expires_at_ms > ${this.p(2)} LIMIT 1`,
        [streamId, this.now()],
      );
      return rows.length > 0 ? streamId : undefined;
    } catch {
      return undefined;
    }
  }

  async storeEvent(streamId: StreamId, message: JsonRpcMessage | Record<string, unknown>): Promise<EventId> {
    return await this.enqueueWrite(async () => {
      await this.purgeExpired();
      const now = this.now();
      const expiresAtMs = now + this.defaultTtlMs;
      const rows = await this.sql.query<{ max_seq: number | null }>(
        `SELECT MAX(seq) AS max_seq FROM ${this.eventsTable} WHERE stream_id = ${this.p(1)}`,
        [streamId],
      );
      const nextSeq = (rows.length > 0 && rows[0]!.max_seq != null ? Number(rows[0]!.max_seq) : 0) + 1;
      const eventId = encodeEventId(streamId, nextSeq);

      await this.sql.execute(
        `INSERT INTO ${this.eventsTable} (stream_id, seq, event_id, message_json, stored_at_ms, expires_at_ms) ` +
          `VALUES (${this.p(1)}, ${this.p(2)}, ${this.p(3)}, ${this.p(4)}, ${this.p(5)}, ${this.p(6)})`,
        [streamId, nextSeq, eventId, JSON.stringify(message), now, expiresAtMs],
      );

      if (nextSeq > this.maxEventsPerStream) {
        await this.sql.execute(
          `DELETE FROM ${this.eventsTable} WHERE stream_id = ${this.p(1)} AND seq <= ${this.p(2)}`,
          [streamId, nextSeq - this.maxEventsPerStream],
        );
      }

      await this.sql.execute(
        `UPDATE ${this.bindingsTable} SET updated_at_ms = ${this.p(1)}, expires_at_ms = ${this.p(2)} WHERE stream_id = ${this.p(3)}`,
        [now, expiresAtMs, streamId],
      );

      return eventId;
    });
  }

  async replayEventsAfter(
    lastEventId: EventId,
    options: { send: (eventId: EventId, message: JsonRpcMessage) => Promise<void> },
  ): Promise<StreamId> {
    await this.purgeExpired();
    const { streamId, seq } = decodeEventId(lastEventId);
    const rows = await this.sql.query<{ event_id: string; message_json: string }>(
      `SELECT event_id, message_json FROM ${this.eventsTable} ` +
        `WHERE stream_id = ${this.p(1)} AND seq > ${this.p(2)} AND expires_at_ms > ${this.p(3)} ORDER BY seq ASC`,
      [streamId, seq, this.now()],
    );
    for (const r of rows) {
      const msg = JSON.parse(String(r.message_json)) as JsonRpcMessage;
      if (msg && 'jsonrpc' in msg) {
        await options.send(String(r.event_id), msg);
      }
    }
    return streamId;
  }
}
