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

interface StoredEvent {
  seq: number;
  eventId: EventId;
  message: JsonRpcMessage;
  storedAtMs: number;
  expiresAtMs: number;
}

export class MemorySessionEventStore implements SessionStreamStore {
  protected readonly defaultTtlMs: number;
  protected readonly maxEventsPerStream: number;
  protected readonly now: () => number;
  protected readonly streams = new Map<StreamId, { lastSeq: number; events: StoredEvent[] }>();
  protected readonly streamToBinding = new Map<StreamId, SessionBinding>();
  protected readonly sessionToStreams = new Map<SessionId, Set<StreamId>>();

  constructor(config: StoreConfig = {}) {
    this.defaultTtlMs = config.defaultTtlMs ?? 3_600_000;
    this.maxEventsPerStream = config.maxEventsPerStream ?? 1024;
    this.now = config.now ?? (() => Date.now());
  }

  protected purgeExpired(): void {
    const t = this.now();
    for (const [sId, binding] of this.streamToBinding) {
      if (binding.expiresAtMs <= t) {
        this.streamToBinding.delete(sId);
        this.sessionToStreams.get(binding.sessionId)?.delete(sId);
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
    const binding: SessionBinding = {
      sessionId,
      streamId,
      ...(options?.workerOwner ? { workerOwner: options.workerOwner } : {}),
      createdAtMs: prev?.createdAtMs ?? now,
      updatedAtMs: now,
      expiresAtMs: now + ttl,
      ...(options?.metadata ? { metadata: options.metadata } : {}),
    };
    this.streamToBinding.set(streamId, binding);
    let set = this.sessionToStreams.get(sessionId);
    if (!set) {
      set = new Set();
      this.sessionToStreams.set(sessionId, set);
    }
    set.add(streamId);
    return binding;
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
        this.streamToBinding.delete(sId);
        this.streams.delete(sId);
      }
      this.sessionToStreams.delete(sessionId);
    }
  }

  async getStreamIdForEventId(eventId: EventId): Promise<StreamId | undefined> {
    this.purgeExpired();
    try {
      const { streamId } = decodeEventId(eventId);
      return this.streams.has(streamId) ? streamId : undefined;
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
  private loaded = false;

  constructor(walPath: string, config: StoreConfig = {}) {
    super(config);
    this.walPath = walPath;
  }

  async init(): Promise<void> {
    if (this.loaded) return;
    await mkdir(dirname(this.walPath), { recursive: true });
    if (existsSync(this.walPath)) {
      const content = await readFile(this.walPath, 'utf8');
      for (const line of content.split('\n')) {
        if (!line.trim()) continue;
        const rec = JSON.parse(line) as WalRecord;
        if (rec.op === 'bind') {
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
          b.events.push(rec.event);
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

  private async appendRecord(rec: WalRecord): Promise<void> {
    await this.init();
    await appendFile(this.walPath, JSON.stringify(rec) + '\n', 'utf8');
  }

  override async bindSessionStream(
    sessionId: SessionId,
    streamId: StreamId,
    options?: { workerOwner?: string; metadata?: Record<string, string>; ttlMs?: number },
  ): Promise<SessionBinding> {
    await this.init();
    const b = await super.bindSessionStream(sessionId, streamId, options);
    await this.appendRecord({ op: 'bind', binding: b });
    return b;
  }

  override async getStreamIdForEventId(eventId: EventId): Promise<StreamId | undefined> {
    await this.init();
    return await super.getStreamIdForEventId(eventId);
  }

  override async storeEvent(streamId: StreamId, message: JsonRpcMessage | Record<string, unknown>): Promise<EventId> {
    await this.init();
    const eventId = await super.storeEvent(streamId, message);
    const bucket = this.streams.get(streamId)!;
    const ev = bucket.events[bucket.events.length - 1]!;
    await this.appendRecord({ op: 'event', streamId, event: ev });
    return eventId;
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
    await super.revokeSession(sessionId);
    await this.appendRecord({ op: 'revoke', sessionId });
  }

  override async replayEventsAfter(
    lastEventId: EventId,
    options: { send: (eventId: EventId, message: JsonRpcMessage) => Promise<void> },
  ): Promise<StreamId> {
    await this.init();
    return await super.replayEventsAfter(lastEventId, options);
  }

  async compact(): Promise<void> {
    await this.init();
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
    const tmp = `${this.walPath}.compact.tmp`;
    await writeFile(tmp, lines.length > 0 ? lines.join('\n') + '\n' : '', 'utf8');
    await rename(tmp, this.walPath);
  }
}

/**
 * Pluggable Redis / Valkey command executor interface (works directly with ioredis.call,
 * node-redis sendCommand, Upstash REST, or custom RESP2 clients).
 */
export interface RedisCommandExecutor {
  exec(command: string, ...args: (string | number)[]): Promise<unknown>;
}

export class RedisSessionEventStore implements SessionStreamStore {
  private readonly redis: RedisCommandExecutor;
  private readonly prefix: string;
  private readonly ttlSec: number;
  private readonly maxEventsPerStream: number;

  constructor(
    redis: RedisCommandExecutor,
    options: { keyPrefix?: string; defaultTtlSec?: number; maxEventsPerStream?: number } = {},
  ) {
    this.redis = redis;
    this.prefix = options.keyPrefix ?? 'mcp:sm:';
    this.ttlSec = options.defaultTtlSec ?? 3600;
    this.maxEventsPerStream = options.maxEventsPerStream ?? 1024;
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
    const now = Date.now();
    const ttlSec = options?.ttlMs ? Math.max(1, Math.ceil(options.ttlMs / 1000)) : this.ttlSec;
    const binding: SessionBinding = {
      sessionId,
      streamId,
      ...(options?.workerOwner ? { workerOwner: options.workerOwner } : {}),
      createdAtMs: now,
      updatedAtMs: now,
      expiresAtMs: now + ttlSec * 1000,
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
      await this.redis.exec('DEL', this.streamBindingKey(sId), this.streamSeqKey(sId), this.streamEventsKey(sId));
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
        await options.send(parsed.eventId, parsed.message);
      }
    }
    return streamId;
  }
}
