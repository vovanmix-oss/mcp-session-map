import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  FileWalSessionEventStore,
  MemorySessionEventStore,
  RedisSessionEventStore,
  decodeEventId,
  encodeEventId,
  type JsonRpcMessage,
  type RedisCommandExecutor,
} from '../src/index.js';

test('encodeEventId/decodeEventId O(1) self-routing and MemorySessionEventStore ring-buffer + TTL expiry', async () => {
  let clock = 1_000_000;
  const store = new MemorySessionEventStore({
    defaultTtlMs: 5000,
    maxEventsPerStream: 3,
    now: () => clock,
  });

  await store.bindSessionStream('sess-alpha', 'stream-get-1', { workerOwner: 'pod-a' });
  await store.bindSessionStream('sess-alpha', 'stream-post-2', { workerOwner: 'pod-b' });

  assert.equal(await store.resolveSessionForStream('stream-post-2'), 'sess-alpha');
  assert.deepEqual((await store.listStreamsForSession('sess-alpha')).sort(), ['stream-get-1', 'stream-post-2']);

  const e1 = await store.storeEvent('stream-post-2', { jsonrpc: '2.0', method: 'notifications/progress', params: { step: 1 } });
  const e2 = await store.storeEvent('stream-post-2', { jsonrpc: '2.0', method: 'notifications/progress', params: { step: 2 } });
  const e3 = await store.storeEvent('stream-post-2', { jsonrpc: '2.0', method: 'notifications/progress', params: { step: 3 } });
  const e4 = await store.storeEvent('stream-post-2', { jsonrpc: '2.0', id: 1, result: { done: true } });

  assert.deepEqual(decodeEventId(e2), { streamId: 'stream-post-2', seq: 2 });
  void e1;
  void e3;
  void e4;

  const replayed: JsonRpcMessage[] = [];
  const recoveredStream = await store.replayEventsAfter(e2, {
    send: async (_id, msg) => {
      replayed.push(msg);
    },
  });
  assert.equal(recoveredStream, 'stream-post-2');
  assert.equal(replayed.length, 2); // step 3 and final result (e1 evicted by ring-buffer max=3)

  // Advance clock past TTL -> auto-purged
  clock += 10_000;
  assert.equal(await store.resolveSessionForStream('stream-post-2'), null);
});

test('FileWalSessionEventStore recovers session bindings and replays events across stateless worker restart', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'mcp-wal-'));
  try {
    const walFile = join(dir, 'events.wal.ndjson');
    const workerA = new FileWalSessionEventStore(walFile);
    await workerA.bindSessionStream('sess-prod-99', 'stream:sse/main');
    const ev1 = await workerA.storeEvent('stream:sse/main', { jsonrpc: '2.0', method: 'ping', id: 1 });
    await workerA.storeEvent('stream:sse/main', { jsonrpc: '2.0', method: 'pong', id: 2 });
    await workerA.compact();

    // Brand-new stateless worker instance boots and reads compacted WAL
    const workerB = new FileWalSessionEventStore(walFile);
    assert.equal(await workerB.resolveSessionForStream('stream:sse/main'), 'sess-prod-99');

    const received: number[] = [];
    const sId = await workerB.replayEventsAfter(ev1, {
      send: async (_id, msg) => {
        received.push(Number(msg.id));
      },
    });
    assert.equal(sId, 'stream:sse/main');
    assert.deepEqual(received, [2]);
    assert.ok(encodeEventId('s', 1).endsWith('.000000000001'));
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('RedisSessionEventStore executes multi-node sorted-set event storage, replay, and revocation', async () => {
  // Deterministic in-memory Redis protocol simulator verifying ZADD/ZRANGEBYSCORE/SET/SADD semantics
  const kv = new Map<string, string>();
  const sets = new Map<string, Set<string>>();
  const zsets = new Map<string, { score: number; member: string }[]>();

  const mockRedis: RedisCommandExecutor = {
    async exec(cmd, ...args) {
      switch (cmd) {
        case 'SET':
          kv.set(String(args[0]), String(args[1]));
          return 'OK';
        case 'GET':
          return kv.get(String(args[0])) ?? null;
        case 'INCR': {
          const cur = Number(kv.get(String(args[0])) ?? '0') + 1;
          kv.set(String(args[0]), String(cur));
          return cur;
        }
        case 'SADD': {
          const k = String(args[0]);
          const s = sets.get(k) ?? new Set<string>();
          s.add(String(args[1]));
          sets.set(k, s);
          return 1;
        }
        case 'SMEMBERS':
          return Array.from(sets.get(String(args[0])) ?? []);
        case 'ZADD': {
          const k = String(args[0]);
          const arr = zsets.get(k) ?? [];
          arr.push({ score: Number(args[1]), member: String(args[2]) });
          arr.sort((a, b) => a.score - b.score);
          zsets.set(k, arr);
          return 1;
        }
        case 'ZRANGEBYSCORE': {
          const arr = zsets.get(String(args[0])) ?? [];
          const minExclusive = Number(String(args[1]).replace(/^\(/, ''));
          return arr.filter((x) => x.score > minExclusive).map((x) => x.member);
        }
        case 'DEL':
          for (const a of args) {
            kv.delete(String(a));
            sets.delete(String(a));
            zsets.delete(String(a));
          }
          return args.length;
        case 'EXPIRE':
        case 'ZREMRANGEBYSCORE':
          return 1;
        default:
          throw new Error(`Unhandled command ${cmd}`);
      }
    },
  };

  const rStore = new RedisSessionEventStore(mockRedis);
  await rStore.bindSessionStream('sess-redis-1', 'str-1');
  assert.equal(await rStore.resolveSessionForStream('str-1'), 'sess-redis-1');

  const id1 = await rStore.storeEvent('str-1', { jsonrpc: '2.0', id: 10, result: 'a' });
  await rStore.storeEvent('str-1', { jsonrpc: '2.0', id: 11, result: 'b' });

  const out: string[] = [];
  await rStore.replayEventsAfter(id1, {
    send: async (_id, m) => {
      out.push(String(m.result));
    },
  });
  assert.deepEqual(out, ['b']);

  await rStore.revokeSession('sess-redis-1');
  assert.equal(await rStore.resolveSessionForStream('str-1'), null);
});

test('getStreamIdForEventId, SDK empty priming events, monotonic post-TTL seq, and CJS export', async () => {
  let clock = 1_000;
  const store = new MemorySessionEventStore({ defaultTtlMs: 500, now: () => clock });
  const primingId = await store.storeEvent('_GET_stream', {});
  assert.equal(await store.getStreamIdForEventId(primingId), '_GET_stream');
  assert.equal(await store.getStreamIdForEventId('not-an-event-id'), undefined);
  assert.equal(await store.getStreamIdForEventId(encodeEventId('foreign-stream', 1)), undefined);

  const ev2 = await store.storeEvent('_GET_stream', { jsonrpc: '2.0', method: 'notifications/message', params: { n: 1 } });
  await store.storeEvent('_GET_stream', {});
  const ev4 = await store.storeEvent('_GET_stream', { jsonrpc: '2.0', method: 'notifications/message', params: { n: 2 } });

  const replayed: string[] = [];
  await store.replayEventsAfter(primingId, {
    send: async (id) => {
      replayed.push(id);
    },
  });
  assert.deepEqual(replayed, [ev2, ev4]);

  clock += 1_000;
  const postExpiryId = await store.storeEvent('_GET_stream', { jsonrpc: '2.0', method: 'ping' });
  assert.equal(decodeEventId(postExpiryId).seq, 5);
});

import { appendFile as appendFileFs } from 'node:fs/promises';
import { SqlSessionEventStore, type SqlExecutor } from '../src/index.js';

test('re-binding a stream to a new session detaches it from old session so revokeSession(old) preserves live stream', async () => {
  const mem = new MemorySessionEventStore();
  await mem.bindSessionStream('sess-old', 'stream-shared');
  await mem.bindSessionStream('sess-new', 'stream-shared');
  assert.deepEqual(await mem.listStreamsForSession('sess-old'), []);
  assert.deepEqual(await mem.listStreamsForSession('sess-new'), ['stream-shared']);

  const e1 = await mem.storeEvent('stream-shared', { jsonrpc: '2.0', method: 'ping', id: 1 });
  await mem.revokeSession('sess-old');
  assert.equal(await mem.resolveSessionForStream('stream-shared'), 'sess-new');
  assert.equal(await mem.getStreamIdForEventId(e1), 'stream-shared');

  // RedisSessionEventStore re-bind + revoke safety
  const kv = new Map<string, string>();
  const sets = new Map<string, Set<string>>();
  const zsets = new Map<string, Array<{ score: number; member: string }>>();
  const seqs = new Map<string, number>();
  const fakeRedis: RedisCommandExecutor = {
    async exec(cmd: string, ...args: Array<string | number>) {
      const c = cmd.toUpperCase();
      if (c === 'GET') return kv.get(String(args[0])) ?? null;
      if (c === 'SET') { kv.set(String(args[0]), String(args[1])); return 'OK'; }
      if (c === 'SADD') {
        const k = String(args[0]);
        if (!sets.has(k)) sets.set(k, new Set());
        sets.get(k)!.add(String(args[1]));
        return 1;
      }
      if (c === 'SREM') {
        sets.get(String(args[0]))?.delete(String(args[1]));
        return 1;
      }
      if (c === 'SMEMBERS') return Array.from(sets.get(String(args[0])) ?? []);
      if (c === 'DEL') {
        for (const a of args) {
          const k = String(a);
          kv.delete(k); sets.delete(k); zsets.delete(k); seqs.delete(k);
        }
        return 1;
      }
      if (c === 'EXISTS') return seqs.has(String(args[0])) ? 1 : 0;
      if (c === 'INCR') {
        const k = String(args[0]);
        const next = (seqs.get(k) ?? 0) + 1;
        seqs.set(k, next);
        return next;
      }
      if (c === 'ZADD') {
        const k = String(args[0]);
        if (!zsets.has(k)) zsets.set(k, []);
        zsets.get(k)!.push({ score: Number(args[1]), member: String(args[2]) });
        return 1;
      }
      if (c === 'EXPIRE') return 1;
      return null;
    },
  };
  const rStore = new RedisSessionEventStore(fakeRedis);
  await rStore.bindSessionStream('sess-old', 'stream-r');
  await rStore.bindSessionStream('sess-new', 'stream-r');
  assert.deepEqual(await rStore.listStreamsForSession('sess-old'), []);
  await rStore.revokeSession('sess-old');
  assert.equal(await rStore.resolveSessionForStream('stream-r'), 'sess-new');
});

test('FileWalSessionEventStore recovers from torn trailing WAL line and concurrent init() without duplicating events', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'mcp-wal-torn-'));
  try {
    const walFile = join(dir, 'events.wal.ndjson');
    const s1 = new FileWalSessionEventStore(walFile);
    await s1.bindSessionStream('sess-a', 'stream-1');
    const e1 = await s1.storeEvent('stream-1', { jsonrpc: '2.0', method: 'notify', params: { n: 1 } });
    await s1.storeEvent('stream-1', { jsonrpc: '2.0', method: 'notify', params: { n: 2 } });

    // Simulate mid-write power loss leaving a torn JSON line at EOF
    await appendFileFs(walFile, '{"op":"event","streamId":"stream-1","event":{"seq":3,"eventId":"trun', 'utf8');

    const s2 = new FileWalSessionEventStore(walFile);
    // Concurrent init() calls must not replay WAL twice
    await Promise.all([s2.init(), s2.init(), s2.init()]);
    assert.deepEqual(s2.getRecoveryStats(), { loaded: true, skippedCorruptLines: 1 });

    const replayed: JsonRpcMessage[] = [];
    await s2.replayEventsAfter(e1, {
      send: async (_id, msg) => { replayed.push(msg); },
    });
    assert.equal(replayed.length, 1);
    assert.deepEqual((replayed[0] as { params?: { n: number } }).params, { n: 2 });
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('SqlSessionEventStore supports SQLite execution, ring-buffer pruning, TTL expiry, and Postgres placeholders', async () => {
  // Real in-memory SQLite via Node built-in node:sqlite when available, otherwise deterministic SQL harness
  let sqliteExec: SqlExecutor;
  try {
    const { DatabaseSync } = await import('node:sqlite');
    const db = new DatabaseSync(':memory:');
    sqliteExec = {
      async execute(sql: string, params: unknown[] = []) {
        const stmt = db.prepare(sql);
        stmt.run(...(params as Array<string | number | null>));
      },
      async query<T>(sql: string, params: unknown[] = []): Promise<T[]> {
        const stmt = db.prepare(sql);
        return stmt.all(...(params as Array<string | number | null>)) as T[];
      },
    };
  } catch {
    // Fallback for Node 18/20 CI runners without node:sqlite
    const bindings = new Map<string, Record<string, unknown>>();
    const events: Array<Record<string, unknown>> = [];
    sqliteExec = {
      async execute(sql: string, params: unknown[] = []) {
        if (sql.startsWith('CREATE ')) return;
        if (sql.startsWith('DELETE FROM mcp_session_bindings WHERE expires_at_ms')) {
          const t = Number(params[0]);
          for (const [k, v] of bindings) if (Number(v.expires_at_ms) <= t) bindings.delete(k);
        } else if (sql.startsWith('DELETE FROM mcp_stream_events WHERE expires_at_ms')) {
          const t = Number(params[0]);
          for (let i = events.length - 1; i >= 0; i--) if (Number(events[i]!.expires_at_ms) <= t) events.splice(i, 1);
        } else if (sql.startsWith('INSERT INTO mcp_session_bindings')) {
          bindings.set(String(params[0]), {
            stream_id: params[0], session_id: params[1], worker_owner: params[2],
            metadata_json: params[3], created_at_ms: params[4], updated_at_ms: params[5], expires_at_ms: params[6],
          });
        } else if (sql.startsWith('INSERT INTO mcp_stream_events')) {
          events.push({
            stream_id: params[0], seq: params[1], event_id: params[2],
            message_json: params[3], stored_at_ms: params[4], expires_at_ms: params[5],
          });
        } else if (sql.startsWith('DELETE FROM mcp_stream_events WHERE stream_id = ? AND seq <=')) {
          const s = String(params[0]); const cutoff = Number(params[1]);
          for (let i = events.length - 1; i >= 0; i--) if (events[i]!.stream_id === s && Number(events[i]!.seq) <= cutoff) events.splice(i, 1);
        } else if (sql.startsWith('DELETE FROM mcp_stream_events WHERE stream_id = ?')) {
          const s = String(params[0]);
          for (let i = events.length - 1; i >= 0; i--) if (events[i]!.stream_id === s) events.splice(i, 1);
        } else if (sql.startsWith('DELETE FROM mcp_session_bindings WHERE session_id = ?')) {
          const sess = String(params[0]);
          for (const [k, v] of bindings) if (v.session_id === sess) bindings.delete(k);
        } else if (sql.startsWith('UPDATE mcp_session_bindings')) {
          const b = bindings.get(String(params[2]));
          if (b) { b.updated_at_ms = params[0]; b.expires_at_ms = params[1]; }
        }
      },
      async query<T>(sql: string, params: unknown[] = []): Promise<T[]> {
        if (sql.includes('SELECT created_at_ms')) {
          const b = bindings.get(String(params[0]));
          return (b ? [{ created_at_ms: b.created_at_ms }] : []) as T[];
        }
        if (sql.includes('SELECT session_id FROM')) {
          const b = bindings.get(String(params[0]));
          return (b && Number(b.expires_at_ms) > Number(params[1]) ? [{ session_id: b.session_id }] : []) as T[];
        }
        if (sql.includes('SELECT stream_id FROM') && sql.includes('ORDER BY')) {
          return Array.from(bindings.values())
            .filter((b) => b.session_id === params[0] && Number(b.expires_at_ms) > Number(params[1]))
            .map((b) => ({ stream_id: b.stream_id })) as T[];
        }
        if (sql.includes('SELECT stream_id FROM')) {
          return Array.from(bindings.values()).filter((b) => b.session_id === params[0]).map((b) => ({ stream_id: b.stream_id })) as T[];
        }
        if (sql.includes('MAX(seq)')) {
          const max = events.filter((e) => e.stream_id === params[0]).reduce((m, e) => Math.max(m, Number(e.seq)), 0);
          return [{ max_seq: max || null }] as T[];
        }
        if (sql.includes('SELECT 1 AS found')) {
          const hit = events.some((e) => e.stream_id === params[0] && Number(e.expires_at_ms) > Number(params[1]));
          return (hit ? [{ found: 1 }] : []) as T[];
        }
        if (sql.includes('SELECT event_id, message_json')) {
          return events
            .filter((e) => e.stream_id === params[0] && Number(e.seq) > Number(params[1]) && Number(e.expires_at_ms) > Number(params[2]))
            .sort((a, b) => Number(a.seq) - Number(b.seq)) as T[];
        }
        return [];
      },
    };
  }

  let clock = 5_000_000;
  const store = new SqlSessionEventStore(sqliteExec, { defaultTtlMs: 10_000, maxEventsPerStream: 2, now: () => clock });
  await store.bindSessionStream('sess-sql-1', 'stream-sql-a');
  await store.bindSessionStream('sess-sql-2', 'stream-sql-a');
  assert.deepEqual(await store.listStreamsForSession('sess-sql-1'), []);
  assert.equal(await store.resolveSessionForStream('stream-sql-a'), 'sess-sql-2');

  const e1 = await store.storeEvent('stream-sql-a', { jsonrpc: '2.0', method: 'm1' });
  const e2 = await store.storeEvent('stream-sql-a', { jsonrpc: '2.0', method: 'm2' });
  const e3 = await store.storeEvent('stream-sql-a', { jsonrpc: '2.0', method: 'm3' });
  void e2; void e3;

  const replayed: JsonRpcMessage[] = [];
  await store.replayEventsAfter(e1, { send: async (_id, msg) => { replayed.push(msg); } });
  assert.deepEqual(replayed.map((m) => m.method), ['m2', 'm3']);

  clock += 20_000;
  assert.equal(await store.resolveSessionForStream('stream-sql-a'), null);

  // Verify Postgres dialect generates $1, $2 placeholders
  const capturedSql: string[] = [];
  const pgExec: SqlExecutor = {
    async execute(sql) { capturedSql.push(sql); },
    async query(sql) { capturedSql.push(sql); return []; },
  };
  const pgStore = new SqlSessionEventStore(pgExec, { dialect: 'postgres' });
  await pgStore.resolveSessionForStream('s1');
  assert.ok(capturedSql.some((q) => q.includes('$1') && q.includes('$2')));
});
