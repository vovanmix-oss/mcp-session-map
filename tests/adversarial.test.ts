import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  FileWalSessionEventStore,
  MemorySessionEventStore,
  RedisSessionEventStore,
  decodeEventId,
  type RedisCommandExecutor,
} from '../src/index.js';

test('decodeEventId rejects non-base64url garbage in Last-Event-ID', () => {
  for (const bad of ['!!!.000000000001', 'bad/id.1', 'has space.000000000002', '.1']) {
    assert.throws(() => decodeEventId(bad));
  }
});

test('MemorySessionEventStore purges expired unbound streams so getStreamIdForEventId returns undefined', async () => {
  let clock = 1_000;
  const store = new MemorySessionEventStore({ defaultTtlMs: 500, now: () => clock });
  const evId = await store.storeEvent('ephemeral-stream', { jsonrpc: '2.0', method: 'ping' });
  assert.equal(await store.getStreamIdForEventId(evId), 'ephemeral-stream');

  clock = 2_000;
  assert.equal(await store.getStreamIdForEventId(evId), undefined);
});

test('FileWalSessionEventStore serializes concurrent storeEvent and compact without losing events', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'mcp-wal-race-'));
  const wal = join(dir, 'events.ndjson');
  try {
    const store = new FileWalSessionEventStore(wal, { maxEventsPerStream: 500 });
    await store.bindSessionStream('sess-1', 'stream-1');
    const firstId = await store.storeEvent('stream-1', { jsonrpc: '2.0', method: 'm0' });

    const ops: Array<Promise<unknown>> = [];
    for (let i = 1; i <= 50; i += 1) {
      ops.push(store.storeEvent('stream-1', { jsonrpc: '2.0', method: `m${i}` }));
      if (i % 10 === 0) ops.push(store.compact());
    }
    await Promise.all(ops);

    // Reload from disk in a fresh instance and verify all 50 subsequent events survive
    const reloaded = new FileWalSessionEventStore(wal, { maxEventsPerStream: 500 });
    const replayed: string[] = [];
    await reloaded.replayEventsAfter(firstId, {
      send: async (_id, msg) => {
        replayed.push(String(msg.method));
      },
    });
    assert.equal(replayed.length, 50);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('RedisSessionEventStore skips non-jsonrpc priming entries during replayEventsAfter', async () => {
  const sortedSets = new Map<string, Array<{ score: number; member: string }>>();
  let seq = 0;
  const fakeRedis: RedisCommandExecutor = {
    async exec(cmd, ...args) {
      if (cmd === 'INCR') return ++seq;
      if (cmd === 'ZADD') {
        const key = String(args[0]);
        const list = sortedSets.get(key) ?? [];
        list.push({ score: Number(args[1]), member: String(args[2]) });
        sortedSets.set(key, list);
        return 1;
      }
      if (cmd === 'ZRANGEBYSCORE') {
        const key = String(args[0]);
        const min = Number(String(args[1]).replace('(', ''));
        return (sortedSets.get(key) ?? []).filter((e) => e.score > min).map((e) => e.member);
      }
      return 'OK';
    },
  };
  const store = new RedisSessionEventStore(fakeRedis);
  const e1 = await store.storeEvent('s1', { priming: true });
  await store.storeEvent('s1', { priming: true });
  await store.storeEvent('s1', { jsonrpc: '2.0', method: 'notifications/progress' });

  const sent: unknown[] = [];
  await store.replayEventsAfter(e1, {
    send: async (_id, msg) => {
      sent.push(msg);
    },
  });
  assert.equal(sent.length, 1);
});
