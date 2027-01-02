import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  FileWalSessionEventStore,
  MemorySessionEventStore,
  SqlSessionEventStore,
  decodeEventId,
  encodeEventId,
  type SqlExecutor,
} from '../src/index.js';

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

describe('mcp-session-map hardening & differential fuzzing', () => {
  it('rejects non-UTF8 base64url bytes, non-safe integers, and invalid store/SQL configs', () => {
    const invalidUtf8B64 = Buffer.from([0xff, 0xfe, 0xfd]).toString('base64url');
    assert.throws(() => decodeEventId(`${invalidUtf8B64}.000000000001`), /non-canonical UTF-8/);
    assert.throws(() => encodeEventId('s', Number.MAX_SAFE_INTEGER + 1), RangeError);
    assert.throws(() => new MemorySessionEventStore({ maxEventsPerStream: 0 }), RangeError);
    assert.throws(() => new MemorySessionEventStore({ defaultTtlMs: -1 }), RangeError);

    const noopSql: SqlExecutor = { async execute() {}, async query() { return []; } };
    assert.throws(() => new SqlSessionEventStore(noopSql, { tablePrefix: '9bad_' }), RangeError);
  });

  it('serializes concurrent SqlSessionEventStore.storeEvent calls without PRIMARY KEY collisions', async () => {
    const insertedSeqs: number[] = [];
    const slowSql: SqlExecutor = {
      async execute(sql, params = []) {
        if (sql.startsWith('INSERT INTO mcp_stream_events')) {
          const seq = Number(params[1]);
          if (insertedSeqs.includes(seq)) {
            throw new Error(`PRIMARY KEY collision on seq ${seq}`);
          }
          await new Promise((r) => setTimeout(r, 1));
          insertedSeqs.push(seq);
        }
      },
      async query<T>(sql: string): Promise<T[]> {
        if (sql.includes('MAX(seq)')) {
          await new Promise((r) => setTimeout(r, 1));
          const max = insertedSeqs.length > 0 ? Math.max(...insertedSeqs) : null;
          return [{ max_seq: max }] as T[];
        }
        return [];
      },
    };
    const store = new SqlSessionEventStore(slowSql, { maxEventsPerStream: 5 });
    const ids = await Promise.all(
      Array.from({ length: 12 }, (_, idx) =>
        store.storeEvent('stream-conc', { jsonrpc: '2.0', method: 'notify', id: idx + 1 }),
      ),
    );
    assert.equal(ids.length, 12);
    assert.deepEqual(insertedSeqs, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
  });

  it('maintains differential equivalence between MemorySessionEventStore and FileWalSessionEventStore across 120 random operations', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'mcp-diff-'));
    try {
      let clock = 100_000;
      const mem = new MemorySessionEventStore({ defaultTtlMs: 5000, maxEventsPerStream: 4, now: () => clock });
      const walPath = join(dir, 'diff.wal.ndjson');
      const wal = new FileWalSessionEventStore(walPath, { defaultTtlMs: 5000, maxEventsPerStream: 4, now: () => clock });

      const rng = mulberry32(0x5e55104);
      const sessions = ['sess-1', 'sess-2', 'sess-3'];
      const streams = ['str-a', 'str-b', 'str-c', 'str-d'];
      const lastEventPerStream = new Map<string, string>();

      for (let step = 0; step < 120; step += 1) {
        clock += Math.floor(rng() * 400);
        const sess = sessions[Math.floor(rng() * sessions.length)]!;
        const str = streams[Math.floor(rng() * streams.length)]!;
        const op = Math.floor(rng() * 5);

        if (op === 0) {
          await mem.bindSessionStream(sess, str, { workerOwner: `w-${step % 2}` });
          await wal.bindSessionStream(sess, str, { workerOwner: `w-${step % 2}` });
        } else if (op === 1) {
          const msg = { jsonrpc: '2.0' as const, method: 'tick', id: step };
          const idM = await mem.storeEvent(str, msg);
          const idW = await wal.storeEvent(str, msg);
          assert.equal(idM, idW);
          if (!lastEventPerStream.has(str) || rng() < 0.3) {
            lastEventPerStream.set(str, idM);
          }
        } else if (op === 2) {
          await mem.revokeSession(sess);
          await wal.revokeSession(sess);
        } else if (op === 3) {
          await wal.compact();
        } else {
          for (const s of streams) {
            assert.equal(await mem.resolveSessionForStream(s), await wal.resolveSessionForStream(s));
          }
        }
      }

      // Reload WAL into fresh worker instance and verify identical bindings + replay output!
      const reloaded = new FileWalSessionEventStore(walPath, { defaultTtlMs: 5000, maxEventsPerStream: 4, now: () => clock });
      for (const s of sessions) {
        assert.deepEqual((await mem.listStreamsForSession(s)).sort(), (await reloaded.listStreamsForSession(s)).sort());
      }
      for (const [str, cursor] of lastEventPerStream) {
        const outM: number[] = [];
        const outR: number[] = [];
        await mem.replayEventsAfter(cursor, { send: async (_i, m) => { outM.push(Number(m.id)); } });
        await reloaded.replayEventsAfter(cursor, { send: async (_i, m) => { outR.push(Number(m.id)); } });
        assert.deepEqual(outR, outM, `Replay mismatch on ${str}`);
      }
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});
