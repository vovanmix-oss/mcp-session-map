import assert from 'node:assert/strict';
import { appendFile, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { FileWalSessionEventStore, MemorySessionEventStore } from '../dist/esm/index.js';

const dir = await mkdtemp(join(tmpdir(), 'mcp-real-'));
const wal = join(dir, 'cluster.wal.ndjson');

try {
  const t0 = performance.now();
  const workerA = new FileWalSessionEventStore(wal, { maxEventsPerStream: 200 });
  const firstIds = new Map();

  for (let s = 0; s < 20; s += 1) {
    const sess = `session-${s}`;
    const stream = `stream-${s}`;
    await workerA.bindSessionStream(sess, stream, { workerOwner: 'worker-a' });
    for (let i = 1; i <= 100; i += 1) {
      const id = await workerA.storeEvent(stream, { jsonrpc: '2.0', method: 'notifications/progress', params: { s, i } });
      if (i === 50) firstIds.set(stream, id);
    }
  }

  // Simulate torn-tail crash mid-write on worker A
  await appendFile(wal, '{"op":"event","streamId":"stream-0","event":{"seq":101,"truncated', 'utf8');

  // Worker B boots from WAL, recovers torn tail, compacts, and replays after event #50 for all 20 streams
  const workerB = new FileWalSessionEventStore(wal, { maxEventsPerStream: 200 });
  await workerB.init();
  assert.equal(workerB.getRecoveryStats().skippedCorruptLines, 1);
  await workerB.compact();

  let totalReplayed = 0;
  for (let s = 0; s < 20; s += 1) {
    const stream = `stream-${s}`;
    assert.equal(await workerB.resolveSessionForStream(stream), `session-${s}`);
    let count = 0;
    await workerB.replayEventsAfter(firstIds.get(stream), {
      send: async () => { count += 1; },
    });
    assert.equal(count, 50);
    totalReplayed += count;
  }

  // Verify TTL expiry cleanup on MemorySessionEventStore
  let clock = 10_000;
  const mem = new MemorySessionEventStore({ defaultTtlMs: 100, now: () => clock });
  const id = await mem.storeEvent('ttl-stream', { jsonrpc: '2.0', method: 'ping' });
  clock += 200;
  assert.equal(await mem.getStreamIdForEventId(id), undefined);

  console.log(`mcp-session-map verify:real OK — 2,000 WAL events across 20 sessions + torn-tail recovery + compaction + ${totalReplayed} replays in ${(performance.now() - t0).toFixed(2)} ms`);
} finally {
  await rm(dir, { recursive: true, force: true });
}
