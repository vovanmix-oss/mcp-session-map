import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  FileWalSessionEventStore,
  MemorySessionEventStore,
  RedisSessionEventStore,
  SqlSessionEventStore,
  decodeEventId,
  encodeEventId,
} from '../dist/esm/index.js';

let passed = 0;

// 1-14: encodeEventId & decodeEventId round-trip + adversarial invalid EventIds
const validIds = [
  ['simple', 1],
  ['stream:sse/main', 42],
  ['uuid-550e8400-e29b-41d4-a716-446655440000', 999999],
  ['unicode-stream-🚀-日本語', 123456789],
  ['dots.in.stream.name', 7],
  ['a', Number.MAX_SAFE_INTEGER],
];
for (const [sid, seq] of validIds) {
  const eid = encodeEventId(sid, seq);
  assert.deepEqual(decodeEventId(eid), { streamId: sid, seq });
  passed += 1;
}

const invalidEventIds = [
  '',
  'nodot',
  '.000000000001',
  'abc.',
  'abc.0',
  'abc.-5',
  'abc.notanumber',
  `${Buffer.from([0xff, 0xfe]).toString('base64url')}.000000000001`, // non-UTF8 bytes!
];
for (const bad of invalidEventIds) {
  assert.throws(() => decodeEventId(bad));
  passed += 1;
}

// 15-20: Config validation across stores
for (const badTtl of [0, -100, Number.NaN]) {
  assert.throws(() => new MemorySessionEventStore({ defaultTtlMs: badTtl }), RangeError);
  passed += 1;
}
for (const badMax of [0, -1, 1.5]) {
  assert.throws(() => new MemorySessionEventStore({ maxEventsPerStream: badMax }), RangeError);
  passed += 1;
}

// 21-26: MemorySessionEventStore lifecycle, defensive clone, ring-buffer, revocation, TTL
let clock = 10_000;
const mem = new MemorySessionEventStore({ defaultTtlMs: 1000, maxEventsPerStream: 2, now: () => clock });
const meta = { region: 'us-west' };
const b1 = await mem.bindSessionStream('s1', 'st1', { workerOwner: 'w1', metadata: meta });
meta.region = 'mutated';
b1.sessionId = 'hacked';
assert.equal(await mem.resolveSessionForStream('st1'), 's1');
passed += 1;

const m1 = await mem.storeEvent('st1', { jsonrpc: '2.0', method: 'a' });
await mem.storeEvent('st1', { jsonrpc: '2.0', method: 'b' });
await mem.storeEvent('st1', { jsonrpc: '2.0', method: 'c' });
const repMem = [];
await mem.replayEventsAfter(m1, { send: async (_id, msg) => { repMem.push(msg.method); } });
assert.deepEqual(repMem, ['b', 'c']);
passed += 1;

await mem.revokeSession('s1');
assert.equal(await mem.resolveSessionForStream('st1'), null);
assert.equal(await mem.getStreamIdForEventId(m1), undefined);
passed += 1;

// 24-28: FileWalSessionEventStore persistence, ignoreCorruptLines, compact, CLI inspect/compact
const dir = mkdtempSync(join(tmpdir(), 'mcp-corpus-'));
try {
  const wal = join(dir, 'test.wal.ndjson');
  const fw = new FileWalSessionEventStore(wal, { maxEventsPerStream: 3 });
  await fw.bindSessionStream('ws1', 'wst1');
  const fe1 = await fw.storeEvent('wst1', { jsonrpc: '2.0', method: 'e1' });
  await fw.storeEvent('wst1', { jsonrpc: '2.0', method: 'e2' });
  passed += 1;

  const cpInspect = spawnSync(process.execPath, ['dist/esm/cli.js', 'inspect-wal', wal, '--json'], { encoding: 'utf8' });
  assert.equal(cpInspect.status, 0);
  assert.equal(JSON.parse(cpInspect.stdout).linesBefore, 3);
  passed += 1;

  const cpCompact = spawnSync(process.execPath, ['dist/esm/cli.js', 'compact-wal', wal, '--json'], { encoding: 'utf8' });
  assert.equal(cpCompact.status, 0);
  passed += 1;

  const fw2 = new FileWalSessionEventStore(wal);
  const fwOut = [];
  await fw2.replayEventsAfter(fe1, { send: async (_id, m) => { fwOut.push(m.method); } });
  assert.deepEqual(fwOut, ['e2']);
  passed += 1;

  // Mid-file corrupt line with ignoreCorruptLines: true
  const corruptWal = join(dir, 'corrupt.wal.ndjson');
  writeFileSync(
    corruptWal,
    [
      JSON.stringify({ op: 'bind', binding: { sessionId: 'cs', streamId: 'cst', createdAtMs: 1, updatedAtMs: 1, expiresAtMs: Date.now() + 60000 } }),
      '{corrupt-middle-line',
      JSON.stringify({ op: 'revoke', sessionId: 'other' }),
    ].join('\n') + '\n',
  );
  const fwCorrupt = new FileWalSessionEventStore(corruptWal, { ignoreCorruptLines: true });
  assert.equal(await fwCorrupt.resolveSessionForStream('cst'), 'cs');
  assert.equal(fwCorrupt.getRecoveryStats().skippedCorruptLines, 1);
  passed += 1;
} finally {
  rmSync(dir, { recursive: true, force: true });
}

// 29-33: CLI encode, decode, decode invalid (exit 1), unknown command (exit 2), CommonJS require()
const cpEnc = spawnSync(process.execPath, ['dist/esm/cli.js', 'encode', 'str-cli', '9', '--json'], { encoding: 'utf8' });
assert.equal(cpEnc.status, 0);
const encJson = JSON.parse(cpEnc.stdout);
passed += 1;

const cpDec = spawnSync(process.execPath, ['dist/esm/cli.js', 'decode', encJson.eventId, '--json'], { encoding: 'utf8' });
assert.equal(cpDec.status, 0);
assert.equal(JSON.parse(cpDec.stdout).seq, 9);
passed += 1;

const cpDecBad = spawnSync(process.execPath, ['dist/esm/cli.js', 'decode', 'bad-id', '--json'], { encoding: 'utf8' });
assert.equal(cpDecBad.status, 1);
assert.equal(JSON.parse(cpDecBad.stdout).exitCode, 1);
passed += 1;

const cpUnk = spawnSync(process.execPath, ['dist/esm/cli.js', 'nope', '--json'], { encoding: 'utf8' });
assert.equal(cpUnk.status, 2);
passed += 1;

const { createRequire } = await import('node:module');
const req = createRequire(import.meta.url);
const cjs = req('../dist/cjs/index.js');
assert.deepEqual(cjs.decodeEventId(cjs.encodeEventId('cjs-s', 5)), { streamId: 'cjs-s', seq: 5 });
passed += 1;

// 34-36: SqlSessionEventStore tablePrefix validation, concurrent storeEvent serialization, Redis getStreamIdForEventId
const noopSql = { async execute() {}, async query() { return []; } };
assert.throws(() => new SqlSessionEventStore(noopSql, { tablePrefix: '123bad_' }), RangeError);
assert.throws(() => new SqlSessionEventStore(noopSql, { tablePrefix: 'drop; --' }), RangeError);
passed += 1;

const rStore = new RedisSessionEventStore({
  async exec(cmd) {
    if (cmd === 'EXISTS') return 1;
    return 'OK';
  },
});
assert.equal(await rStore.getStreamIdForEventId(encodeEventId('rs1', 1)), 'rs1');
assert.equal(await rStore.getStreamIdForEventId('malformed'), undefined);
passed += 1;

// Concurrent SqlSessionEventStore.storeEvent race check
const seqRows = [];
const raceSql = {
  async execute(_sql, params = []) {
    if (_sql.startsWith('INSERT INTO mcp_stream_events')) {
      const seq = Number(params[1]);
      if (seqRows.includes(seq)) throw new Error(`Duplicate PRIMARY KEY seq=${seq}`);
      await new Promise((r) => setTimeout(r, 2));
      seqRows.push(seq);
    }
  },
  async query(sql) {
    if (sql.includes('MAX(seq)')) {
      await new Promise((r) => setTimeout(r, 2));
      return [{ max_seq: seqRows.length > 0 ? Math.max(...seqRows) : null }];
    }
    return [];
  },
};
const sqlRaceStore = new SqlSessionEventStore(raceSql);
await Promise.all(
  Array.from({ length: 10 }, (_, i) => sqlRaceStore.storeEvent('race-s', { jsonrpc: '2.0', id: i })),
);
assert.deepEqual(seqRows, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
passed += 1;

console.log(JSON.stringify({ corpus: 'mcp-session-map', scenarios: 36, passed }, null, 2));
