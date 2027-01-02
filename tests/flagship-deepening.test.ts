import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  FileWalSessionEventStore,
  InFlightRequestRegistry,
  MemorySessionEventStore,
  SessionCredentialGuard,
  SessionHijackError,
  encodeEventId,
  hashBearerCredential,
  verifyStreamReplayOrder,
  type McpEventStore,
} from '../src/index.js';

test('SessionCredentialGuard blocks cross-tenant Mcp-Session-Id hijacking in constant time', () => {
  let clock = 1_000_000;
  const guard = new SessionCredentialGuard({
    pepper: 'server-secret-pepper',
    ttlMs: 60_000,
    now: () => clock,
  });

  assert.throws(() => new SessionCredentialGuard({ ttlMs: 0 }), RangeError);
  assert.throws(() => hashBearerCredential('   '), SessionHijackError);
  assert.throws(() => hashBearerCredential('Bearer    '), SessionHijackError);
  assert.equal(hashBearerCredential('tok1').length, 32);

  // Bind tenant A on initialize
  const hex = guard.bindSessionCredential('sess-1', 'Bearer tenant_a_token');
  assert.equal(typeof hex, 'string');
  assert.equal(hex?.length, 64);

  // Same token (with or without Bearer prefix casing differences) passes
  guard.verifySessionCredential('sess-1', 'bearer tenant_a_token');
  guard.verifySessionCredential('sess-1', 'tenant_a_token');

  // Tenant B attempting to reuse sess-1 gets 403 CREDENTIAL_MISMATCH
  assert.throws(
    () => guard.verifySessionCredential('sess-1', 'Bearer tenant_b_token'),
    (err: unknown) => err instanceof SessionHijackError && err.code === 'CREDENTIAL_MISMATCH' && err.statusCode === 403,
  );

  // Missing header gets 401 MISSING_CREDENTIAL
  assert.throws(
    () => guard.verifySessionCredential('sess-1', undefined),
    (err: unknown) => err instanceof SessionHijackError && err.code === 'MISSING_CREDENTIAL' && err.statusCode === 401,
  );
  assert.throws(() => guard.bindSessionCredential('sess-no-auth', null), SessionHijackError);
  assert.throws(() => guard.bindSessionCredential('', 'tok'), /non-empty/);
  assert.throws(() => guard.bindSessionCredential('s2', 'tok', -5), RangeError);

  // Expiry & revocation
  clock += 70_000;
  assert.throws(
    () => guard.verifySessionCredential('sess-1', 'Bearer tenant_a_token'),
    (err: unknown) => err instanceof SessionHijackError && err.code === 'SESSION_NOT_BOUND',
  );

  // Anonymous-allowed mode rejects unexpected later credential injection
  const anonGuard = new SessionCredentialGuard({ allowAnonymousSessions: true });
  assert.equal(anonGuard.bindSessionCredential('anon-1', ''), null);
  anonGuard.verifySessionCredential('anon-1', undefined);
  assert.throws(() => anonGuard.verifySessionCredential('anon-1', 'Bearer injected'), SessionHijackError);
  assert.equal(anonGuard.revokeSessionCredential('anon-1'), true);
});

test('InFlightRequestRegistry settles hung Streamable HTTP POST requests on notifications/cancelled, disconnect, timeout, and session revoke', async () => {
  const reg = new InFlightRequestRegistry({ now: () => 5000 });

  assert.throws(() => reg.registerRequest('', 'str-1', 1), /non-empty/);
  assert.throws(() => reg.registerRequest('s1', 'str-1', ''), TypeError);
  assert.throws(() => reg.registerRequest('s1', 'str-1', 1, { timeoutMs: -1 }), RangeError);

  // 1. JSON-RPC notifications/cancelled immediately aborts signal and resolves settled Promise
  const settlements: string[] = [];
  const r1 = reg.registerRequest('sess-1', 'stream-A', 42, {
    onSettle: (s) => settlements.push(`${s.kind}:${s.reason ?? ''}`),
  });
  assert.equal(reg.activeCount, 1);
  assert.equal(r1.signal.aborted, false);

  assert.equal(reg.handleJsonRpcNotification('sess-1', { jsonrpc: '2.0', method: 'ping' }), false);
  assert.equal(reg.handleJsonRpcNotification('sess-1', { jsonrpc: '2.0', method: 'notifications/cancelled', params: {} }), false);

  const handled = reg.handleJsonRpcNotification('sess-1', {
    jsonrpc: '2.0',
    method: 'notifications/cancelled',
    params: { requestId: 42, reason: 'User hit Esc' },
  });
  assert.equal(handled, true);
  assert.equal(r1.signal.aborted, true);
  const s1 = await r1.settled;
  assert.equal(s1.kind, 'client_cancelled');
  assert.equal(s1.reason, 'User hit Esc');
  assert.equal(reg.activeCount, 0);

  // 2. Duplicate requestId supersedes prior in-flight request; complete() settles cleanly
  const dupA = reg.registerRequest('sess-1', 'stream-A', 'req-dup');
  const dupB = reg.registerRequest('sess-1', 'stream-A', 'req-dup');
  assert.equal(dupA.signal.aborted, true);
  assert.equal(dupB.complete(), true);
  assert.equal(dupB.complete(), false);
  assert.equal((await dupB.settled).kind, 'completed');

  // 3. Stream disconnect & session revocation & timeout
  const st1 = reg.registerRequest('sess-2', 'stream-X', 1);
  const st2 = reg.registerRequest('sess-2', 'stream-Y', 2);
  assert.equal(reg.abortStream('stream-X'), 1);
  assert.equal((await st1.settled).kind, 'stream_disconnected');
  assert.equal(reg.abortSession('sess-2'), 1);
  assert.equal((await st2.settled).kind, 'session_revoked');

  const timed = reg.registerRequest('sess-3', 'stream-T', 99, { timeoutMs: 15 });
  const ts = await timed.settled;
  assert.equal(ts.kind, 'timeout');
});

test('verifyStreamReplayOrder certifies SDK #3366 stream-ID preservation and catches broken stores', async () => {
  const store = new MemorySessionEventStore();
  const e1 = await store.storeEvent('stream-alpha', { jsonrpc: '2.0', method: 'notifications/message', params: { n: 1 } });
  await store.storeEvent('stream-beta', { jsonrpc: '2.0', method: 'notifications/message', params: { n: 99 } });
  await store.storeEvent('stream-alpha', { jsonrpc: '2.0', method: 'notifications/message', params: { n: 2 } });
  await store.storeEvent('stream-alpha', { jsonrpc: '2.0', method: 'notifications/message', params: { n: 3 } });

  const okReport = await verifyStreamReplayOrder(store, e1);
  assert.equal(okReport.ok, true);
  assert.equal(okReport.returnedStreamId, 'stream-alpha');
  assert.equal(okReport.replayedCount, 2);
  assert.deepEqual(okReport.violations, []);

  // Broken store coercing streamId to legacy _GET_stream, leaking cross-stream event, and duplicating seq
  const brokenStore: McpEventStore = {
    async storeEvent() {
      return encodeEventId('stream-alpha', 1);
    },
    async replayEventsAfter(_lastId, { send }) {
      await send(encodeEventId('stream-beta', 2), { jsonrpc: '2.0', method: 'x' });
      await send(encodeEventId('stream-alpha', 2), { jsonrpc: '2.0', method: 'x' });
      return '_GET_stream';
    },
  };
  const badReport = await verifyStreamReplayOrder(brokenStore, e1);
  assert.equal(badReport.ok, false);
  assert.equal(badReport.violations.length, 3);
});

test('CLI hash-credential and audit-replay subcommands emit deterministic JSON', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'mcp-sm-cli-'));
  try {
    const walPath = join(dir, 'events.wal');
    const wal = new FileWalSessionEventStore(walPath);
    await wal.init();
    const e1 = await wal.storeEvent('s-cli', { jsonrpc: '2.0', method: 'm1' });
    await wal.storeEvent('s-cli', { jsonrpc: '2.0', method: 'm2' });

    const cliPath = join(process.cwd(), 'dist', 'esm', 'cli.js');
    const hashOut = JSON.parse(
      execFileSync(process.execPath, [cliPath, 'hash-credential', 'Bearer my_tok', '--pepper', 'pep1', '--json'], {
        encoding: 'utf8',
      }),
    );
    assert.equal(hashOut.algorithm, 'hmac-sha256');
    assert.equal(hashOut.digestHex.length, 64);

    const replayOut = JSON.parse(
      execFileSync(process.execPath, [cliPath, 'audit-replay', walPath, e1, '--json'], {
        encoding: 'utf8',
      }),
    );
    assert.equal(replayOut.ok, true);
    assert.equal(replayOut.replayedCount, 1);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
