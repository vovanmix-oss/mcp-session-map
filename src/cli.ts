#!/usr/bin/env node
import { existsSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { FileWalSessionEventStore, decodeEventId, encodeEventId } from './index.js';

function printHelp(): void {
  process.stdout.write(
    [
      'mcp-session-map — MCP Streamable-HTTP EventId & WAL diagnostic CLI',
      '',
      'Usage:',
      '  mcp-session-map encode <streamId> <seq> [--json]',
      '  mcp-session-map decode <eventId> [--json]',
      '  mcp-session-map inspect-wal <walPath> [--json]',
      '  mcp-session-map compact-wal <walPath> [--json]',
      '',
      'Exit codes: 0 = ok, 1 = invalid EventId / corrupt WAL, 2 = usage or I/O error.',
    ].join('\n') + '\n',
  );
}

function emitError(msg: string, jsonMode: boolean, exitCode = 2): never {
  if (jsonMode) {
    process.stdout.write(JSON.stringify({ error: msg, exitCode }, null, 2) + '\n');
  } else {
    process.stderr.write(`mcp-session-map error: ${msg}\n`);
  }
  process.exit(exitCode);
}

async function main(): Promise<void> {
  const rawArgs = process.argv.slice(2);
  if (rawArgs.length === 0 || rawArgs.includes('-h') || rawArgs.includes('--help')) {
    printHelp();
    process.exit(0);
  }
  const jsonMode = rawArgs.includes('--json');
  const args = rawArgs.filter((a) => a !== '--json');
  const cmd = args[0];

  if (cmd === 'encode') {
    const streamId = args[1];
    const seqRaw = args[2];
    if (!streamId || !seqRaw) emitError('usage: mcp-session-map encode <streamId> <seq>', jsonMode, 2);
    const seq = Number(seqRaw);
    try {
      const eventId = encodeEventId(streamId, seq);
      if (jsonMode) process.stdout.write(JSON.stringify({ streamId, seq, eventId }, null, 2) + '\n');
      else process.stdout.write(eventId + '\n');
      return;
    } catch (err) {
      emitError(err instanceof Error ? err.message : String(err), jsonMode, 1);
    }
  }

  if (cmd === 'decode') {
    const eventId = args[1];
    if (!eventId) emitError('usage: mcp-session-map decode <eventId>', jsonMode, 2);
    try {
      const decoded = decodeEventId(eventId);
      if (jsonMode) process.stdout.write(JSON.stringify({ eventId, ...decoded }, null, 2) + '\n');
      else process.stdout.write(`streamId=${decoded.streamId} seq=${decoded.seq}\n`);
      return;
    } catch (err) {
      emitError(err instanceof Error ? err.message : String(err), jsonMode, 1);
    }
  }

  if (cmd === 'inspect-wal' || cmd === 'compact-wal') {
    const walPath = args[1];
    if (!walPath) emitError(`usage: mcp-session-map ${cmd} <walPath>`, jsonMode, 2);
    if (!existsSync(walPath)) emitError(`WAL file not found: ${walPath}`, jsonMode, 2);
    try {
      const beforeLines = (await readFile(walPath, 'utf8')).split('\n').filter((l) => l.trim().length > 0).length;
      const store = new FileWalSessionEventStore(walPath);
      await store.init();
      const stats = store.getRecoveryStats();
      if (cmd === 'compact-wal') {
        await store.compact();
      }
      const afterLines = (await readFile(walPath, 'utf8')).split('\n').filter((l) => l.trim().length > 0).length;
      const payload = {
        walPath,
        command: cmd,
        linesBefore: beforeLines,
        linesAfter: afterLines,
        skippedCorruptLines: stats.skippedCorruptLines,
      };
      if (jsonMode) process.stdout.write(JSON.stringify(payload, null, 2) + '\n');
      else process.stdout.write(`wal=${walPath} before=${beforeLines} after=${afterLines} skippedCorrupt=${stats.skippedCorruptLines}\n`);
      return;
    } catch (err) {
      emitError(err instanceof Error ? err.message : String(err), jsonMode, 1);
    }
  }

  emitError(`unknown command '${cmd ?? ''}'`, jsonMode, 2);
}

main().catch((err) => {
  emitError(err instanceof Error ? err.message : String(err), process.argv.includes('--json'), 2);
});
