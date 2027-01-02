import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import {
  decodeEventId,
  type EventId,
  type JsonRpcMessage,
  type McpEventStore,
  type SessionId,
  type StreamId,
} from './types.js';

export type SessionHijackCode = 'CREDENTIAL_MISMATCH' | 'MISSING_CREDENTIAL' | 'SESSION_NOT_BOUND';

export class SessionHijackError extends Error {
  readonly code: SessionHijackCode;
  readonly statusCode: 401 | 403;

  constructor(code: SessionHijackCode, message: string, statusCode: 401 | 403 = 403) {
    super(message);
    this.name = 'SessionHijackError';
    this.code = code;
    this.statusCode = statusCode;
  }
}

/**
 * Normalizes an HTTP `Authorization` / API-key header and computes a 32-byte SHA-256 (or HMAC-SHA-256)
 * digest suitable for constant-time `timingSafeEqual` session binding without storing raw tokens in memory/WAL.
 */
export function hashBearerCredential(rawHeader: string, pepper?: string): Buffer {
  const trimmed = rawHeader.trim();
  if (!trimmed) {
    throw new SessionHijackError('MISSING_CREDENTIAL', 'Empty credential header cannot be bound.', 401);
  }
  const token = /^Bearer(?:\s+|$)/i.test(trimmed) ? trimmed.replace(/^Bearer(?:\s+|$)/i, '').trim() : trimmed;
  if (!token) {
    throw new SessionHijackError('MISSING_CREDENTIAL', 'Bearer token value is empty.', 401);
  }
  if (pepper !== undefined && pepper.length > 0) {
    return createHmac('sha256', pepper).update(token, 'utf8').digest();
  }
  return createHash('sha256').update(token, 'utf8').digest();
}

export interface CredentialGuardOptions {
  /** Optional server-side secret pepper for HMAC-SHA-256 digesting. */
  pepper?: string;
  /** Allow anonymous sessions when `initialize` had no credential header (default `false`). */
  allowAnonymousSessions?: boolean;
  /** Session credential binding TTL in ms (default `3_600_000`). */
  ttlMs?: number;
  now?: () => number;
}

/**
 * Constant-time SHA-256 credential-to-session guard preventing cross-tenant `Mcp-Session-Id`
 * hijacking across Streamable HTTP `POST`, `GET` (`Last-Event-ID` SSE resume), and `DELETE` requests.
 */
export class SessionCredentialGuard {
  private readonly pepper: string | undefined;
  private readonly allowAnonymous: boolean;
  private readonly ttlMs: number;
  private readonly now: () => number;
  private readonly bindings = new Map<SessionId, { digest: Buffer | null; expiresAtMs: number }>();

  constructor(options: CredentialGuardOptions = {}) {
    const ttl = options.ttlMs ?? 3_600_000;
    if (!Number.isFinite(ttl) || ttl <= 0) {
      throw new RangeError(`ttlMs must be a positive finite number, got ${ttl}`);
    }
    this.pepper = options.pepper;
    this.allowAnonymous = options.allowAnonymousSessions ?? false;
    this.ttlMs = ttl;
    this.now = options.now ?? (() => Date.now());
  }

  private purgeExpired(): void {
    const t = this.now();
    for (const [sid, entry] of this.bindings) {
      if (entry.expiresAtMs <= t) {
        this.bindings.delete(sid);
      }
    }
  }

  bindSessionCredential(sessionId: SessionId, authHeader: string | undefined | null, ttlMs?: number): string | null {
    if (!sessionId) throw new Error('sessionId must be non-empty');
    this.purgeExpired();
    const effectiveTtl = ttlMs ?? this.ttlMs;
    if (!Number.isFinite(effectiveTtl) || effectiveTtl <= 0) {
      throw new RangeError(`ttlMs must be positive, got ${effectiveTtl}`);
    }
    const now = this.now();

    if (authHeader === undefined || authHeader === null || authHeader.trim() === '') {
      if (!this.allowAnonymous) {
        throw new SessionHijackError(
          'MISSING_CREDENTIAL',
          `Session '${sessionId}' requires an Authorization credential.`,
          401,
        );
      }
      this.bindings.set(sessionId, { digest: null, expiresAtMs: now + effectiveTtl });
      return null;
    }

    const digest = hashBearerCredential(authHeader, this.pepper);
    this.bindings.set(sessionId, { digest, expiresAtMs: now + effectiveTtl });
    return digest.toString('hex');
  }

  verifySessionCredential(sessionId: SessionId, authHeader: string | undefined | null): void {
    this.purgeExpired();
    const entry = this.bindings.get(sessionId);
    if (!entry) {
      throw new SessionHijackError(
        'SESSION_NOT_BOUND',
        `Session '${sessionId}' has no active credential binding.`,
        403,
      );
    }

    if (entry.digest === null) {
      if (authHeader !== undefined && authHeader !== null && authHeader.trim() !== '') {
        throw new SessionHijackError(
          'CREDENTIAL_MISMATCH',
          `Anonymous session '${sessionId}' rejected unexpected credential header.`,
          403,
        );
      }
      entry.expiresAtMs = this.now() + this.ttlMs;
      return;
    }

    if (authHeader === undefined || authHeader === null || authHeader.trim() === '') {
      throw new SessionHijackError(
        'MISSING_CREDENTIAL',
        `Missing credential for bound session '${sessionId}'.`,
        401,
      );
    }

    const candidate = hashBearerCredential(authHeader, this.pepper);
    if (candidate.length !== entry.digest.length || !timingSafeEqual(candidate, entry.digest)) {
      throw new SessionHijackError(
        'CREDENTIAL_MISMATCH',
        `Credential mismatch for session '${sessionId}' (cross-tenant reuse blocked).`,
        403,
      );
    }
    entry.expiresAtMs = this.now() + this.ttlMs;
  }

  revokeSessionCredential(sessionId: SessionId): boolean {
    return this.bindings.delete(sessionId);
  }
}

export type CancellationSettlementKind =
  | 'completed'
  | 'client_cancelled'
  | 'stream_disconnected'
  | 'session_revoked'
  | 'timeout';

export interface CancellationSettlement {
  sessionId: SessionId;
  streamId: StreamId;
  requestId: string | number;
  kind: CancellationSettlementKind;
  reason?: string;
  settledAtMs: number;
}

interface TrackedRequest {
  key: string;
  sessionId: SessionId;
  streamId: StreamId;
  requestId: string | number;
  controller: AbortController;
  timer: ReturnType<typeof setTimeout> | null;
  onSettle: ((settlement: CancellationSettlement) => void) | undefined;
}

/**
 * Deterministic in-flight JSON-RPC request & Streamable HTTP `POST` settlement registry.
 * Fixes hung `POST` streams on `notifications/cancelled` (`@modelcontextprotocol/sdk#3053`)
 * and settles all active requests cleanly on stream disconnect or `DELETE /mcp`.
 */
export class InFlightRequestRegistry {
  private readonly byKey = new Map<string, TrackedRequest>();
  private readonly keysByStream = new Map<StreamId, Set<string>>();
  private readonly keysBySession = new Map<SessionId, Set<string>>();
  private readonly now: () => number;

  constructor(options: { now?: () => number } = {}) {
    this.now = options.now ?? (() => Date.now());
  }

  private static makeKey(sessionId: SessionId, requestId: string | number): string {
    const idTag = typeof requestId === 'number' ? `n:${requestId}` : `s:${requestId}`;
    return `${sessionId}\u0000${idTag}`;
  }

  get activeCount(): number {
    return this.byKey.size;
  }

  registerRequest(
    sessionId: SessionId,
    streamId: StreamId,
    requestId: string | number,
    options: {
      timeoutMs?: number;
      onSettle?: (settlement: CancellationSettlement) => void;
    } = {},
  ): { signal: AbortSignal; complete: () => boolean; settled: Promise<CancellationSettlement> } {
    if (!sessionId || !streamId) {
      throw new Error('sessionId and streamId must be non-empty');
    }
    if (
      (typeof requestId !== 'string' && typeof requestId !== 'number') ||
      (typeof requestId === 'number' && !Number.isFinite(requestId)) ||
      (typeof requestId === 'string' && requestId.length === 0)
    ) {
      throw new TypeError('requestId must be a non-empty string or finite number');
    }

    const key = InFlightRequestRegistry.makeKey(sessionId, requestId);
    if (this.byKey.has(key)) {
      this.finalizeKey(key, 'client_cancelled', 'Superseded duplicate requestId');
    }

    const controller = new AbortController();
    let resolveSettled!: (s: CancellationSettlement) => void;
    const settled = new Promise<CancellationSettlement>((resolve) => {
      resolveSettled = resolve;
    });

    const userOnSettle = options.onSettle;
    const wrappedOnSettle = (s: CancellationSettlement): void => {
      resolveSettled(s);
      userOnSettle?.(s);
    };

    let timer: ReturnType<typeof setTimeout> | null = null;
    if (options.timeoutMs !== undefined) {
      if (!Number.isFinite(options.timeoutMs) || options.timeoutMs <= 0) {
        throw new RangeError(`timeoutMs must be positive, got ${options.timeoutMs}`);
      }
      timer = setTimeout(() => {
        this.finalizeKey(key, 'timeout', `Timed out after ${options.timeoutMs}ms`);
      }, options.timeoutMs);
    }

    const entry: TrackedRequest = {
      key,
      sessionId,
      streamId,
      requestId,
      controller,
      timer,
      onSettle: wrappedOnSettle,
    };
    this.byKey.set(key, entry);

    let streamSet = this.keysByStream.get(streamId);
    if (!streamSet) {
      streamSet = new Set();
      this.keysByStream.set(streamId, streamSet);
    }
    streamSet.add(key);

    let sessSet = this.keysBySession.get(sessionId);
    if (!sessSet) {
      sessSet = new Set();
      this.keysBySession.set(sessionId, sessSet);
    }
    sessSet.add(key);

    return {
      signal: controller.signal,
      complete: () => this.finalizeKey(key, 'completed'),
      settled,
    };
  }

  private finalizeKey(key: string, kind: CancellationSettlementKind, reason?: string): boolean {
    const entry = this.byKey.get(key);
    if (!entry) return false;
    this.byKey.delete(key);

    if (entry.timer !== null) {
      clearTimeout(entry.timer);
    }

    const sSet = this.keysByStream.get(entry.streamId);
    if (sSet) {
      sSet.delete(key);
      if (sSet.size === 0) this.keysByStream.delete(entry.streamId);
    }

    const sessSet = this.keysBySession.get(entry.sessionId);
    if (sessSet) {
      sessSet.delete(key);
      if (sessSet.size === 0) this.keysBySession.delete(entry.sessionId);
    }

    const settlement: CancellationSettlement = {
      sessionId: entry.sessionId,
      streamId: entry.streamId,
      requestId: entry.requestId,
      kind,
      ...(reason !== undefined ? { reason } : {}),
      settledAtMs: this.now(),
    };

    if (kind !== 'completed' && !entry.controller.signal.aborted) {
      entry.controller.abort(settlement);
    }
    entry.onSettle?.(settlement);
    return true;
  }

  /**
   * Handles MCP `notifications/cancelled` (`{ requestId, reason? }`), aborting and settling
   * the matching Streamable HTTP `POST` immediately.
   */
  cancelRequest(sessionId: SessionId, requestId: string | number, reason?: string): boolean {
    const key = InFlightRequestRegistry.makeKey(sessionId, requestId);
    return this.finalizeKey(key, 'client_cancelled', reason);
  }

  handleJsonRpcNotification(sessionId: SessionId, message: JsonRpcMessage): boolean {
    if (message.method !== 'notifications/cancelled') return false;
    const params = message.params as { requestId?: unknown; reason?: unknown } | undefined;
    if (!params || (typeof params.requestId !== 'string' && typeof params.requestId !== 'number')) {
      return false;
    }
    const reason = typeof params.reason === 'string' ? params.reason : undefined;
    return this.cancelRequest(sessionId, params.requestId, reason);
  }

  abortStream(streamId: StreamId, reason = 'Stream disconnected'): number {
    const keys = Array.from(this.keysByStream.get(streamId) ?? []);
    let count = 0;
    for (const k of keys) {
      if (this.finalizeKey(k, 'stream_disconnected', reason)) count++;
    }
    return count;
  }

  abortSession(sessionId: SessionId, reason = 'Session revoked'): number {
    const keys = Array.from(this.keysBySession.get(sessionId) ?? []);
    let count = 0;
    for (const k of keys) {
      if (this.finalizeKey(k, 'session_revoked', reason)) count++;
    }
    return count;
  }
}

export interface ReplayAuditReport {
  ok: boolean;
  expectedStreamId: StreamId;
  returnedStreamId: StreamId;
  replayedCount: number;
  violations: string[];
}

/**
 * Verifies an `McpEventStore` replay pass against `@modelcontextprotocol/sdk` `#3366` invariants:
 * 1. `replayEventsAfter` returns the exact requested `streamId` unchanged (never `_GET_stream` coercion).
 * 2. Every replayed `EventId` belongs strictly to `expectedStreamId` (zero cross-stream leakage).
 * 3. Sequence numbers are strictly monotonic (`seq_i > seq_{i-1} > cursorSeq`) with zero duplicates.
 */
export async function verifyStreamReplayOrder(
  store: McpEventStore,
  lastEventId: EventId,
): Promise<ReplayAuditReport> {
  const { streamId: expectedStreamId, seq: cursorSeq } = decodeEventId(lastEventId);
  const violations: string[] = [];
  let prevSeq = cursorSeq;
  let replayedCount = 0;

  const returnedStreamId = await store.replayEventsAfter(lastEventId, {
    send: async (eventId) => {
      replayedCount += 1;
      const decoded = decodeEventId(eventId);
      if (decoded.streamId !== expectedStreamId) {
        violations.push(
          `Cross-stream event leak: expected '${expectedStreamId}', got '${decoded.streamId}' (${eventId})`,
        );
      }
      if (decoded.seq <= prevSeq) {
        violations.push(
          `Non-monotonic or duplicate replay sequence: got seq=${decoded.seq} after prevSeq=${prevSeq}`,
        );
      }
      prevSeq = decoded.seq;
    },
  });

  if (returnedStreamId !== expectedStreamId) {
    violations.push(
      `Returned streamId '${returnedStreamId}' did not preserve requested streamId '${expectedStreamId}' (SDK #3366 violation)`,
    );
  }

  return {
    ok: violations.length === 0,
    expectedStreamId,
    returnedStreamId,
    replayedCount,
    violations,
  };
}
