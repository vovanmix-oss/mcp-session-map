export type StreamId = string;
export type SessionId = string;
export type EventId = string;

export interface JsonRpcMessage {
  jsonrpc: '2.0';
  id?: string | number | null;
  method?: string;
  params?: unknown;
  result?: unknown;
  error?: { code: number; message: string; data?: unknown };
  [key: string]: unknown;
}

/**
 * Compatible directly with `@modelcontextprotocol/sdk` StreamableHTTPServerTransport `EventStore`.
 */
export interface McpEventStore {
  storeEvent(streamId: StreamId, message: JsonRpcMessage | Record<string, unknown>): Promise<EventId>;
  replayEventsAfter(
    lastEventId: EventId,
    options: { send: (eventId: EventId, message: JsonRpcMessage) => Promise<void> },
  ): Promise<StreamId>;
  getStreamIdForEventId?(eventId: EventId): Promise<StreamId | undefined>;
}

export interface SessionBinding {
  sessionId: SessionId;
  streamId: StreamId;
  workerOwner?: string;
  createdAtMs: number;
  updatedAtMs: number;
  expiresAtMs: number;
  metadata?: Record<string, string>;
}

export interface SessionStreamStore extends McpEventStore {
  bindSessionStream(
    sessionId: SessionId,
    streamId: StreamId,
    options?: { workerOwner?: string; metadata?: Record<string, string>; ttlMs?: number },
  ): Promise<SessionBinding>;
  resolveSessionForStream(streamId: StreamId): Promise<SessionId | null>;
  listStreamsForSession(sessionId: SessionId): Promise<StreamId[]>;
  revokeSession(sessionId: SessionId): Promise<void>;
}

/**
 * Encodes a self-routing `EventId` (`<base64url(streamId)>.<12-digit-seq>`) so stateless
 * horizontal workers receiving `Last-Event-ID` immediately recover `streamId` in O(1)
 * without a secondary lookup table scan.
 */
export function encodeEventId(streamId: StreamId, seq: number): EventId {
  if (!streamId) throw new Error('streamId must be non-empty');
  if (!Number.isSafeInteger(seq) || seq < 1) throw new RangeError(`Invalid sequence number ${seq}`);
  const b64 = Buffer.from(streamId, 'utf8').toString('base64url');
  return `${b64}.${String(seq).padStart(12, '0')}`;
}

export function decodeEventId(eventId: EventId): { streamId: StreamId; seq: number } {
  const dot = eventId.lastIndexOf('.');
  if (dot <= 0) {
    throw new Error(`Malformed MCP EventId '${eventId}'`);
  }
  const b64 = eventId.slice(0, dot);
  const seqStr = eventId.slice(dot + 1);
  if (!/^[A-Za-z0-9_-]+$/.test(b64)) {
    throw new Error(`Malformed base64url streamId in MCP EventId '${eventId}'`);
  }
  if (!/^\d{1,16}$/.test(seqStr)) {
    throw new Error(`Malformed sequence in MCP EventId '${eventId}'`);
  }
  const rawBuf = Buffer.from(b64, 'base64url');
  const streamId = rawBuf.toString('utf8');
  if (!streamId || Buffer.from(streamId, 'utf8').toString('base64url') !== b64) {
    throw new Error(`Malformed non-canonical UTF-8 base64url streamId in MCP EventId '${eventId}'`);
  }
  const seq = Number(seqStr);
  if (!Number.isSafeInteger(seq) || seq < 1) {
    throw new Error(`Invalid decoded MCP EventId '${eventId}'`);
  }
  return { streamId, seq };
}
