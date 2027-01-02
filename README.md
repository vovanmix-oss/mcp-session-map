# mcp-session-map

Zero-dependency **MCP Streamable HTTP `EventStore`**, **O(1) `sessionId <-> streamId` multi-replica router**, **constant-time SHA-256 session credential binding guard**, **in-flight JSON-RPC cancellation & `POST` settlement registry**, and **SDK `#3366` ordered-replay verifier** across Memory, crash-safe File WAL, Redis/Valkey, and SQL (SQLite/PostgreSQL).

## Why `mcp-session-map`?

`@modelcontextprotocol/sdk` ships only a single-process `InMemoryEventStore`, leaving four production gaps in horizontally scaled Streamable HTTP deployments:
1. **Multi-Replica `Last-Event-ID` Resumability (`Memory`, `FileWal`, `Redis/Valkey`, `SQLite/Postgres`):** Encodes self-routing `<base64url(streamId)>.<12-digit-seq>` event IDs so any stateless worker recovers `streamId` in O(1) and replays missed SSE frames in strict stored order.
2. **SDK `#3366` Per-Stream Replay Isolation (`verifyStreamReplayOrder`):** Certifies that `replayEventsAfter(lastEventId)` returns the exact requested `streamId` unchanged (never coercing to legacy `_GET_stream`), never leaks cross-stream frames, and never repeats sequence numbers.
3. **Cross-Tenant `Mcp-Session-Id` Hijack Prevention (`SessionCredentialGuard`):** Binds each initialized `Mcp-Session-Id` to a 32-byte SHA-256 / HMAC-SHA-256 digest of the caller's `Authorization` token without persisting plaintext secrets, rejecting cross-tenant session reuse across `POST`, `GET`, and `DELETE /mcp` via `crypto.timingSafeEqual`.
4. **Deterministic Cancellation Settlement (`InFlightRequestRegistry`):** Solves hung Streamable HTTP `POST` requests on `notifications/cancelled` (`@modelcontextprotocol/sdk#3053`), stream disconnect, timeout, or `DELETE /mcp` session revocation.

## Quick Start

```ts
import {
  MemorySessionEventStore,
  SessionCredentialGuard,
  InFlightRequestRegistry,
  verifyStreamReplayOrder,
} from 'mcp-session-map';

const store = new MemorySessionEventStore();
const guard = new SessionCredentialGuard({ pepper: process.env.SESSION_PEPPER });
const inflight = new InFlightRequestRegistry();

guard.bindSessionCredential('sess-1', req.headers.authorization);
await store.bindSessionStream('sess-1', 'stream-post-1');

// Verify credential on subsequent POST / GET / DELETE
guard.verifySessionCredential('sess-1', req.headers.authorization);

// Settle active POST stream cleanly when client sends notifications/cancelled
const tracked = inflight.registerRequest('sess-1', 'stream-post-1', 42);
inflight.handleJsonRpcNotification('sess-1', {
  jsonrpc: '2.0',
  method: 'notifications/cancelled',
  params: { requestId: 42, reason: 'User cancelled' },
});
```

## License

MIT
