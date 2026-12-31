# mcp-session-map

Zero-dependency stateless resumability `EventStore` and bidirectional **`sessionId <-> streamId`** routing engine for `@modelcontextprotocol/sdk` Streamable HTTP servers — directly solving [`modelcontextprotocol/typescript-sdk#892`](https://github.com/modelcontextprotocol/typescript-sdk/issues/892) and [`#1058`](https://github.com/modelcontextprotocol/typescript-sdk/issues/1058) for multi-node horizontal scaling and worker restarts.

## Included Backends

1. **`MemorySessionEventStore`**: Bounded per-stream ring-buffer + TTL sweep for single-process servers and conformance tests.
2. **`FileWalSessionEventStore`**: Crash-safe append-only NDJSON Write-Ahead Log with atomic compaction for local-first agents without external databases.
3. **`SqlSessionEventStore`**: Driver-agnostic parameterized SQL adapter supporting PostgreSQL (`pg`) and SQLite (`node:sqlite` / `better-sqlite3`).
4. **`RedisSessionEventStore`**: Pluggable Redis/Valkey adapter (compatible with `ioredis`, `node-redis`, or built-in zero-dep RESP2 TCP socket client) storing session bindings, stream cursors, and replayable JSON-RPC frames with automatic TTL expiration.

## License

MIT
