---
status: accepted
---

# Cloudflare Durable Object WebSocket Hibernation

`@do-sync-engine/durable-object-websocket` uses the Cloudflare Durable Object WebSocket Hibernation API (`ctx.acceptWebSocket`, `ctx.getWebSockets`, `ws.serializeAttachment`, `webSocketMessage`, `webSocketClose`, `webSocketError`) as the single Durable Object mode via `WebSocketHub` and `DurableObjectWebSocket`, while keeping `SocketSession` for standard `addEventListener` sockets.

## Considered Options

- **Keep non-hibernating `server.accept()` alongside a separate hibernation class**: avoids a breaking change on `upgradeWebSocket`, but keeps idle Durable Objects billed for duration by default and duplicates DO routing code.
- **Persist subscriptions in a managed DO SQLite table**: removes the 16 KB attachment cap, but introduces an implicit table inside user-owned Durable Object databases.
- **Hibernation as the single DO mode with `ws.serializeAttachment()` (chosen)**: lets idle Durable Objects hibernate automatically with zero SQLite schema changes; persisting topics before subscribing rolls back cleanly if the 16 KB per-socket attachment limit is exceeded.

## Consequences

- `upgradeWebSocket` is replaced by the composable `WebSocketHub`, which wires `upgrade`, `webSocketMessage`, `webSocketClose`, and `webSocketError`.
- On wake from hibernation, `WebSocketHub` rehydrates subscriptions from `ctx.getWebSockets(tag)` silently (seeding `SyncEngine` deduplication without re-sending unchanged snapshots) and prunes topics whose queries no longer exist.
- Each socket's serialized topic list must fit within Cloudflare's 16 KB `serializeAttachment()` limit; overflowing subscriptions throw back an `{ type: "error" }` frame and leave existing subscriptions intact.
