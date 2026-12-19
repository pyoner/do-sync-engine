---
status: accepted
---

# Cloudflare Durable Object WebSocket Hibernation

`@do-sync-engine/durable-object-websocket` uses the Cloudflare Durable Object WebSocket Hibernation API (`ctx.acceptWebSocket`, `ctx.getWebSockets`, `ws.serializeAttachment`, `webSocketMessage`, `webSocketClose`, `webSocketError`) as the only server mode, through `WebSocketHub` and `DurableObjectWebSocket`.

## Considered Options

- **Keep non-hibernating `server.accept()` alongside a separate hibernation class**: avoids a breaking change on `upgradeWebSocket`, but keeps idle Durable Objects billed for duration by default and duplicates DO routing code.
- **Persist subscriptions in a managed DO SQLite table**: removes the 16 KB attachment cap, but introduces an implicit table inside user-owned Durable Object databases.
- **Hibernation as the single DO mode with `ws.serializeAttachment()` (chosen)**: lets idle Durable Objects hibernate automatically with zero SQLite schema changes; persisting topics before subscribing rolls back cleanly if the 16 KB per-socket attachment limit is exceeded.

## Consequences

- `upgradeWebSocket` is replaced by the composable `WebSocketHub`, which wires `upgrade`, `accept`, `webSocketMessage`, `webSocketClose`, and `webSocketError`.
- On wake from hibernation, `WebSocketHub` rehydrates subscriptions from `ctx.getWebSockets(tag)` silently (seeding `SyncEngine` deduplication without re-sending unchanged snapshots) and prunes topics whose queries no longer exist.
- Each socket's serialized topic list must fit within Cloudflare's 16 KB `serializeAttachment()` limit; overflowing subscriptions throw back an `{ type: "error" }` frame and leave existing subscriptions intact.

## Amendment: one connection owner

- Hibernation is the only server mode. `SocketSession` and its server-only socket types are removed. Standard `addEventListener` servers are not supported.
- `WebSocketHub` is also exported from `./hub`, which does not import `cloudflare:workers` and loads in Node. This does not add support for standard WebSocket servers.
- `accept(ws)` owns `ctx.acceptWebSocket`, the initial attachment, and registration, and does nothing for a socket the hub already owns. `upgrade()` calls it. The hub registers sockets only through `accept(ws)` or wake, never from a frame.
- A Durable Object can host several hubs with different tags and forward every WebSocket event to each hub. A hub therefore ignores messages, closes and errors of sockets it does not own: they belong to another hub, or this hub already closed them. It does not close them.
- Disposing a hub cancels its Subscriptions and closes its sockets with 1001.
- A socket that cannot receive an Event (encoding fails or `send` throws), or whose attachment cannot be updated to match its Subscriptions, is closed with 1011 and all its Subscriptions are cancelled. Encodable Query and protocol errors stay non-terminal `{ type: "error" }` frames.
- Wake restores one socket at a time, silently. It removes invalid, unknown and duplicate topics and writes the cleaned list while the socket is live. A failure on one socket does not stop its siblings.
- Write invariant: construct the hub before changing watched data, and run those writes through `SyncEngine.sync`. Wake seeds deduplication from the current data. A migration that runs before restore can therefore seed a new fingerprint, and connected clients do not get the changed value. If this order cannot be guaranteed, resynchronize clients explicitly (for example, close the sockets so clients reconnect and subscribe again).
- Caching Query results across wake is deferred until wake cost is measured.
