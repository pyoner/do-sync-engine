---
status: accepted
---

# Plain WebSocket protocol and client transport seam

We removed `capnweb` across the monorepo, replaced it with a zero-dependency fire-and-forget JSON WebSocket protocol (with optional `encode`/`decode` codec hooks) inside `@do-sync-engine/durable-object-websocket`, and placed a type-only `SyncTransport` seam in `@do-sync-engine/core` between client stores and wire transports.

## Considered Options

- **Keep `capnweb` RPC**: provides typed promise-returning remote calls and rich serialization out of the box, but adds third-party runtime dependency and stub-disposal lifecycle across both server and client packages.
- **Request-ID correlated custom protocol**: supports awaiting per-command acknowledgements over raw WebSockets, but requires pending-promise maps and timeout bookkeeping that fire-and-forget store commands do not need.
- **Fire-and-forget JSON WebSocket protocol + `SyncTransport` seam (chosen)**: zero third-party runtime dependencies on the transport package, plain DevTools-readable JSON by default with opt-in custom codecs, and complete decoupling of `@do-sync-engine/xstate-store` from WebSocket and Cloudflare server packages.

## Consequences

- `@do-sync-engine/durable-object-websocket` carries zero third-party runtime dependencies and owns both server (`.`) and browser client (`./client`) protocol implementations in one package.
- `@do-sync-engine/xstate-store` depends only on `@do-sync-engine/core` and `@xstate/store`, drops `transport: WebSocket | null` from reactive context, and tests all subscription, sync, and error flows in-process against a real `SyncEngine`.
- Default wire serialization supports standard JSON values; callers needing `bigint`, `Date`, `Uint8Array`, or `undefined` preservation pass a custom `{ encode, decode }` codec to server and client.
