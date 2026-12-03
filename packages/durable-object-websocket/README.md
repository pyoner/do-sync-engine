# @do-sync-engine/durable-object-websocket

WebSocket transport that connects browsers to a Cloudflare Durable Object running `@do-sync-engine/core`. Extend `DurableObjectWebSocket` on the server; clients exchange typed JSON (or custom codec) messages over WebSocket and stay connected across Durable Object hibernation.

## Usage

Extend `DurableObjectWebSocket` and pass it an `Effect` that builds a `SyncEngine` (see `makeSyncEngine`). The effect runs once, synchronously, in the constructor, so any services it needs must already be provided. Wrap setup that touches storage (such as `CREATE TABLE`) in `Effect.suspend` or `Effect.gen` so it runs when the effect runs.

```ts
import { makeSyncEngine } from "@do-sync-engine/core";
import { DurableObjectWebSocket } from "@do-sync-engine/durable-object-websocket";

export class TodoStore extends DurableObjectWebSocket<Env, Queries, Mutations> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(
      ctx,
      env,
      makeSyncEngine({ queries: createQueries(ctx), mutations: createMutations(ctx) }),
    );
  }
}

// In the Worker: forward WebSocket upgrade requests to the object.
export default {
  fetch: (request, env) => env.TODO_STORE.getByName("default").fetch(request),
} satisfies ExportedHandler<Env>;
```

Pass `{ codec }` as the optional 4th argument to `super(...)` to customize wire serialization (defaults to `jsonCodec`).

Bind the class as a Durable Object in `wrangler.jsonc`. Non-WebSocket requests to the object get a `400` response.

- `@do-sync-engine/durable-object-websocket` — `DurableObjectWebSocket`, `jsonCodec`, and protocol types.
- `@do-sync-engine/durable-object-websocket/protocol` — `jsonCodec`, `Codec`, and message types, with no runtime dependencies (safe for browser bundles).

### Protocol

Client → Server (`ClientMessage`):

- `{ _tag: "Subscribe", id?: string, topic: { name, params } }`
- `{ _tag: "Unsubscribe", id?: string, topic: { name, params } }`
- `{ _tag: "Sync", id?: string, mutation, params }`

Server → Client (`ServerMessage`):

- `{ _tag: "Update", topic, value }` — pushed on subscribe and whenever a mutation changes a table read by `topic`.
- `{ _tag: "Ack", id }` — sent after handling a client message **only** when the client supplied `id`.
- `{ _tag: "Error", id?: string, tag, message }` — sent when decoding, validation, or engine execution fails (preserving Effect error `_tag` values).

Queries and mutations run synchronously: an effect that suspends asynchronously returns an `Error` frame.

### Hibernation

Sockets use the [WebSocket Hibernation API](https://developers.cloudflare.com/durable-objects/best-practices/websockets/) and persist each socket's subscribed topics via `ws.serializeAttachment()` (subject to Cloudflare's 2 KB per-socket attachment limit). When the Durable Object wakes from hibernation, the constructor restores subscriptions into the engine silently without running queries or closing sockets — connected clients stay online and receive future updates on the same WebSocket.

Subclasses that override `fetch`, `webSocketMessage`, `webSocketClose` or `webSocketError` must call `super`.

## Development

```bash
vp test    # tests (Workers pool)
vp check   # format, lint, types
vp pack    # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
