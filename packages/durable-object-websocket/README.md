# @do-sync-engine/durable-object-websocket

WebSocket transport that connects browsers to a Cloudflare Durable Object running `@do-sync-engine/core`. Define a schema-first protocol once with `createProtocol()`; Effect v4 canonical JSON codecs (`Schema.toCodecJson`) validate and serialize messages (including `Date`, `BigInt`, `URL`, `Option`, and custom schemas) on both ends and across Durable Object hibernation.

## Usage

Define a shared protocol contract (safe for both Worker and browser):

```ts
import { Schema } from "effect";
import { createProtocol } from "@do-sync-engine/durable-object-websocket/protocol";

export const Todo = Schema.Struct({
  id: Schema.Number,
  title: Schema.String,
});

export const todoProtocol = createProtocol({
  queries: {
    allTodos: { result: Schema.Array(Todo) }, // params defaults to []
  },
  mutations: {
    addTodo: { params: Schema.Tuple([Schema.String]) },
  },
});
```

Extend `DurableObjectWebSocket` and pass the protocol plus an `Effect` that builds a `SyncEngine` (see `makeSyncEngine`). The effect runs once, synchronously, in the constructor, so any services it needs must already be provided. Wrap setup that touches storage (such as `CREATE TABLE`) in `Effect.suspend` or `Effect.gen` so it runs when the effect runs.

```ts
import { makeSyncEngine } from "@do-sync-engine/core";
import { DurableObjectWebSocket } from "@do-sync-engine/durable-object-websocket";
import { todoProtocol } from "./todo-protocol";

export class TodoStore extends DurableObjectWebSocket<Env, typeof todoProtocol> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(
      ctx,
      env,
      todoProtocol,
      makeSyncEngine({ queries: createQueries(ctx), mutations: createMutations(ctx) }),
    );
  }
}

// In the Worker: forward WebSocket upgrade requests to the object.
export default {
  fetch: (request, env) => env.TODO_STORE.getByName("default").fetch(request),
} satisfies ExportedHandler<Env>;
```

Bind the class as a Durable Object in `wrangler.jsonc`. Non-WebSocket requests to the object get a `400` response.

- `@do-sync-engine/durable-object-websocket` — `DurableObjectWebSocket`, `createProtocol`, `InvalidMessageError`, and protocol types.
- `@do-sync-engine/durable-object-websocket/protocol` — `createProtocol`, `InvalidMessageError`, and message/protocol types (safe for browser bundles; depends on `effect` and `@do-sync-engine/core`).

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

Sockets use the [WebSocket Hibernation API](https://developers.cloudflare.com/durable-objects/best-practices/websockets/) and persist each socket's subscribed topics via `ws.serializeAttachment()` encoded with the protocol's canonical JSON codecs (subject to Cloudflare's 2 KB per-socket attachment limit). When the Durable Object wakes from hibernation, the constructor restores subscriptions into the engine silently without running queries or closing sockets — connected clients stay online and receive future updates on the same WebSocket.

Subclasses that override `fetch`, `webSocketMessage`, `webSocketClose` or `webSocketError` must call `super`.

## Development

```bash
vp test    # tests (Workers pool)
vp check   # format, lint, types
vp pack    # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
