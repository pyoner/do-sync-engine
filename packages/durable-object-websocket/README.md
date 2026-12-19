# @do-sync-engine/durable-object-websocket

Zero-dependency WebSocket transport that connects browsers to a Cloudflare Durable Object running `@do-sync-engine/core`. Uses fire-and-forget JSON messages by default, with optional custom `{ encode, decode }` codec hooks.

## Usage

Server (`@do-sync-engine/durable-object-websocket`):

```ts
import { SyncEngine } from "@do-sync-engine/core";
import { DurableObjectWebSocket } from "@do-sync-engine/durable-object-websocket";

export class TodoStore extends DurableObjectWebSocket<Env, Queries, Mutations> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(
      ctx,
      env,
      () => new SyncEngine({ queries: createQueries(ctx), mutations: createMutations(ctx) }),
    );
  }
}

export default {
  fetch: (request, env) => env.TODO_STORE.getByName("default").fetch(request),
} satisfies ExportedHandler<Env>;
```

Or compose `upgradeWebSocket(engine, request, options?)` inside any `DurableObject` that also handles HTTP routes, alarms, or multiple engines:

```ts
import { DurableObject } from "cloudflare:workers";
import { upgradeWebSocket } from "@do-sync-engine/durable-object-websocket";

export class TodoStore extends DurableObject<Env> {
  fetch(request: Request): Response {
    if (new URL(request.url).pathname === "/health") return new Response("ok");
    return upgradeWebSocket(this.#engine, request);
  }
}
```

Browser client (`@do-sync-engine/durable-object-websocket/client`, zero `cloudflare:workers` import):

```ts
import { createWebSocketTransport } from "@do-sync-engine/durable-object-websocket/client";

const transport = createWebSocketTransport<Queries, Mutations>({
  url: "wss://example.com/api/todos",
});
```

Bind the class as a Durable Object in `wrangler.jsonc`. Non-WebSocket requests to the object get a `400` response.

- `@do-sync-engine/durable-object-websocket` — `DurableObjectWebSocket`, `upgradeWebSocket`, `SocketSession`, `jsonCodec`, and wire/socket types.
- `@do-sync-engine/durable-object-websocket/client` — `createWebSocketTransport` and `jsonCodec` for browsers and custom WebSocket clients.

### Wire protocol

- Client → server: `{ type: "subscribe", topic }`, `{ type: "unsubscribe", topic }`, `{ type: "sync", mutation, params }`
- Server → client: `{ type: "event", topic, value }`, `{ type: "error", name?, message }`

Pass `{ codec: { encode, decode } }` to both `DurableObjectWebSocket` / `SocketSession` and `createWebSocketTransport` when you need values JSON cannot preserve (such as `bigint`, `Date`, `Uint8Array`, or `undefined`).

## Development

```bash
vp test    # tests (Workers pool)
vp check   # format, lint, types
vp pack    # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
