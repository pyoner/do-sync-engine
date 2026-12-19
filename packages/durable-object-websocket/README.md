# @do-sync-engine/durable-object-websocket

Zero-dependency WebSocket transport that connects browsers to a Cloudflare Durable Object running `@do-sync-engine/core` with **WebSocket Hibernation**. Uses fire-and-forget JSON messages by default, with optional custom `{ encode, decode }` codec hooks.

## Usage

Server (`@do-sync-engine/durable-object-websocket`) — extends `DurableObjectWebSocket` for automatic hibernation:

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

Or compose `WebSocketHub` inside any `DurableObject` that also handles HTTP routes, alarms, or multiple engines:

```ts
import { DurableObject } from "cloudflare:workers";
import { WebSocketHub } from "@do-sync-engine/durable-object-websocket";

export class TodoStore extends DurableObject<Env> {
  readonly #hub: WebSocketHub<Queries, Mutations>;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.#hub = new WebSocketHub(ctx, createEngine(ctx));
  }

  fetch(request: Request): Response {
    if (new URL(request.url).pathname === "/health") return new Response("ok");
    return this.#hub.upgrade(request);
  }

  webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void {
    this.#hub.webSocketMessage(ws, message);
  }

  webSocketClose(ws: WebSocket, code: number, reason: string, wasClean: boolean): void {
    this.#hub.webSocketClose(ws, code, reason, wasClean);
  }

  webSocketError(ws: WebSocket, error: unknown): void {
    this.#hub.webSocketError(ws, error);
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

- `@do-sync-engine/durable-object-websocket` — `DurableObjectWebSocket`, `WebSocketHub`, `SocketSession` (for raw `addEventListener` sockets), `jsonCodec`, and wire/socket types.
- `@do-sync-engine/durable-object-websocket/client` — `createWebSocketTransport` and `jsonCodec` for browsers and custom WebSocket clients.

### Hibernation behavior

- Sockets are accepted via `ctx.acceptWebSocket(server, [tag])` (default tag `"do-sync-engine"`).
- Subscribed topics persist per socket via `ws.serializeAttachment({ topics })` (Cloudflare's 16 KB per-socket limit, no extra SQLite tables). Attachments are written before registering with `SyncEngine`, so overflow leaves existing subscriptions untouched and sends an `{ type: "error" }` frame.
- On wake from hibernation, `WebSocketHub` rehydrates from `ctx.getWebSockets(tag)` silently (seeding deduplication without re-sending unchanged snapshots) and prunes stale topics whose queries no longer exist.

### Wire protocol

- Client → server: `{ type: "subscribe", topic }`, `{ type: "unsubscribe", topic }`, `{ type: "sync", mutation, params }`
- Server → client: `{ type: "event", topic, value }`, `{ type: "error", name?, message }`

Pass `{ codec: { encode, decode } }` to both server (`DurableObjectWebSocket` / `WebSocketHub` / `SocketSession`) and `createWebSocketTransport` when you need values JSON cannot preserve (such as `bigint`, `Date`, `Uint8Array`, or `undefined`).

## Development

```bash
vp test    # node + Workers pool tests
vp check   # format, lint, types
vp pack    # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
