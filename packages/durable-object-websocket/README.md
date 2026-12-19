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

- `@do-sync-engine/durable-object-websocket` — `DurableObjectWebSocket`, `WebSocketHub`, `jsonCodec`, and wire/socket types. Workers only.
- `@do-sync-engine/durable-object-websocket/hub` — `WebSocketHub`, `jsonCodec`, and the same types, without `cloudflare:workers`. It loads in Node (for example, for tests with a fake `HibernationContext`). It does not add support for standard WebSocket servers: Durable Object Hibernation is the only server mode. The `upgrade(request: Request): Response` declaration needs the Fetch globals in your types: Workers types, `@types/node` (Node 18 or later), or the DOM library.
- `@do-sync-engine/durable-object-websocket/client` — `createWebSocketTransport` and `jsonCodec` for browsers and custom WebSocket clients.

### Hibernation behavior

- `hub.accept(ws)` calls `ctx.acceptWebSocket(ws, [tag])` (default tag `"do-sync-engine"`), writes an empty attachment, and registers the socket. `upgrade(request)` calls it for you. If the attachment write fails, `accept` closes the socket with 1011 and throws. Accepting a socket that the hub already owns does nothing.
- Subscribed topics persist per socket via `ws.serializeAttachment({ topics })` (Cloudflare's 16 KB per-socket limit, no extra SQLite tables). Attachments are written before registering with `SyncEngine`, so overflow leaves existing subscriptions untouched and sends an `{ type: "error" }` frame.
- On wake from hibernation, `WebSocketHub` restores each socket from `ctx.getWebSockets(tag)` silently (seeding deduplication without re-sending unchanged snapshots). It removes invalid, unknown, and duplicate topics and saves the cleaned list.
- The hub closes a socket with 1011 and cancels its subscriptions when it cannot deliver to it (the codec cannot encode an Event, or `send` throws) or cannot save its topic list.
- One Durable Object can host several hubs with different tags and forward each WebSocket event to all of them. A hub ignores messages, closes and errors of sockets that it does not own (another hub's sockets, or sockets it already closed): it does not close them, subscribe, or run a mutation.
- `hub[Symbol.dispose]()` cancels all subscriptions and closes every socket that the hub owns with 1001.
- Construct the hub before you change watched data, and make those writes with `SyncEngine.sync`. Wake seeds deduplication from current data, so a change made before restore is not sent to connected clients.

### Client behavior

- `subscribe`, `unsubscribe`, and `sync` throw before sending when the input is invalid or the codec fails to encode it. Nothing is sent in that case.
- **Breaking:** with the default `jsonCodec`, Topic params and mutation params must survive JSON unchanged. `undefined`, `NaN`, `Infinity`, `bigint`, symbols, functions, `Date`, `RegExp`, `Map`, `Set`, binary data, class instances, objects with `toJSON`, array holes, and cycles throw a `TypeError`. Use a custom codec for these values. Custom codecs get no JSON check.
- If `send` throws, the session ends: the transport closes the socket and calls `onClose` once with the send error as `cause`. After close or dispose, all operations do nothing.
- `{ type: "error" }` frames from the server go to `onError`. They do not identify the request that failed.

### Wire protocol

- Client → server: `{ type: "subscribe", topic }`, `{ type: "unsubscribe", topic }`, `{ type: "sync", mutation, params }`
- Server → client: `{ type: "event", topic, value }`, `{ type: "error", name?, message }`

Pass `{ codec: { encode, decode } }` to both server (`DurableObjectWebSocket` / `WebSocketHub`) and `createWebSocketTransport` when you need values JSON cannot preserve (such as `bigint`, `Date`, `Uint8Array`, or `undefined`).

## Development

```bash
vp test    # node + Workers pool tests
vp check   # format, lint, types
vp pack    # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
