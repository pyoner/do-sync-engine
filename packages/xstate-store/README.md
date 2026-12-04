# @do-sync-engine/xstate-store

Client-side store for `@do-sync-engine`. `createSyncStore()` connects to a Durable Object over WebSocket using a shared `createProtocol()` contract and keeps an [XState Store](https://stately.ai/docs/xstate-store) in sync with live query results, so UI frameworks can read server state like any other store.

## Usage

```ts
import { createSyncStore } from "@do-sync-engine/xstate-store";
import { todoProtocol } from "./todo-protocol";

const sync = createSyncStore({
  url: "wss://example.com/api/todos",
  protocol: todoProtocol,
});

sync.store.subscribe((snapshot) => console.log(snapshot.context.status, snapshot.context.topics));

sync.connect();
// When status is "ready": results appear in store.context.topics[key].
sync.subscribe({ name: "allTodos", params: [] }, "todos");
sync.sync("addTodo", ["Buy milk"]);

sync.unsubscribe({ name: "allTodos", params: [] }, "todos");
sync.disconnect();
sync[Symbol.dispose](); // close the socket and stop the store
```

Query/mutation types and wire codecs are derived from `protocol` (`Schema.toCodecJson`), so no manual type arguments are needed and domain types (`Date`, `BigInt`, `URL`, `Option`, etc.) round-trip automatically.

`status` is `idle`, `connecting`, `ready` or `disconnected`. `error` holds the last connection, decode, or server error. Query results in `context.topics` and in the `synced` event are typed deeply readonly (`ReadonlyDeep`), so mutating them fails to compile; the check is type-only.

Because `@do-sync-engine/durable-object-websocket` persists subscriptions via the WebSocket Hibernation API, the WebSocket stays open across Durable Object hibernation — no reconnect or resubscribe is needed.

## Development

```bash
vp test    # unit tests
vp check   # format, lint, types
vp pack    # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
