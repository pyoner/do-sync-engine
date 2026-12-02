# @do-sync-engine/xstate-store

Client-side store for `@do-sync-engine`. `createSyncStore()` connects to a Durable Object over WebSocket and keeps an [XState Store](https://stately.ai/docs/xstate-store) in sync with live query results, so UI frameworks can read server state like any other store.

## Usage

```ts
import { createSyncStore } from "@do-sync-engine/xstate-store";

const sync = createSyncStore<Queries, Mutations>({ url: "wss://example.com/api/todos" });

sync.store.subscribe((snapshot) => console.log(snapshot.context.status, snapshot.context.topics));

sync.connect();
// When status is "ready": results appear in store.context.topics[key].
sync.subscribe({ name: "allTodos", params: [] }, "todos");
sync.sync("addTodo", ["Buy milk"]);

sync.unsubscribe({ name: "allTodos", params: [] }, "todos");
sync.disconnect();
sync[Symbol.dispose](); // close the socket and stop the store
```

`status` is `idle`, `connecting`, `ready` or `disconnected`. `error` holds the last connection failure. Query results in `context.topics` and in the `synced` event are typed deeply readonly (`ReadonlyDeep`), so mutating them fails to compile; the check is type-only.

When the server closes the socket with code `4000` (the Durable Object woke from hibernation and lost the session), the store reconnects without leaving `ready`. Results in `context.topics` stay, it emits `reconnecting` and then `opened`, subscribes to the current topics again and resends syncs that had no reply (the server never applied them). `transport` is `null` until the new socket opens; commands sent in the meantime are queued. If the new socket fails, the store emits `closed` and goes `disconnected` as usual. Other close codes never trigger a resend, because the server may have applied the sync.

## Development

```bash
vp test    # unit tests
vp check   # format, lint, types
vp pack    # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
