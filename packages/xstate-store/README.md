# @do-sync-engine/xstate-store

Client-side store for `@do-sync-engine`. `createSyncStore()` wraps any `SyncTransport` from `@do-sync-engine/core` and keeps an [XState Store](https://stately.ai/docs/xstate-store) in sync with live query results, so UI frameworks can read server state like any other store.

## Usage

```ts
import { createWebSocketTransport } from "@do-sync-engine/durable-object-websocket/client";
import { createSyncStore } from "@do-sync-engine/xstate-store";

const sync = createSyncStore({
  transport: createWebSocketTransport<Queries, Mutations>({
    url: "wss://example.com/api/todos",
  }),
});

sync.store.subscribe((snapshot) => console.log(snapshot.context.status, snapshot.context.topics));

// Attach listeners before connect(), so they also see an immediate open.
sync.store.on("opened", () => console.log("ready"));

// Subscribe in any status. The store sends the Topic when the connection opens.
sync.subscribe({ name: "allTodos", params: [] }, "todos");
sync.connect();

// Read results from the snapshot.
const todos = sync.store.getSnapshot().context.topics.todos;
```

Later, from user actions or when a component unmounts:

```ts
// Mutations run only when the status is "ready"; in other statuses the call does nothing.
sync.sync("addTodo", ["Buy milk"]);

sync.unsubscribe({ name: "allTodos", params: [] }, "todos");
sync.disconnect(); // pause: results clear, subscriptions stay for the next connect()
sync.connect(); // resume: the store sends the saved subscriptions again
sync[Symbol.dispose](); // end the store permanently, for example on logout
```

`status` is `idle`, `connecting`, `ready` or `disconnected`. `error` holds the last connection or command failure. Results appear in `store.getSnapshot().context.topics[key]`.

## Lifecycle

- **Subscriptions are desired state.** `subscribe(topic, key)` and `unsubscribe(topic, key)` work in every status. `key` defaults to `topic.name`. The store keeps a copy of the Topic, so later changes to your object have no effect.
- **Pause and resume.** `disconnect()` and an unexpected close both clear the visible results and keep the subscriptions. Only an explicit `connect()` opens a new connection and sends each distinct Topic again. The store does not reconnect automatically.
- **`ready` comes after the restore.** The store sends the saved Topics before it sets `ready`. Listeners that see `ready`, and `opened` listeners, can send commands immediately.
- **Shared Topics.** Keys that bind to the same Topic share one registration. A key that joins a Topic with a result gets that result immediately. The store releases the Topic when its last key unsubscribes. `unsubscribe` removes the key only if it is bound to that Topic.
- **Mutations are ready-only.** `sync()` in another status does nothing. The store never queues or replays a Mutation.
- **Errors.** The store reports the original error in `error`. If the transport rejects a new Topic before it sends it:
  - while the store is `ready`, the key keeps its previous Topic and result;
  - while the store restores Topics on `connect()`, the store removes that Topic and its keys, and restores the other Topics.

  An error report from the server does not identify a key, so the store does not change any binding. To retry a Topic that the server rejected, unsubscribe its last key and subscribe again, or reconnect.

- **Disposal.** `[Symbol.dispose]()` works in every status. It clears the subscriptions and disables all commands. On logout, dispose the store and create a new one: `disconnect()` keeps the previous user's subscriptions.

## Migration from the ready-only store

- `subscribe` and `unsubscribe` no longer do nothing outside `ready`. Remove `status === "ready"` checks around them.
- `disconnect()` no longer forgets subscriptions. Use `[Symbol.dispose]()` to end the store.
- `[Symbol.dispose]()` is no longer the same as `disconnect()`. It is permanent.
- `store` is a frozen read-only view. It has no `send`, `trigger`, `with`, `transition` or `inspect` (inspection events carry the writable store); use the `SyncStore` methods. `get`, `getSnapshot`, `getInitialSnapshot`, `subscribe`, `on`, `select` and `sessionId` remain, so XState selectors such as `useSelector` keep working. `store.can` has only `connect`, `disconnect`, `subscribe`, `unsubscribe` and `sync`.
- The store copies each Topic once with `cloneTopic` from `@do-sync-engine/core`. Proxy objects (for example, Svelte or Vue reactive state) work. Params that `topicKey` rejects, such as symbols or functions, fail with a `TypeError`.
- Command errors keep their original `Error` instance and `name`.

## Development

```bash
vp test    # unit tests (in-process via SyncEngine adapter)
vp check   # format, lint, types
vp pack    # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
