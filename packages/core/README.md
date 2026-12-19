# @do-sync-engine/core

Zero-dependency engine for synchronizing query subscribers after mutations.

## Usage

```ts
import { cloneTopic, SyncEngine, topicKey } from "@do-sync-engine/core";
import type { Mutation, Query } from "@do-sync-engine/core";

const queries = {
  allTodos: {
    tables: ["todos"],
    run: () => db.query("SELECT * FROM todos ORDER BY id"),
  } satisfies Query<[], Todo[]>,
};

const mutations = {
  addTodo: {
    tables: ["todos"],
    run: (title: string) => db.execute("INSERT INTO todos (title) VALUES (?)", title),
  } satisfies Mutation<[string], unknown>,
};

const engine = new SyncEngine({ queries, mutations });

// Topics are plain { name, params } objects matched structurally.
const topic = { name: "allTodos", params: [] } as const;
const unsubscribe = engine.subscribe(topic, ({ topic, value }) => {
  console.log(topic.name, value);
});

// Returns the mutation result and notifies subscribers whose tables overlap.
engine.sync("addTodo", ["Buy milk"]);

// Unsubscribe directly or via `using subscription = engine.subscribe(...)`.
unsubscribe();

// Compute the canonical structural key for indexing topics in a Map.
const key = topicKey(topic);

// Copy a Topic once (name and params only), for example before you store it.
const copy = cloneTopic(topic);
```

A `Topic` is a plain `{ name, params }` object. Params are deep-cloned on subscribe and delivery, so caller or listener mutation cannot corrupt stored query inputs. Structurally equivalent topic objects share one query evaluation per `sync` (plain object key order is ignored, `null` and `undefined` remain distinct, and `bigint`, `Date`, `Uint8Array` slices, `Map`, and `Set` are supported).

Delivery is deduplicated per subscription using an internal 128-bit streaming fingerprint stored in O(1) memory. `subscribe` always delivers the initial snapshot and records its fingerprint, so unchanged `sync` updates are skipped and subscribing the same listener to multiple topics never triggers alternating-topic re-sends.

Operations must be synchronous. Core throws plain `Error` subclasses (`UnknownQueryError`, `UnknownMutationError`, `QueryExecutionError`, `MutationExecutionError` with `cause`) on unknown operations, thrown exceptions, returned `Error` values (such as adapter errors), or returned thenables.

If a listener calls `sync` during delivery, the outer `sync` call delivers that change before it returns. If listeners throw, `sync` still delivers all queued changes to the other listeners and then throws: the single listener error, or an `AggregateError` with the errors in delivery order. If a query fails in a later batch, no listener gets that batch. `sync` throws that query error unchanged; only if listeners failed before it, `sync` throws an `AggregateError` with the query error as the last item.

Core also exports the type-only `SyncTransport`, `SyncConnection`, and `SyncTransportHandlers` seam (zero runtime bytes) so client stores can swap wire transports and in-memory test adapters. The seam has these rules:

- A transport can call a handler inline, also before `connect()` returns.
- If an operation throws, the transport rejected it locally and sent nothing.
- `onError` reports an error that the transport cannot correlate with one operation. It is not an acknowledgement.
- `onClose` is terminal: a transport calls it at most once per connection, and calls no handler after it.

## Development

Run from `packages/core`:

```bash
vp test      # unit tests
vp check     # format, lint, types
vp pack      # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
