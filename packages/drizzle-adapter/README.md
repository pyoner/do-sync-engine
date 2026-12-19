# @do-sync-engine/drizzle-adapter

Use [Drizzle ORM](https://orm.drizzle.team) SQLite queries and mutations with `@do-sync-engine/core`. Zero third-party runtime dependencies (peer: `drizzle-orm`). Wrap a Drizzle builder with `adapter()` to get a query or mutation that already knows which tables it touches, so subscribers refresh when those tables change.

## Usage

```ts
import { SyncEngine } from "@do-sync-engine/core";
import { adapter } from "@do-sync-engine/drizzle-adapter";

// Works with synchronous Drizzle SQLite builders (e.g. Durable Object SQLite, node:sqlite).
const engine = new SyncEngine({
  queries: { allTodos: adapter(db.select().from(todos)) },
  mutations: { addTodo: adapter(db.insert(todos).values({ title: "Buy milk" })) },
});
```

Invalid, asynchronous, or failing builders throw `DrizzleAdapterError` (with `cause` when wrapping an underlying error).

## Development

```bash
vp test    # unit tests
vp check   # format, lint, types
vp pack    # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
