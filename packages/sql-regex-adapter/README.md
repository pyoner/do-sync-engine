# @do-sync-engine/sql-regex-adapter

Zero-dependency SQL table extractor and SQLite adapter for `@do-sync-engine/core`. It parses `SELECT`, `INSERT`, `UPDATE`, and `DELETE` statements with regular expressions to detect affected tables (ignoring comments, string literals, and CTEs), and normalizes execution results across Node SQLite and Cloudflare Durable Object `SqlStorage`.

## Usage

```ts
import { SyncEngine } from "@do-sync-engine/core";
import { createAdapter, extractTables } from "@do-sync-engine/sql-regex-adapter";

// Pure table extraction (no database required):
const tables = extractTables("SELECT * FROM todos ORDER BY id"); // ReadonlySet { "todos" }

// Normalized queries and mutations for Node SQLite or Cloudflare DO `ctx.storage.sql`:
const sql = createAdapter(db);
const engine = new SyncEngine({
  queries: {
    allTodos: sql.query<[], Todo>("SELECT * FROM todos ORDER BY id"),
  },
  mutations: {
    addTodo: sql.mutation<[string]>("INSERT INTO todos (title) VALUES (?)"),
  },
});
```

`sql.query()` returns `Row[]` and `sql.mutation()` returns `{ rowsAffected, lastInsertRowid }` on both runtimes. Invalid databases, unsupported SQL, mismatched operation kinds, and execution errors throw `SqlAdapterError`.

## Development

```bash
vp test    # tests
vp check   # format, lint, types
vp pack    # build package
```

`exports` in `package.json` points at `src/` so workspace packages need no build. `vp pack` writes the `dist` paths into `publishConfig.exports`. Publish with `pnpm publish` only; `npm publish` ignores `publishConfig.exports` and would ship `src/` paths.
