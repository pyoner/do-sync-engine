---
status: accepted
---

# Zero-dependency throwing core module

`@do-sync-engine/core` carries zero third-party runtime dependencies (removing `@tykowale/ts-hash-map`, `ohash`, and `errore`) and throws plain `Error` subclasses (`UnknownQueryError`, `UnknownMutationError`, `QueryExecutionError`, `MutationExecutionError`) instead of returning `Error | T` unions. Although the repository defaults to `errore` for value-based error handling, `core` is an in-process module whose public declaration surface and portability benefit from standard throwing exceptions and zero runtime dependencies.

## Considered Options

- **Keep `errore` in `core`**: preserves repo-wide `Error | T` conventions, but retains a runtime dependency and leaks `errore` base types into `core`'s `.d.mts` declarations.
- **Zero-dependency `Error | T` return unions**: removes runtime dependencies while keeping value returns, but requires callers to unwrap every local `subscribe` and `sync` call manually without `errore` helpers.
- **Zero-dependency throwing `core` (chosen)**: removes all third-party runtime dependencies and uses native `Error` subclasses with standard `{ cause }` chains.

## Consequences

- `packages/core` ships with zero third-party runtime dependencies and clean standard TypeScript declarations.
- At the operation seam, `core` converts both thrown exceptions and returned `Error` instances from `Query` and `Mutation` adapters (including `drizzle-adapter` and `sql-regex-adapter`) into thrown `QueryExecutionError` or `MutationExecutionError` with `cause`, preventing silent mutation failures.
- `packages/durable-object-websocket` catches `core` exceptions at the RPC seam and returns `Error` values over RPC so remote callers keep value-based error handling.
