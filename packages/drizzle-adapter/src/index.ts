import type { BaseParams, Mutation, Query } from "@do-sync-engine/core";

type SQLiteBuilder = { _: { result: unknown }; prepare(): unknown };
type SelectBuilder = SQLiteBuilder & { _: { tableName: unknown } };
type MutationBuilder = SQLiteBuilder & { _: { table: unknown } };
type ExecuteResult<Builder extends SQLiteBuilder> = Builder["_"]["result"];
type PreparedExecuteParams<Builder extends SQLiteBuilder> =
  ReturnType<Builder["prepare"]> extends { execute: (...params: infer Params) => unknown }
    ? Params
    : never;
type PreparedInternals = {
  resultKind: "sync" | "async";
  queryMetadata?: { tables?: unknown };
  execute(...params: unknown[]): { sync(): unknown };
};

export class DrizzleAdapterError extends Error {
  override readonly name = "DrizzleAdapterError";

  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
  }
}

export function adapter<Builder extends SelectBuilder>(
  builder: Builder,
): Query<PreparedExecuteParams<Builder> & BaseParams, ExecuteResult<Builder>>;
export function adapter<Builder extends MutationBuilder>(
  builder: Builder,
): Mutation<PreparedExecuteParams<Builder> & BaseParams, ExecuteResult<Builder>>;
export function adapter(builder: { prepare(): unknown }) {
  let prepared: PreparedInternals;
  try {
    prepared = builder.prepare() as PreparedInternals;
  } catch (cause) {
    throw new DrizzleAdapterError("adapter() could not prepare Drizzle SQLite builder", { cause });
  }
  if (prepared.resultKind !== "sync") {
    throw new DrizzleAdapterError("adapter() requires a synchronous Drizzle SQLite builder");
  }
  const tables = prepared.queryMetadata?.tables;
  if (
    !Array.isArray(tables) ||
    !tables.every((table): table is string => typeof table === "string")
  ) {
    throw new DrizzleAdapterError("adapter() could not read Drizzle table metadata");
  }
  return {
    tables: new Set(tables),
    run(...params: unknown[]) {
      try {
        return prepared.execute(...params).sync();
      } catch (cause) {
        throw new DrizzleAdapterError("Drizzle execution failed", { cause });
      }
    },
  };
}
