import type { Mutation, Query } from "@do-sync-engine/core";
import { extractTables, parseSql, SqlAdapterError, type SqlOperationKind } from "./tables.ts";

export { extractTables, SqlAdapterError };
export type { SqlOperationKind };

export type SqlValue = string | number | boolean | null | bigint | Uint8Array;
export type SqlRow = Record<string, SqlValue>;
export type SqlParameter = string | number | null | bigint | Uint8Array;
export type MutationMetadata = {
  readonly rowsAffected: number;
  readonly lastInsertRowid: number | bigint | null;
};

export type NodeSqliteDatabase = {
  prepare(sql: string): {
    all(...params: SqlParameter[]): unknown[];
    run(...params: SqlParameter[]): { changes: number | bigint; lastInsertRowid: number | bigint };
  };
};

export type CloudflareSqlCursor = {
  toArray(): unknown[];
  readonly rowsWritten?: number;
};

export type CloudflareSqlStorage = {
  exec(sql: string, ...params: SqlParameter[]): CloudflareSqlCursor;
};

export type SqlAdapterDatabase = NodeSqliteDatabase | CloudflareSqlStorage;

export interface SqlAdapter {
  query<Params extends readonly SqlParameter[] = SqlParameter[], Row = SqlRow>(
    sql: string,
  ): Query<Params, Row[]>;
  mutation<Params extends readonly SqlParameter[] = SqlParameter[]>(
    sql: string,
  ): Mutation<Params, MutationMetadata>;
}

function isNodeSqlite(db: SqlAdapterDatabase): db is NodeSqliteDatabase {
  return "prepare" in db && typeof db.prepare === "function";
}

export function createAdapter(db: SqlAdapterDatabase): SqlAdapter {
  if (
    db === null ||
    typeof db !== "object" ||
    ((!("prepare" in db) || typeof db.prepare !== "function") &&
      (!("exec" in db) || typeof db.exec !== "function"))
  ) {
    throw new SqlAdapterError(
      "createAdapter() requires a Node SQLite database or Cloudflare SqlStorage",
    );
  }

  return {
    query<Params extends readonly SqlParameter[] = SqlParameter[], Row = SqlRow>(
      sql: string,
    ): Query<Params, Row[]> {
      const { kind, tables } = parseSql(sql);
      if (kind !== "select") {
        throw new SqlAdapterError("adapter.query() requires a SELECT statement");
      }
      return {
        tables,
        run(...params: Params): Row[] {
          try {
            if (isNodeSqlite(db)) return db.prepare(sql).all(...params) as Row[];
            return db.exec(sql, ...params).toArray() as Row[];
          } catch (cause) {
            throw new SqlAdapterError("SQL execution failed", { cause });
          }
        },
      };
    },
    mutation<Params extends readonly SqlParameter[] = SqlParameter[]>(
      sql: string,
    ): Mutation<Params, MutationMetadata> {
      const { kind, tables } = parseSql(sql);
      if (kind === "select") {
        throw new SqlAdapterError(
          "adapter.mutation() requires an INSERT, UPDATE, or DELETE statement",
        );
      }
      return {
        tables,
        run(...params: Params): MutationMetadata {
          try {
            if (isNodeSqlite(db)) {
              const result = db.prepare(sql).run(...params);
              return {
                rowsAffected: Number(result.changes),
                lastInsertRowid: result.lastInsertRowid ?? null,
              };
            }
            const cursor = db.exec(sql, ...params);
            const meta = db
              .exec("SELECT changes() AS rowsAffected, last_insert_rowid() AS lastInsertRowid")
              .toArray()[0] as { rowsAffected?: unknown; lastInsertRowid?: unknown } | undefined;
            if (
              meta !== undefined &&
              (typeof meta.rowsAffected === "number" || typeof meta.rowsAffected === "bigint")
            ) {
              const rowid = meta.lastInsertRowid;
              return {
                rowsAffected: Number(meta.rowsAffected),
                lastInsertRowid:
                  typeof rowid === "number" || typeof rowid === "bigint" ? rowid : null,
              };
            }
            return {
              rowsAffected: Number(cursor.rowsWritten ?? 0),
              lastInsertRowid: null,
            };
          } catch (cause) {
            throw new SqlAdapterError("SQL execution failed", { cause });
          }
        },
      };
    },
  };
}
