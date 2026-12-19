import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, test } from "vite-plus/test";
import { eq, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/node-sqlite";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { MutationExecutionError, QueryExecutionError, SyncEngine } from "@do-sync-engine/core";
import { adapter, DrizzleAdapterError } from "../src/index.ts";

const users = sqliteTable("users", {
  id: integer("id").primaryKey({ autoIncrement: true }),
  name: text("name").notNull(),
});

const databases: DatabaseSync[] = [];
function database() {
  const sqlite = new DatabaseSync(":memory:");
  databases.push(sqlite);
  sqlite.exec("CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL)");
  return drizzle({ client: sqlite });
}

afterEach(() => {
  for (const db of databases.splice(0)) db.close();
});

describe("Drizzle SQLite adapter", () => {
  test("adapts and runs a real select builder", () => {
    const db = database();
    db.insert(users).values({ name: "Ada" }).run();
    const query = adapter(db.select().from(users).where(eq(users.name, "Ada")));

    expect(query.tables).toEqual(new Set(["users"]));
    const result = query.run();
    expect(result).toEqual([{ id: 1, name: "Ada" }]);
    expect(result).not.toBeInstanceOf(Promise);
  });

  test("adapts and runs a parameterized select builder", () => {
    const db = database();
    db.insert(users)
      .values([{ name: "Ada" }, { name: "Grace" }])
      .run();
    const query = adapter(
      db
        .select()
        .from(users)
        .where(eq(users.name, sql.placeholder("name"))),
    );

    expect(query.tables).toEqual(new Set(["users"]));
    expect(query.run({ name: "Grace" })).toEqual([{ id: 2, name: "Grace" }]);
  });

  test("adapts and runs a real insert builder", () => {
    const db = database();
    const mutation = adapter(db.insert(users).values({ name: sql.placeholder("name") }));

    expect(mutation.tables).toEqual(new Set(["users"]));
    expect(mutation.run({ name: "Ada" }).changes).toBe(1);
    expect(db.select().from(users).all()).toEqual([{ id: 1, name: "Ada" }]);
  });

  test("adapts and runs a real update builder", () => {
    const db = database();
    db.insert(users).values({ name: "Ada" }).run();
    const mutation = adapter(db.update(users).set({ name: "Grace" }).where(eq(users.id, 1)));

    expect(mutation.tables).toEqual(new Set(["users"]));
    expect(mutation.run().changes).toBe(1);
    expect(db.select().from(users).all()).toEqual([{ id: 1, name: "Grace" }]);
  });

  test("adapts and runs a real delete builder", () => {
    const db = database();
    db.insert(users).values({ name: "Ada" }).run();
    const mutation = adapter(db.delete(users).where(eq(users.id, 1)));

    expect(mutation.tables).toEqual(new Set(["users"]));
    expect(mutation.run().changes).toBe(1);
    expect(db.select().from(users).all()).toEqual([]);
  });

  test("throws DrizzleAdapterError on prepare, async, metadata, and execution failures", () => {
    const prepareCause = new Error("prepare failed");
    try {
      adapter({
        _: { tableName: "users", result: [] },
        prepare: () => {
          throw prepareCause;
        },
      });
      expect.unreachable("expected DrizzleAdapterError");
    } catch (error) {
      expect(error).toBeInstanceOf(DrizzleAdapterError);
      expect((error as Error).cause).toBe(prepareCause);
    }

    expect(() =>
      adapter({
        _: { tableName: "users", result: [] },
        prepare: () => ({
          resultKind: "async" as const,
          queryMetadata: { tables: ["users"] },
          execute: () => ({ sync: () => [] }),
        }),
      }),
    ).toThrow(DrizzleAdapterError);

    expect(() =>
      adapter({
        _: { tableName: "users", result: [] },
        prepare: () => ({
          resultKind: "sync" as const,
          execute: () => ({ sync: () => [] }),
        }),
      }),
    ).toThrow(DrizzleAdapterError);

    const execCause = new Error("database unavailable");
    const failingQuery = adapter({
      _: { tableName: "users", result: [] as Array<{ id: number }> },
      prepare: () => ({
        resultKind: "sync" as const,
        queryMetadata: { tables: ["users"] },
        execute: () => ({
          sync: () => {
            throw execCause;
          },
        }),
      }),
    });
    try {
      failingQuery.run();
      expect.unreachable("expected DrizzleAdapterError");
    } catch (error) {
      expect(error).toBeInstanceOf(DrizzleAdapterError);
      expect((error as Error).cause).toBe(execCause);
    }
  });

  test("integrates with SyncEngine and wraps DrizzleAdapterError as cause", () => {
    const db = database();
    const engine = new SyncEngine({
      queries: {
        allUsers: adapter(db.select().from(users)),
        failingQuery: adapter({
          _: { tableName: "users", result: [] as Array<{ id: number }> },
          prepare: () => ({
            resultKind: "sync" as const,
            queryMetadata: { tables: ["users"] },
            execute: () => ({
              sync: () => {
                throw new Error("read failed");
              },
            }),
          }),
        }),
      },
      mutations: {
        addUser: adapter(db.insert(users).values({ name: sql.placeholder("name") })),
        updateUser: adapter(
          db
            .update(users)
            .set({ name: sql.placeholder("name") })
            .where(eq(users.id, sql.placeholder("id"))),
        ),
        deleteUser: adapter(db.delete(users).where(eq(users.id, sql.placeholder("id")))),
        failingMutation: adapter({
          _: { table: "users", result: { changes: 0 } },
          prepare: () => ({
            resultKind: "sync" as const,
            queryMetadata: { tables: ["users"] },
            execute: () => ({
              sync: () => {
                throw new Error("write failed");
              },
            }),
          }),
        }),
      },
    });

    const snapshots: Array<Array<{ id: number; name: string }>> = [];
    const unsubscribe = engine.subscribe({ name: "allUsers", params: [] }, ({ value }) => {
      snapshots.push(value);
    });
    expect(snapshots).toEqual([[]]);

    engine.sync("addUser", [{ name: "Ada" }]);
    engine.sync("updateUser", [{ id: 1, name: "Grace" }]);
    engine.sync("deleteUser", [{ id: 1 }]);
    expect(snapshots).toEqual([[], [{ id: 1, name: "Ada" }], [{ id: 1, name: "Grace" }], []]);

    try {
      engine.subscribe({ name: "failingQuery", params: [] }, () => {});
      expect.unreachable("expected QueryExecutionError");
    } catch (error) {
      expect(error).toBeInstanceOf(QueryExecutionError);
      expect((error as Error).cause).toBeInstanceOf(DrizzleAdapterError);
    }

    try {
      engine.sync("failingMutation", []);
      expect.unreachable("expected MutationExecutionError");
    } catch (error) {
      expect(error).toBeInstanceOf(MutationExecutionError);
      expect((error as Error).cause).toBeInstanceOf(DrizzleAdapterError);
    }
    expect(snapshots).toHaveLength(4);
    unsubscribe();
  });
});
