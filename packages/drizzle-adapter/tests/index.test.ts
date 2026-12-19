import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, test } from "vite-plus/test";
import { eq, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/node-sqlite";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { MutationExecutionError, QueryExecutionError, SyncEngine } from "@do-sync-engine/core";
import { adapter, DrizzleAdapterError } from "../src/index.ts";

function expectOk<T>(value: T): Exclude<T, Error> {
  if (value instanceof Error) throw value;
  return value as Exclude<T, Error>;
}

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
  for (const database of databases.splice(0)) database.close();
});

describe("Drizzle SQLite adapter", () => {
  test("adapts and runs a real select builder", () => {
    const db = database();
    db.insert(users).values({ name: "Ada" }).run();
    const query = expectOk(adapter(db.select().from(users).where(eq(users.name, "Ada"))));

    expect(query.tables).toEqual(new Set(["users"]));
    const result = expectOk(query.run());
    expect(result).toEqual([{ id: 1, name: "Ada" }]);
    expect(result).not.toBeInstanceOf(Promise);
  });

  test("adapts and runs a real insert builder", () => {
    const db = database();
    const mutation = expectOk(adapter(db.insert(users).values({ name: sql.placeholder("name") })));

    expect(mutation.tables).toEqual(new Set(["users"]));
    expect(expectOk(mutation.run({ name: "Ada" })).changes).toBe(1);
    expect(db.select().from(users).all()).toEqual([{ id: 1, name: "Ada" }]);
  });

  test("adapts and runs a real update builder", () => {
    const db = database();
    db.insert(users).values({ name: "Ada" }).run();
    const mutation = expectOk(
      adapter(db.update(users).set({ name: "Grace" }).where(eq(users.id, 1))),
    );
    expect(mutation.tables).toEqual(new Set(["users"]));
    expect(expectOk(mutation.run()).changes).toBe(1);
    expect(db.select().from(users).all()).toEqual([{ id: 1, name: "Grace" }]);
  });

  test("adapts and runs a real delete builder", () => {
    const db = database();
    db.insert(users).values({ name: "Ada" }).run();
    const mutation = expectOk(adapter(db.delete(users).where(eq(users.id, 1))));

    expect(mutation.tables).toEqual(new Set(["users"]));
    expect(expectOk(mutation.run()).changes).toBe(1);
    expect(db.select().from(users).all()).toEqual([]);
  });

  test("returns an error value when execution fails", () => {
    const failingBuilder = {
      _: { tableName: "users", result: [] as Array<{ id: number }> },
      prepare: () => ({
        resultKind: "sync" as const,
        queryMetadata: { tables: ["users"] },
        execute: () => ({
          sync: () => {
            throw new Error("database unavailable");
          },
        }),
      }),
    };
    const query = expectOk(adapter(failingBuilder));
    expect(query.run()).toBeInstanceOf(Error);
  });

  test("integrates with SyncEngine and wraps returned DrizzleAdapterError values", () => {
    const db = database();
    const allUsers = expectOk(adapter(db.select().from(users)));
    const addUser = expectOk(adapter(db.insert(users).values({ name: sql.placeholder("name") })));
    const updateUser = expectOk(
      adapter(
        db
          .update(users)
          .set({ name: sql.placeholder("name") })
          .where(eq(users.id, sql.placeholder("id"))),
      ),
    );
    const deleteUser = expectOk(
      adapter(db.delete(users).where(eq(users.id, sql.placeholder("id")))),
    );
    const failingQuery = expectOk(
      adapter({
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
    );
    const failingMutation = expectOk(
      adapter({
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
    );

    const engine = new SyncEngine({
      queries: { allUsers, failingQuery },
      mutations: { addUser, updateUser, deleteUser, failingMutation },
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
