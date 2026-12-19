import { afterEach, beforeEach, describe, expect, test } from "vite-plus/test";
import { DatabaseSync } from "node:sqlite";
import {
  createAdapter,
  SqlAdapterError,
  type MutationMetadata,
  type SqlRow,
} from "../src/index.ts";
import { MutationExecutionError, QueryExecutionError, SyncEngine } from "@do-sync-engine/core";
import type { ListenerEvent, Mutation, Query } from "@do-sync-engine/core";

type FixtureQueries = {
  allUsers: Query<[], SqlRow[]>;
  userById: Query<[number], SqlRow[]>;
  postsOnly: Query<[], SqlRow[]>;
};
type FixtureMutations = {
  insertUser: Mutation<[string], MutationMetadata>;
  updateUserName: Mutation<[string, number], MutationMetadata>;
};

function setupDb(storage: DatabaseSync) {
  storage.exec("CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)");
  storage.exec("CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER, title TEXT)");
  storage.exec("INSERT INTO users (name) VALUES ('alice')");
  storage.exec("INSERT INTO users (name) VALUES ('bob')");
  storage.exec("INSERT INTO posts (user_id, title) VALUES (1, 'hello')");
}

describe("sql-regex-adapter with SyncEngine", () => {
  let storage: DatabaseSync;
  let allUsers: Query<[], SqlRow[]>;
  let userById: Query<[number], SqlRow[]>;
  let postsOnly: Query<[], SqlRow[]>;
  let insertUser: Mutation<[string], MutationMetadata>;
  let updateUserName: Mutation<[string, number], MutationMetadata>;
  let engine: SyncEngine<FixtureQueries, FixtureMutations>;

  beforeEach(() => {
    storage = new DatabaseSync(":memory:");
    setupDb(storage);
    const sql = createAdapter(storage);

    allUsers = sql.query<[]>("SELECT * FROM users ORDER BY id");
    userById = sql.query<[number]>("SELECT * FROM users WHERE id = ?");
    postsOnly = sql.query<[]>("SELECT * FROM posts ORDER BY id");
    insertUser = sql.mutation<[string]>("INSERT INTO users (name) VALUES (?)");
    updateUserName = sql.mutation<[string, number]>("UPDATE users SET name = ? WHERE id = ?");

    engine = new SyncEngine({
      queries: { allUsers, userById, postsOnly },
      mutations: { insertUser, updateUserName },
    });
  });

  afterEach(() => {
    storage.close();
  });

  test("delivers live SQL query updates after matching mutations", () => {
    const events: ListenerEvent[] = [];
    const unsubscribe = engine.subscribe({ name: "allUsers", params: [] }, (event) => {
      events.push(event);
    });

    const meta = engine.sync("insertUser", ["charlie"]);
    expect(meta.rowsAffected).toBe(1);
    expect(events).toHaveLength(2);
    expect(events[0]?.value).toEqual([
      { id: 1, name: "alice" },
      { id: 2, name: "bob" },
    ]);
    expect(events[1]?.value).toEqual([
      { id: 1, name: "alice" },
      { id: 2, name: "bob" },
      { id: 3, name: "charlie" },
    ]);
    unsubscribe();
  });

  test("passes SQL params and skips queries on non-overlapping tables", () => {
    let postsRuns = 0;
    const trackedPosts: Query<[], SqlRow[]> = {
      tables: postsOnly.tables,
      run: () => {
        postsRuns += 1;
        return postsOnly.run();
      },
    };
    const trackedEngine = new SyncEngine({
      queries: { userById, postsOnly: trackedPosts },
      mutations: { updateUserName },
    });

    const userEvents: SqlRow[][] = [];
    const unsubUser = trackedEngine.subscribe({ name: "userById", params: [2] }, ({ value }) => {
      userEvents.push(value);
    });
    const unsubPosts = trackedEngine.subscribe({ name: "postsOnly", params: [] }, () => {});

    trackedEngine.sync("updateUserName", ["bob_updated", 2]);

    expect(postsRuns).toBe(1);
    expect(userEvents).toEqual([[{ id: 2, name: "bob" }], [{ id: 2, name: "bob_updated" }]]);
    unsubUser();
    unsubPosts();
  });

  test("wraps thrown SqlAdapterError values in QueryExecutionError and MutationExecutionError", () => {
    const sql = createAdapter(storage);
    const brokenEngine = new SyncEngine({
      queries: {
        allUsers,
        brokenQuery: sql.query<[]>("SELECT missing_col FROM users"),
      },
      mutations: {
        brokenMutation: sql.mutation<[string]>("UPDATE users SET missing_col = ?"),
      },
    });
    const events: SqlRow[][] = [];
    const unsubscribe = brokenEngine.subscribe({ name: "allUsers", params: [] }, ({ value }) => {
      events.push(value);
    });

    try {
      brokenEngine.subscribe({ name: "brokenQuery", params: [] }, () => {});
      expect.unreachable("expected QueryExecutionError");
    } catch (error) {
      expect(error).toBeInstanceOf(QueryExecutionError);
      expect((error as Error).cause).toBeInstanceOf(SqlAdapterError);
    }

    try {
      brokenEngine.sync("brokenMutation", ["nope"]);
      expect.unreachable("expected MutationExecutionError");
    } catch (error) {
      expect(error).toBeInstanceOf(MutationExecutionError);
      expect((error as Error).cause).toBeInstanceOf(SqlAdapterError);
    }

    expect(events).toHaveLength(1);
    unsubscribe();
  });
});
