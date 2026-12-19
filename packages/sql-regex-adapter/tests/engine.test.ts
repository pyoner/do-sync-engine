import { afterEach, beforeEach, describe, expect, test } from "vite-plus/test";
import { DatabaseSync } from "node:sqlite";
import { createAdapter, SqlAdapterError, type SqlRow } from "../src/index.ts";
import { MutationExecutionError, QueryExecutionError, SyncEngine } from "@do-sync-engine/core";
import type { ListenerEvent, Mutation, Query } from "@do-sync-engine/core";

function expectOk<T>(value: T): Exclude<T, Error> {
  if (value instanceof Error) throw value;
  return value as Exclude<T, Error>;
}

type FixtureQueries = {
  allUsers: Query<[], SqlRow[]>;
  userById: Query<[number], SqlRow[]>;
  postsOnly: Query<[], SqlRow[]>;
};
type FixtureMutations = {
  insertUser: Mutation<[string], unknown>;
  updateUserName: Mutation<[string, number], unknown>;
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
  let insertUser: Mutation<[string], unknown>;
  let updateUserName: Mutation<[string, number], unknown>;
  let engine: SyncEngine<FixtureQueries, FixtureMutations>;

  beforeEach(() => {
    storage = new DatabaseSync(":memory:");
    setupDb(storage);
    const sql = expectOk(createAdapter(storage));

    allUsers = expectOk(sql("SELECT * FROM users ORDER BY id")) as Query<[], SqlRow[]>;
    userById = expectOk(sql("SELECT * FROM users WHERE id = ?")) as Query<[number], SqlRow[]>;
    postsOnly = expectOk(sql("SELECT * FROM posts ORDER BY id")) as Query<[], SqlRow[]>;
    insertUser = expectOk(sql("INSERT INTO users (name) VALUES (?)")) as Mutation<
      [string],
      unknown
    >;
    updateUserName = expectOk(sql("UPDATE users SET name = ? WHERE id = ?")) as Mutation<
      [string, number],
      unknown
    >;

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

    engine.sync("insertUser", ["charlie"]);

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

  test("wraps returned SqlAdapterError values in QueryExecutionError and MutationExecutionError", () => {
    const sql = expectOk(createAdapter(storage));
    const brokenQuery = expectOk(sql("SELECT missing_col FROM users")) as Query<[], SqlRow[]>;
    const brokenMutation = expectOk(sql("UPDATE users SET missing_col = ?")) as Mutation<
      [string],
      unknown
    >;

    const brokenEngine = new SyncEngine({
      queries: { allUsers, brokenQuery },
      mutations: { brokenMutation },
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
