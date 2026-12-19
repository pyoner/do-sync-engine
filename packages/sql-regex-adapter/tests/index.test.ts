import { describe, expect, test } from "vite-plus/test";
import { DatabaseSync } from "node:sqlite";
import { createAdapter, extractTables, SqlAdapterError } from "../src/index.ts";
import { fixtures, operations, type Fixture } from "./fixture.ts";

function database(setup?: Fixture["setup"]): DatabaseSync {
  const db = new DatabaseSync(":memory:");
  if (setup) {
    try {
      for (const statement of setup.database) db.exec(statement);
      for (const statement of setup.seed) db.exec(statement);
      return db;
    } catch (error) {
      db.close();
      throw error;
    }
  }
  return db;
}

for (const operation of operations) {
  describe(`${operation} SQL`, () => {
    const fixture = fixtures(operation);
    for (const testData of fixture.testData) {
      test(testData.sql, () => {
        expect(extractTables(testData.sql)).toEqual(new Set(testData.tables));

        const db = database(fixture.setup);
        try {
          const sql = createAdapter(db);
          const params = testData.params ?? [];
          if (operation === "select") {
            const op = sql.query(testData.sql);
            expect(op.tables).toEqual(new Set(testData.tables));
            expect(op.run(...params)).toBeInstanceOf(Array);
          } else {
            const op = sql.mutation(testData.sql);
            expect(op.tables).toEqual(new Set(testData.tables));
            const result = op.run(...params);
            expect(result.rowsAffected).toBeGreaterThan(0);
          }
        } finally {
          db.close();
        }
      });
    }
  });
}

test("normalizes Cloudflare SqlStorage rows and mutation metadata", () => {
  const calls: unknown[][] = [];
  const sql = createAdapter({
    exec(statement: string, ...params: unknown[]) {
      calls.push([statement, ...params]);
      if (statement.startsWith("SELECT changes()")) {
        return { toArray: () => [{ rowsAffected: 2, lastInsertRowid: 9 }] };
      }
      return { toArray: () => [{ id: 1, name: "Ada" }], rowsWritten: 2 };
    },
  });

  expect(sql.query("SELECT * FROM users WHERE name = ?").run("Ada")).toEqual([
    { id: 1, name: "Ada" },
  ]);
  expect(sql.mutation("INSERT INTO users (name) VALUES (?)").run("Grace")).toEqual({
    rowsAffected: 2,
    lastInsertRowid: 9,
  });
  expect(calls).toEqual([
    ["SELECT * FROM users WHERE name = ?", "Ada"],
    ["INSERT INTO users (name) VALUES (?)", "Grace"],
    ["SELECT changes() AS rowsAffected, last_insert_rowid() AS lastInsertRowid"],
  ]);
});

test("throws SqlAdapterError on invalid SQL, mismatched operation kind, and invalid db", () => {
  expect(() => extractTables("")).toThrow(SqlAdapterError);
  expect(() => extractTables("CREATE TABLE users (id integer)")).toThrow(SqlAdapterError);
  expect(() => createAdapter(Object.create(null))).toThrow(SqlAdapterError);

  const db = database();
  try {
    const sql = createAdapter(db);
    expect(() => sql.query("CREATE TABLE users (id integer)")).toThrow(SqlAdapterError);
    expect(() => sql.query("DELETE FROM users")).toThrow(SqlAdapterError);
    expect(() => sql.mutation("SELECT * FROM users")).toThrow(SqlAdapterError);
    expect(() => sql.query("SELECT * FROM missing").run()).toThrow(SqlAdapterError);
  } finally {
    db.close();
  }
});
