import { env } from "cloudflare:workers";
import { runInDurableObject } from "cloudflare:test";
import { describe, expect, test } from "vite-plus/test";
import { createAdapter } from "../src/index.ts";
import type { FixtureDatabase } from "./cloudflare-worker.ts";
import { fixtures, operations } from "./fixture.ts";

const { FIXTURE_DATABASE } = env as {
  FIXTURE_DATABASE: DurableObjectNamespace<FixtureDatabase>;
};

for (const operation of operations) {
  describe(`${operation} SQL`, () => {
    const fixture = fixtures(operation);
    for (const testData of fixture.testData) {
      test(testData.sql, async () => {
        const stub = FIXTURE_DATABASE.get(FIXTURE_DATABASE.newUniqueId());
        await runInDurableObject(stub, (_instance, state) => {
          for (const statement of fixture.setup.database) state.storage.sql.exec(statement);
          for (const statement of fixture.setup.seed) state.storage.sql.exec(statement);
          const sql = createAdapter(state.storage.sql);
          const params = testData.params ?? [];
          if (operation === "select") {
            const op = sql.query(testData.sql);
            expect(op.tables).toEqual(new Set(testData.tables));
            expect(op.run(...params).length).toBeGreaterThan(0);
          } else {
            const op = sql.mutation(testData.sql);
            expect(op.tables).toEqual(new Set(testData.tables));
            expect(op.run(...params).rowsAffected).toBeGreaterThan(0);
          }
        });
      });
    }
  });
}
