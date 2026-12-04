/* oxlint-disable typescript/no-namespace -- Cloudflare Env augmentation requires a namespace. */
declare global {
  namespace Cloudflare {
    interface Env {
      FIXTURE_SYNC_OBJECT: DurableObjectNamespace<FixtureSyncObject>;
    }
  }
}
import { Effect, Option, Schema } from "effect";
import { makeSyncEngine, toTables } from "@do-sync-engine/core";
import {
  createProtocol,
  DurableObjectWebSocket,
  type ProtocolMutations,
  type ProtocolQueries,
} from "../src/index.ts";

export const fixtureProtocol = createProtocol({
  queries: {
    counter: {
      params: Schema.Tuple([Schema.String]),
      result: Schema.Struct({ key: Schema.String, value: Schema.Number }),
    },
    echoParams: {
      params: Schema.Tuple([Schema.BigInt, Schema.Date, Schema.Option(Schema.String)]),
      result: Schema.Struct({
        count: Schema.BigInt,
        at: Schema.Date,
        note: Schema.Option(Schema.String),
      }),
    },
  },
  mutations: {
    increment: {
      params: Schema.Tuple([Schema.String, Schema.Number]),
    },
  },
});

export type FixtureQueries = ProtocolQueries<typeof fixtureProtocol>;
export type FixtureMutations = ProtocolMutations<typeof fixtureProtocol>;

function createFixtureEngine(ctx: DurableObjectState) {
  return Effect.suspend(() => {
    ctx.storage.sql.exec(
      "CREATE TABLE IF NOT EXISTS counters (key TEXT PRIMARY KEY, value INTEGER NOT NULL)",
    );
    const queries = {
      counter: {
        tables: toTables(["counters"]),
        run: (key: string) =>
          Effect.sync(() => ({
            key,
            value: Number(
              ctx.storage.sql
                .exec<{ value: number }>("SELECT value FROM counters WHERE key = ?", key)
                .toArray()[0]?.value ?? 0,
            ),
          })),
      },
      echoParams: {
        tables: toTables(["counters"]),
        run: (count: bigint, at: Date, note: Option.Option<string>) =>
          Effect.succeed({ count, at, note }),
      },
    } satisfies FixtureQueries;
    const mutations = {
      increment: {
        tables: toTables(["counters"]),
        run: (key: string, amount: number) =>
          Effect.sync(() => {
            ctx.storage.sql.exec(
              "INSERT INTO counters (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = value + excluded.value",
              key,
              amount,
            );
          }),
      },
    } satisfies FixtureMutations;
    return makeSyncEngine<WebSocket, FixtureQueries, FixtureMutations>({
      queries,
      mutations,
    });
  });
}

export class FixtureSyncObject extends DurableObjectWebSocket<
  Cloudflare.Env,
  typeof fixtureProtocol
> {
  constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
    super(ctx, env, fixtureProtocol, createFixtureEngine(ctx));
  }
}

export default {
  fetch(request: Request, env: Cloudflare.Env): Promise<Response> {
    return env.FIXTURE_SYNC_OBJECT.getByName("default").fetch(request);
  },
};
