/* oxlint-disable typescript/no-namespace -- Cloudflare Env augmentation requires a namespace. */
declare global {
  namespace Cloudflare {
    interface Env {
      FIXTURE_SYNC_OBJECT: DurableObjectNamespace<FixtureSyncObject>;
      CUSTOM_CODEC_OBJECT: DurableObjectNamespace<CustomCodecSyncObject>;
    }
  }
}
import { Effect } from "effect";
import { makeSyncEngine, toTables } from "@do-sync-engine/core";
import type { Mutation, Query } from "@do-sync-engine/core";
import { DurableObjectWebSocket, type Codec } from "../src/index.ts";

export type FixtureQueries = {
  counter: Query<[string], { key: string; value: number }>;
  echoParams: Query<[bigint, undefined | null], { count: bigint; optional: undefined | null }>;
};
export type FixtureMutations = { increment: Mutation<[string, number], void> };

/** Minimal custom codec preserving bigint and undefined inside JSON arrays/objects. */
export const extendedCodec: Codec = {
  encode: (value) =>
    JSON.stringify(value, (_key, v) => {
      if (typeof v === "bigint") return { __type: "bigint", value: v.toString() };
      if (v === undefined) return { __type: "undefined" };
      return v;
    }),
  decode: (raw) => {
    const revive = (v: unknown): unknown => {
      if (Array.isArray(v)) return v.map(revive);
      if (v !== null && typeof v === "object") {
        const record = v as Record<string, unknown>;
        if (record.__type === "bigint" && typeof record.value === "string") {
          return BigInt(record.value);
        }
        if (record.__type === "undefined") return undefined;
        return Object.fromEntries(Object.entries(record).map(([k, val]) => [k, revive(val)]));
      }
      return v;
    };
    return revive(JSON.parse(raw));
  },
};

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
        tables: new Set(),
        run: (count: bigint, optional: undefined | null) => Effect.succeed({ count, optional }),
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
  FixtureQueries,
  FixtureMutations
> {
  constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
    super(ctx, env, createFixtureEngine(ctx));
  }
}

export class CustomCodecSyncObject extends DurableObjectWebSocket<
  Cloudflare.Env,
  FixtureQueries,
  FixtureMutations
> {
  constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
    super(ctx, env, createFixtureEngine(ctx), { codec: extendedCodec });
  }
}

export default {
  fetch(request: Request, env: Cloudflare.Env): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/custom") {
      return env.CUSTOM_CODEC_OBJECT.getByName("default").fetch(request);
    }
    return env.FIXTURE_SYNC_OBJECT.getByName("default").fetch(request);
  },
};
