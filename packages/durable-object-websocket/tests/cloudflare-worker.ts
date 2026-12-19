/* oxlint-disable typescript/no-namespace -- Cloudflare Env augmentation requires a namespace. */
declare global {
  namespace Cloudflare {
    interface Env {
      FIXTURE_SYNC_OBJECT: DurableObjectNamespace<FixtureSyncObject>;
      COMPOSABLE_SYNC_OBJECT: DurableObjectNamespace<ComposableSyncObject>;
    }
  }
}
import { DurableObject } from "cloudflare:workers";
import { SyncEngine } from "@do-sync-engine/core";
import type { Mutation, Query } from "@do-sync-engine/core";
import { DurableObjectWebSocket, WebSocketHub } from "../src/index.ts";

export type FixtureQueries = {
  counter: Query<[string], { key: string; value: number }>;
  echoParams: Query<[bigint, undefined | null], { count: bigint; optional: undefined | null }>;
  /** JSON cannot encode this result, so the hub must close the socket. */
  unencodable: Query<[], bigint>;
};
export type FixtureMutations = { increment: Mutation<[string, number], void> };

function createFixtureEngine(ctx: DurableObjectState) {
  ctx.storage.sql.exec(
    "CREATE TABLE IF NOT EXISTS counters (key TEXT PRIMARY KEY, value INTEGER NOT NULL)",
  );
  const queries = {
    counter: {
      tables: ["counters"],
      run: (key: string) => ({
        key,
        value: Number(
          ctx.storage.sql
            .exec<{ value: number }>("SELECT value FROM counters WHERE key = ?", key)
            .toArray()[0]?.value ?? 0,
        ),
      }),
    },
    echoParams: {
      tables: new Set(),
      run: (count: bigint, optional: undefined | null) => ({ count, optional }),
    },
    unencodable: { tables: [], run: () => 1n },
  } satisfies FixtureQueries;
  const mutations = {
    increment: {
      tables: ["counters"],
      run: (key: string, amount: number) => {
        ctx.storage.sql.exec(
          "INSERT INTO counters (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = value + excluded.value",
          key,
          amount,
        );
      },
    },
  } satisfies FixtureMutations;
  return new SyncEngine({ queries, mutations });
}

export class FixtureSyncObject extends DurableObjectWebSocket<
  Cloudflare.Env,
  FixtureQueries,
  FixtureMutations
> {
  constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
    super(ctx, env, () => createFixtureEngine(ctx));
  }
}

export class ComposableSyncObject extends DurableObject<Cloudflare.Env> {
  readonly #hub: WebSocketHub<FixtureQueries, FixtureMutations>;

  constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
    super(ctx, env);
    this.#hub = new WebSocketHub(ctx, createFixtureEngine(ctx));
  }

  fetch(request: Request): Response {
    if (new URL(request.url).pathname === "/composable/health") {
      return new Response("ok", { status: 200 });
    }
    return this.#hub.upgrade(request);
  }

  webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void {
    this.#hub.webSocketMessage(ws, message);
  }

  webSocketClose(ws: WebSocket, code: number, reason: string, wasClean: boolean): void {
    this.#hub.webSocketClose(ws, code, reason, wasClean);
  }

  webSocketError(ws: WebSocket, error: unknown): void {
    this.#hub.webSocketError(ws, error);
  }
}

export default {
  fetch(request: Request, env: Cloudflare.Env): Promise<Response> {
    if (new URL(request.url).pathname.startsWith("/composable")) {
      return env.COMPOSABLE_SYNC_OBJECT.getByName("default").fetch(request);
    }
    return env.FIXTURE_SYNC_OBJECT.getByName("default").fetch(request);
  },
};
