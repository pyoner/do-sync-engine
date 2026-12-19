import { DurableObject } from "cloudflare:workers";
import type { MutationRecord, QueryRecord, SyncEngine } from "@do-sync-engine/core";
import { WebSocketHub, type WebSocketHubOptions } from "./hibernation.ts";

export abstract class DurableObjectWebSocket<
  Env,
  Q extends QueryRecord,
  M extends MutationRecord,
> extends DurableObject<Env> {
  readonly #hub: WebSocketHub<Q, M>;

  protected constructor(
    ctx: DurableObjectState,
    env: Env,
    initialize: () => SyncEngine<Q, M>,
    options?: WebSocketHubOptions,
  ) {
    super(ctx, env);
    this.#hub = new WebSocketHub(ctx, initialize(), options);
  }

  fetch(request: Request): Response {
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
