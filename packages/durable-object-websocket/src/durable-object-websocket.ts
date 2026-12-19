import { DurableObject } from "cloudflare:workers";
import type { MutationRecord, QueryRecord, SyncEngine } from "@do-sync-engine/core";
import { SocketSession, type SocketSessionOptions } from "./session";

export function upgradeWebSocket<Q extends QueryRecord, M extends MutationRecord>(
  engine: SyncEngine<Q, M>,
  request: Request,
  options?: SocketSessionOptions,
): Response {
  if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
    return new Response("This endpoint only accepts WebSocket requests.", { status: 400 });
  }
  const pair = new WebSocketPair();
  const server = pair[1];
  server.accept();
  new SocketSession(engine, server, options);
  return new Response(null, { status: 101, webSocket: pair[0] });
}

export abstract class DurableObjectWebSocket<
  Env,
  Q extends QueryRecord,
  M extends MutationRecord,
> extends DurableObject<Env> {
  readonly #engine: SyncEngine<Q, M>;
  readonly #options?: SocketSessionOptions;

  protected constructor(
    ctx: DurableObjectState,
    env: Env,
    initialize: () => SyncEngine<Q, M>,
    options?: SocketSessionOptions,
  ) {
    super(ctx, env);
    this.#engine = initialize();
    this.#options = options;
  }

  fetch(request: Request): Response {
    return upgradeWebSocket(this.#engine, request, this.#options);
  }
}
