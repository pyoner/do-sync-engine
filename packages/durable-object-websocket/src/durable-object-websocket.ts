import { DurableObject } from "cloudflare:workers";
import { Effect } from "effect";
import type { MutationRecord, QueryRecord, SyncEngine } from "@do-sync-engine/core";
import { RpcSession } from "capnweb";
import { SESSION_LOST_CLOSE_CODE, SESSION_LOST_CLOSE_REASON } from "./protocol";
import { SocketService } from "./service";
import { HibernatableWebSocketTransport } from "./transport";

export abstract class DurableObjectWebSocket<
  Env,
  Q extends QueryRecord,
  M extends MutationRecord,
> extends DurableObject<Env> {
  readonly #engine: SyncEngine<WebSocket, Q, M, Disposable>;
  readonly #transports = new Map<WebSocket, HibernatableWebSocketTransport>();

  protected constructor(
    ctx: DurableObjectState,
    env: Env,
    engine: Effect.Effect<SyncEngine<WebSocket, Q, M, Disposable>>,
  ) {
    super(ctx, env);
    this.#engine = Effect.runSync(engine);
    // Sockets from before hibernation lost their Cap'n Web session with the previous instance.
    for (const socket of ctx.getWebSockets()) {
      socket.close(SESSION_LOST_CLOSE_CODE, SESSION_LOST_CLOSE_REASON);
    }
  }

  fetch(request: Request): Response {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return new Response("This endpoint only accepts WebSocket requests.", { status: 400 });
    }
    const pair = new WebSocketPair();
    const server = pair[1];
    this.ctx.acceptWebSocket(server);
    const transport = new HibernatableWebSocketTransport(server);
    this.#transports.set(server, transport);
    const service = new SocketService(this.#engine, server);
    new RpcSession(transport, service).getRemoteMain().onRpcBroken(() => service[Symbol.dispose]());
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void {
    // No transport: the constructor closed this socket, its session is gone.
    this.#transports.get(ws)?.deliver(message);
  }

  webSocketClose(ws: WebSocket, code: number, reason: string): void {
    this.#end(ws, new Error(`Peer closed WebSocket: ${code} ${reason}`));
    ws.close();
  }

  webSocketError(ws: WebSocket, error: unknown): void {
    this.#end(ws, error);
  }

  #end(ws: WebSocket, reason: unknown): void {
    const transport = this.#transports.get(ws);
    this.#transports.delete(ws);
    transport?.fail(reason);
  }
}
