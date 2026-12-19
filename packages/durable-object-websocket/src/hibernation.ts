import { topicKey } from "@do-sync-engine/core";
import type {
  MutationRecord,
  QueryRecord,
  Subscription,
  SyncEngine,
  Topic,
} from "@do-sync-engine/core";
import {
  decodeClientMessage,
  isTopic,
  jsonCodec,
  toError,
  type Codec,
  type ServerMessage,
  type WireData,
} from "./protocol";

const DEFAULT_TAG = "do-sync-engine";

export interface HibernatingSocket {
  send(data: WireData): void;
  close(code?: number, reason?: string): void;
  serializeAttachment(attachment: unknown): void;
  deserializeAttachment(): unknown;
}

export interface HibernationContext {
  acceptWebSocket(ws: HibernatingSocket, tags?: string[]): void;
  getWebSockets(tag?: string): readonly HibernatingSocket[];
}

export type WebSocketHubOptions = {
  readonly codec?: Codec;
  readonly tag?: string;
};

type ActiveEntry = {
  readonly topic: Topic;
  readonly subscription: Subscription;
};

type HibernationAttachment = {
  readonly topics: Topic[];
};

function readTopics(raw: unknown): Topic[] {
  if (raw === null || typeof raw !== "object") return [];
  const candidate = (raw as { topics?: unknown }).topics;
  if (!Array.isArray(candidate)) return [];
  return candidate.filter(isTopic);
}

export class WebSocketHub<
  Q extends QueryRecord = QueryRecord,
  M extends MutationRecord = MutationRecord,
> implements Disposable {
  readonly #ctx: HibernationContext;
  readonly #engine: SyncEngine<Q, M>;
  readonly #codec: Codec;
  readonly #tag: string;
  readonly #sockets = new Map<HibernatingSocket, Map<string, ActiveEntry>>();

  constructor(ctx: HibernationContext, engine: SyncEngine<Q, M>, options?: WebSocketHubOptions) {
    this.#ctx = ctx;
    this.#engine = engine;
    this.#codec = options?.codec ?? jsonCodec;
    this.#tag = options?.tag ?? DEFAULT_TAG;
    this.#rehydrate();
  }

  upgrade(request: Request): Response {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return new Response("This endpoint only accepts WebSocket requests.", { status: 400 });
    }
    const pair = new WebSocketPair();
    const server = pair[1];
    this.#ctx.acceptWebSocket(server, [this.#tag]);
    server.serializeAttachment({ topics: [] } satisfies HibernationAttachment);
    this.#sockets.set(server, new Map());
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  webSocketMessage(ws: HibernatingSocket, message: WireData): void {
    let parsed;
    try {
      parsed = decodeClientMessage(message, this.#codec);
    } catch (error) {
      this.#sendError(ws, error);
      return;
    }

    const entries = this.#getEntries(ws);

    if (parsed.type === "subscribe") {
      let key: string;
      try {
        key = topicKey(parsed.topic);
      } catch (error) {
        this.#sendError(ws, error);
        return;
      }

      const previousTopics = [...entries.values()].map((entry) => entry.topic);
      const nextTopics = entries.has(key)
        ? [...entries.entries()].map(([entryKey, entry]) =>
            entryKey === key ? parsed.topic : entry.topic,
          )
        : [...previousTopics, parsed.topic];

      // Persist before subscribing so attachment overflow rolls back with no orphan listener.
      try {
        ws.serializeAttachment({ topics: nextTopics } satisfies HibernationAttachment);
      } catch (error) {
        this.#sendError(ws, error);
        return;
      }

      let subscription: Subscription;
      try {
        subscription = this.#engine.subscribe(parsed.topic as never, (ev) => {
          this.#send(ws, { type: "event", topic: ev.topic, value: ev.value });
        });
      } catch (error) {
        try {
          ws.serializeAttachment({ topics: previousTopics } satisfies HibernationAttachment);
        } catch {
          // Best-effort restore when subscribe fails.
        }
        this.#sendError(ws, error);
        return;
      }

      const previous = entries.get(key);
      entries.set(key, { topic: parsed.topic, subscription });
      previous?.subscription();
      return;
    }

    if (parsed.type === "unsubscribe") {
      let key: string;
      try {
        key = topicKey(parsed.topic);
      } catch (error) {
        this.#sendError(ws, error);
        return;
      }

      const previous = entries.get(key);
      if (previous === undefined) return;
      entries.delete(key);
      previous.subscription();
      this.#persistTopics(ws, entries);
      return;
    }

    try {
      this.#engine.sync(parsed.mutation as never, parsed.params as never);
    } catch (error) {
      this.#sendError(ws, error);
    }
  }

  webSocketClose(ws: HibernatingSocket, code: number, reason: string, _wasClean?: boolean): void {
    this.#cleanup(ws);
    try {
      // RFC 6455 forbids passing reserved codes (1005, 1006, 1015) to close().
      if (code === 1000 || (code >= 3000 && code <= 4999)) ws.close(code, reason);
      else ws.close();
    } catch {
      // Socket may already be closed by the runtime.
    }
  }

  webSocketError(ws: HibernatingSocket, _error?: unknown): void {
    this.#cleanup(ws);
  }

  [Symbol.dispose](): void {
    for (const ws of [...this.#sockets.keys()]) {
      this.#cleanup(ws);
    }
  }

  #rehydrate(): void {
    for (const ws of this.#ctx.getWebSockets(this.#tag)) {
      let topics: Topic[] = [];
      try {
        topics = readTopics(ws.deserializeAttachment());
      } catch (error) {
        this.#sendError(ws, error);
      }

      const entries = new Map<string, ActiveEntry>();
      this.#sockets.set(ws, entries);
      let dirty = false;

      for (const topic of topics) {
        try {
          const key = topicKey(topic);
          let silent = true;
          const subscription = this.#engine.subscribe(topic as never, (ev) => {
            if (!silent) this.#send(ws, { type: "event", topic: ev.topic, value: ev.value });
          });
          silent = false;
          const previous = entries.get(key);
          entries.set(key, { topic, subscription });
          previous?.subscription();
        } catch (error) {
          dirty = true;
          this.#sendError(ws, error);
        }
      }

      if (dirty) {
        this.#persistTopics(ws, entries);
      }
    }
  }

  #getEntries(ws: HibernatingSocket): Map<string, ActiveEntry> {
    let entries = this.#sockets.get(ws);
    if (entries === undefined) {
      entries = new Map();
      this.#sockets.set(ws, entries);
    }
    return entries;
  }

  #persistTopics(ws: HibernatingSocket, entries: Map<string, ActiveEntry>): void {
    try {
      ws.serializeAttachment({
        topics: [...entries.values()].map((entry) => entry.topic),
      } satisfies HibernationAttachment);
    } catch {
      // Keep running if socket is already tearing down.
    }
  }

  #send(ws: HibernatingSocket, message: ServerMessage): void {
    if (!this.#sockets.has(ws)) return;
    try {
      ws.send(this.#codec.encode(message));
    } catch {
      this.#cleanup(ws);
    }
  }

  #sendError(ws: HibernatingSocket, cause: unknown): void {
    const error = toError(cause);
    this.#send(ws, { type: "error", name: error.name, message: error.message });
  }

  #cleanup(ws: HibernatingSocket): void {
    const entries = this.#sockets.get(ws);
    if (entries === undefined) return;
    this.#sockets.delete(ws);
    for (const entry of entries.values()) {
      entry.subscription();
    }
    try {
      ws.serializeAttachment({ topics: [] } satisfies HibernationAttachment);
    } catch {
      // Socket may already be closed.
    }
  }
}
