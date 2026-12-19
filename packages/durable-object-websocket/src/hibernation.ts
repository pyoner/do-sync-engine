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
} from "./protocol.ts";

const DEFAULT_TAG = "do-sync-engine";
const FAILURE_CODE = 1011;
const FAILURE_REASON = "Sync server failed for this connection";
const GOING_AWAY_CODE = 1001;
const GOING_AWAY_REASON = "Sync server is shutting down";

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

type Entries = Map<string, ActiveEntry>;

type HibernationAttachment = {
  readonly topics: readonly Topic[];
};

function topicsOf(entries: Entries): Topic[] {
  return [...entries.values()].map((entry) => entry.topic);
}

function closeQuietly(ws: HibernatingSocket, code?: number, reason?: string): void {
  try {
    ws.close(code, reason);
  } catch {
    // The runtime may already have closed the socket.
  }
}

export class WebSocketHub<
  Q extends QueryRecord = QueryRecord,
  M extends MutationRecord = MutationRecord,
> implements Disposable {
  readonly #ctx: HibernationContext;
  readonly #engine: SyncEngine<Q, M>;
  readonly #codec: Codec;
  readonly #tag: string;
  readonly #sockets = new Map<HibernatingSocket, Entries>();

  constructor(ctx: HibernationContext, engine: SyncEngine<Q, M>, options?: WebSocketHubOptions) {
    this.#ctx = ctx;
    this.#engine = engine;
    this.#codec = options?.codec ?? jsonCodec;
    this.#tag = options?.tag ?? DEFAULT_TAG;
    for (const ws of this.#ctx.getWebSockets(this.#tag)) {
      this.#restore(ws);
    }
  }

  upgrade(request: Request): Response {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return new Response("This endpoint only accepts WebSocket requests.", { status: 400 });
    }
    const pair = new WebSocketPair();
    this.accept(pair[1]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  accept(ws: HibernatingSocket): void {
    // Accepting a socket that this hub already owns does nothing.
    if (this.#sockets.has(ws)) return;
    this.#ctx.acceptWebSocket(ws, [this.#tag]);
    try {
      ws.serializeAttachment({ topics: [] } satisfies HibernationAttachment);
    } catch (error) {
      closeQuietly(ws, FAILURE_CODE, FAILURE_REASON);
      throw error;
    }
    this.#sockets.set(ws, new Map());
  }

  webSocketMessage(ws: HibernatingSocket, message: WireData): void {
    // A Durable Object can host several hubs with different tags. A socket that this hub
    // does not own belongs to another hub, or is already closed: ignore it.
    const entries = this.#sockets.get(ws);
    if (entries === undefined) return;

    let parsed;
    try {
      parsed = decodeClientMessage(message, this.#codec);
    } catch (error) {
      this.#sendError(ws, error);
      return;
    }

    if (parsed.type === "subscribe") {
      this.#subscribe(ws, entries, parsed.topic);
      return;
    }
    if (parsed.type === "unsubscribe") {
      this.#unsubscribe(ws, entries, parsed.topic);
      return;
    }
    try {
      this.#engine.sync(parsed.mutation as never, parsed.params as never);
    } catch (error) {
      this.#sendError(ws, error);
    }
  }

  webSocketClose(ws: HibernatingSocket, code: number, reason: string, _wasClean?: boolean): void {
    if (!this.#drop(ws)) return;
    // RFC 6455 forbids passing reserved codes (1005, 1006, 1015) to close().
    if (code === 1000 || (code >= 3000 && code <= 4999)) closeQuietly(ws, code, reason);
    else closeQuietly(ws);
  }

  webSocketError(ws: HibernatingSocket, _error?: unknown): void {
    this.#drop(ws);
  }

  /** Cancels all Subscriptions and closes every socket that this hub owns with 1001. */
  [Symbol.dispose](): void {
    for (const ws of [...this.#sockets.keys()]) {
      if (this.#drop(ws)) closeQuietly(ws, GOING_AWAY_CODE, GOING_AWAY_REASON);
    }
  }

  #subscribe(ws: HibernatingSocket, entries: Entries, topic: Topic): void {
    let key: string;
    try {
      key = topicKey(topic);
    } catch (error) {
      this.#sendError(ws, error);
      return;
    }

    const previousTopics = topicsOf(entries);
    const nextTopics = entries.has(key)
      ? [...entries.entries()].map(([entryKey, entry]) => (entryKey === key ? topic : entry.topic))
      : [...previousTopics, topic];

    // Persist before subscribing so attachment overflow leaves no orphan listener.
    try {
      ws.serializeAttachment({ topics: nextTopics } satisfies HibernationAttachment);
    } catch (error) {
      this.#sendError(ws, error);
      return;
    }

    let subscription: Subscription;
    try {
      subscription = this.#engine.subscribe(topic as never, (event) => {
        this.#send(ws, { type: "event", topic: event.topic, value: event.value });
      });
    } catch (error) {
      if (this.#sockets.get(ws) !== entries) return;
      if (this.#persist(ws, previousTopics)) this.#sendError(ws, error);
      return;
    }

    // The first Event can terminate the socket before subscribe returns.
    if (this.#sockets.get(ws) !== entries) {
      subscription();
      return;
    }
    const previous = entries.get(key);
    entries.set(key, { topic, subscription });
    previous?.subscription();
  }

  #unsubscribe(ws: HibernatingSocket, entries: Entries, topic: Topic): void {
    let key: string;
    try {
      key = topicKey(topic);
    } catch (error) {
      this.#sendError(ws, error);
      return;
    }

    const previous = entries.get(key);
    if (previous === undefined) return;
    const remaining = topicsOf(entries).filter((entry) => entry !== previous.topic);
    if (!this.#persist(ws, remaining)) return;
    entries.delete(key);
    previous.subscription();
  }

  #restore(ws: HibernatingSocket): void {
    // Register first so error delivery and termination see this socket as live.
    const entries: Entries = new Map();
    this.#sockets.set(ws, entries);

    let raw: unknown;
    try {
      raw = ws.deserializeAttachment();
    } catch (error) {
      if (this.#sendError(ws, error)) this.#persist(ws, []);
      return;
    }

    const stored = typeof raw === "object" && raw !== null && "topics" in raw ? raw.topics : null;
    const candidates: readonly unknown[] = Array.isArray(stored) ? stored : [];
    let dirty = candidates !== stored;

    for (const topic of candidates) {
      if (!isTopic(topic)) {
        dirty = true;
        continue;
      }
      let key: string;
      let subscription: Subscription;
      let silent = true;
      try {
        key = topicKey(topic);
        if (entries.has(key)) {
          dirty = true;
          continue;
        }
        // The engine already sent this value before hibernation; seed deduplication only.
        subscription = this.#engine.subscribe(topic as never, (event) => {
          if (!silent) this.#send(ws, { type: "event", topic: event.topic, value: event.value });
        });
      } catch (error) {
        dirty = true;
        if (!this.#sendError(ws, error)) return;
        continue;
      }
      silent = false;
      entries.set(key, { topic, subscription });
    }

    if (dirty) this.#persist(ws, topicsOf(entries));
  }

  /** Writes the topic list. A failed write on a live socket terminates it. */
  #persist(ws: HibernatingSocket, topics: readonly Topic[]): boolean {
    try {
      ws.serializeAttachment({ topics } satisfies HibernationAttachment);
      return true;
    } catch {
      this.#terminate(ws);
      return false;
    }
  }

  /** Returns false when the socket is gone or the message terminated it. */
  #send(ws: HibernatingSocket, message: ServerMessage): boolean {
    if (!this.#sockets.has(ws)) return false;
    let data: WireData;
    try {
      data = this.#codec.encode(message);
    } catch {
      this.#terminate(ws);
      return false;
    }
    try {
      ws.send(data);
    } catch {
      this.#terminate(ws);
      return false;
    }
    return true;
  }

  #sendError(ws: HibernatingSocket, cause: unknown): boolean {
    const error = toError(cause);
    return this.#send(ws, { type: "error", name: error.name, message: error.message });
  }

  #terminate(ws: HibernatingSocket): void {
    if (this.#drop(ws)) closeQuietly(ws, FAILURE_CODE, FAILURE_REASON);
  }

  #drop(ws: HibernatingSocket): boolean {
    const entries = this.#sockets.get(ws);
    if (entries === undefined) return false;
    this.#sockets.delete(ws);
    for (const entry of entries.values()) {
      entry.subscription();
    }
    try {
      ws.serializeAttachment({ topics: [] } satisfies HibernationAttachment);
    } catch {
      // The socket may already be closed.
    }
    return true;
  }
}
