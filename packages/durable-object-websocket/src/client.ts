import type {
  MutationRecord,
  OpParams,
  OpResult,
  QueryRecord,
  StringKey,
  SyncConnection,
  SyncTransport,
  SyncTransportHandlers,
  Topic,
  Topics,
} from "@do-sync-engine/core";
import {
  assertJsonPreserved,
  isTopic,
  isWireData,
  jsonCodec,
  parseServerMessage,
  toError,
  type ClientMessage,
  type Codec,
  type WireData,
} from "./protocol.ts";

export type SocketMessageEvent = { readonly data: unknown };

export interface ClientSocket {
  readonly readyState: number;
  send(data: WireData): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: "open" | "close" | "error", listener: () => void): void;
  addEventListener(type: "message", listener: (event: SocketMessageEvent) => void): void;
  removeEventListener(type: "open" | "close" | "error", listener: () => void): void;
  removeEventListener(type: "message", listener: (event: SocketMessageEvent) => void): void;
}

export type WebSocketTransportOptions = {
  readonly url: string;
  readonly codec?: Codec;
  readonly WebSocket?: new (url: string) => ClientSocket;
};

export function createWebSocketTransport<
  Q extends QueryRecord = QueryRecord,
  M extends MutationRecord = MutationRecord,
>(options: WebSocketTransportOptions): SyncTransport<Q, M> {
  const codec = options.codec ?? jsonCodec;
  const checkJson = codec === jsonCodec;

  const encode = (message: ClientMessage): WireData => {
    try {
      return codec.encode(message);
    } catch (error) {
      throw toError(error);
    }
  };

  const encodeTopic = (type: "subscribe" | "unsubscribe", topic: Topic): WireData => {
    if (!isTopic(topic)) {
      throw new TypeError("Topic must be an object with a string name and array params");
    }
    if (checkJson) assertJsonPreserved(topic.params, "topic.params");
    return encode({ type, topic: { name: topic.name, params: topic.params } });
  };

  return {
    connect(handlers: SyncTransportHandlers<Q>): SyncConnection<Q, M> {
      const SocketCtor =
        options.WebSocket ?? (globalThis.WebSocket as unknown as new (url: string) => ClientSocket);
      const ws = new SocketCtor(options.url);
      let closed = false;
      let opened = false;
      // A socket that starts closing or closed is terminal at once: operations do nothing,
      // and `onClose` still arrives once, after connect() returns.
      const startedClosed = ws.readyState >= 2;

      const cleanupListeners = () => {
        ws.removeEventListener("open", onOpen);
        ws.removeEventListener("message", onMessage);
        ws.removeEventListener("error", onError);
        ws.removeEventListener("close", onClose);
      };

      const onOpen = () => {
        if (closed || opened) return;
        opened = true;
        handlers.onOpen();
      };

      const onMessage = (event: SocketMessageEvent) => {
        if (closed) return;
        if (!isWireData(event.data)) {
          handlers.onError(new TypeError("Unsupported WebSocket message data"));
          return;
        }
        let decoded: unknown;
        try {
          decoded = codec.decode(event.data);
        } catch (error) {
          handlers.onError(toError(error));
          return;
        }
        const message = parseServerMessage(decoded);
        if (message === null) {
          handlers.onError(new TypeError("Invalid server sync message"));
          return;
        }
        if (message.type === "event") {
          handlers.onEvent({
            topic: message.topic as Topics<Q>,
            value: message.value as OpResult<Q[StringKey<Q>]>,
          });
          return;
        }
        const err = new Error(message.message);
        if (message.name !== undefined) err.name = message.name;
        handlers.onError(err);
      };

      const finish = (error: Error) => {
        if (closed) return;
        closed = true;
        cleanupListeners();
        try {
          if (ws.readyState < 2) ws.close();
        } catch {
          // `error` is the reported cause.
        }
        handlers.onClose(error);
      };

      const onError = () => finish(new Error("WebSocket connection failed"));
      const onClose = () => finish(new Error("WebSocket connection closed"));

      // Callers encode first, so a local failure throws before anything is sent.
      const send = (data: WireData) => {
        try {
          ws.send(data);
        } catch (error) {
          finish(new Error("WebSocket send failed", { cause: error }));
        }
      };

      ws.addEventListener("message", onMessage);
      ws.addEventListener("error", onError);
      ws.addEventListener("close", onClose);

      if (ws.readyState === 1) {
        queueMicrotask(onOpen);
      } else if (ws.readyState === 0) {
        ws.addEventListener("open", onOpen);
      } else {
        queueMicrotask(onClose);
      }

      return {
        subscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>) {
          if (closed || startedClosed) return;
          send(encodeTopic("subscribe", topic));
        },
        unsubscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>) {
          if (closed || startedClosed) return;
          send(encodeTopic("unsubscribe", topic));
        },
        sync<Name extends StringKey<M>>(mutation: Name, params: OpParams<M[Name]>) {
          if (closed || startedClosed) return;
          if (typeof mutation !== "string" || !Array.isArray(params)) {
            throw new TypeError("Mutation must be a string name with array params");
          }
          if (checkJson) assertJsonPreserved(params, "params");
          send(encode({ type: "sync", mutation, params }));
        },
        [Symbol.dispose]() {
          if (closed) return;
          closed = true;
          cleanupListeners();
          if (ws.readyState < 2) ws.close();
        },
      };
    },
  };
}

export { jsonCodec } from "./protocol.ts";
export type { Codec, WireData } from "./protocol.ts";
