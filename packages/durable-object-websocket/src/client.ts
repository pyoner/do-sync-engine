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
  isWireData,
  jsonCodec,
  parseServerMessage,
  toError,
  type ClientMessage,
  type Codec,
  type WireData,
} from "./protocol";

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

  return {
    connect(handlers: SyncTransportHandlers<Q>): SyncConnection<Q, M> {
      const SocketCtor =
        options.WebSocket ?? (globalThis.WebSocket as unknown as new (url: string) => ClientSocket);
      const ws = new SocketCtor(options.url);
      let closed = false;
      let opened = false;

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

      const closeWith = (message: string) => {
        if (closed) return;
        closed = true;
        cleanupListeners();
        handlers.onClose(new Error(message));
      };

      const onError = () => closeWith("WebSocket connection failed");
      const onClose = () => closeWith("WebSocket connection closed");

      const send = (message: ClientMessage) => {
        if (closed) return;
        try {
          ws.send(codec.encode(message));
        } catch (error) {
          handlers.onError(toError(error));
        }
      };

      ws.addEventListener("message", onMessage);
      ws.addEventListener("error", onError);
      ws.addEventListener("close", onClose);

      if (ws.readyState === 1) {
        queueMicrotask(onOpen);
      } else {
        ws.addEventListener("open", onOpen);
      }

      return {
        subscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>) {
          send({ type: "subscribe", topic });
        },
        unsubscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>) {
          send({ type: "unsubscribe", topic });
        },
        sync<Name extends StringKey<M>>(mutation: Name, params: OpParams<M[Name]>) {
          send({ type: "sync", mutation, params });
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

export { jsonCodec } from "./protocol";
export type { Codec, WireData } from "./protocol";
