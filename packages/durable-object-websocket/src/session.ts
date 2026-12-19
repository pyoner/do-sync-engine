import { topicKey } from "@do-sync-engine/core";
import type { MutationRecord, QueryRecord, Subscription, SyncEngine } from "@do-sync-engine/core";
import {
  isWireData,
  jsonCodec,
  parseClientMessage,
  toError,
  type Codec,
  type ServerMessage,
  type WireData,
} from "./protocol";

export type SocketMessageEvent = { readonly data: unknown };

export interface ServerSocket {
  send(data: WireData): void;
  addEventListener(type: "message", listener: (event: SocketMessageEvent) => void): void;
  addEventListener(type: "close" | "error", listener: () => void): void;
  removeEventListener(type: "message", listener: (event: SocketMessageEvent) => void): void;
  removeEventListener(type: "close" | "error", listener: () => void): void;
}

export type SocketSessionOptions = {
  readonly codec?: Codec;
};

export class SocketSession<
  Q extends QueryRecord = QueryRecord,
  M extends MutationRecord = MutationRecord,
> implements Disposable {
  readonly #engine: SyncEngine<Q, M>;
  readonly #socket: ServerSocket;
  readonly #codec: Codec;
  readonly #active = new Map<string, Subscription>();
  #disposed = false;

  readonly #handleMessage = (event: SocketMessageEvent): void => {
    this.#onMessage(event);
  };
  readonly #handleClose = (): void => {
    this[Symbol.dispose]();
  };

  constructor(engine: SyncEngine<Q, M>, socket: ServerSocket, options?: SocketSessionOptions) {
    this.#engine = engine;
    this.#socket = socket;
    this.#codec = options?.codec ?? jsonCodec;
    socket.addEventListener("message", this.#handleMessage);
    socket.addEventListener("close", this.#handleClose);
    socket.addEventListener("error", this.#handleClose);
  }

  #send(message: ServerMessage): void {
    if (this.#disposed) return;
    try {
      this.#socket.send(this.#codec.encode(message));
    } catch {
      this[Symbol.dispose]();
    }
  }

  #sendError(cause: unknown): void {
    const error = toError(cause);
    this.#send({ type: "error", name: error.name, message: error.message });
  }

  #onMessage(event: SocketMessageEvent): void {
    if (this.#disposed) return;
    if (!isWireData(event.data)) {
      this.#sendError(new TypeError("Unsupported WebSocket message data"));
      return;
    }

    let decoded: unknown;
    try {
      decoded = this.#codec.decode(event.data);
    } catch (error) {
      this.#sendError(error);
      return;
    }

    const message = parseClientMessage(decoded);
    if (message === null) {
      this.#sendError(new TypeError("Invalid sync message"));
      return;
    }

    if (message.type === "subscribe") {
      try {
        const key = topicKey(message.topic);
        const subscription = this.#engine.subscribe(message.topic as never, (ev) => {
          this.#send({ type: "event", topic: ev.topic, value: ev.value });
        });
        const previous = this.#active.get(key);
        this.#active.set(key, subscription);
        previous?.();
      } catch (error) {
        this.#sendError(error);
      }
      return;
    }

    if (message.type === "unsubscribe") {
      try {
        const key = topicKey(message.topic);
        const previous = this.#active.get(key);
        if (previous === undefined) return;
        this.#active.delete(key);
        previous();
      } catch (error) {
        this.#sendError(error);
      }
      return;
    }

    try {
      this.#engine.sync(message.mutation as never, message.params as never);
    } catch (error) {
      this.#sendError(error);
    }
  }

  [Symbol.dispose](): void {
    if (this.#disposed) return;
    this.#disposed = true;
    this.#socket.removeEventListener("message", this.#handleMessage);
    this.#socket.removeEventListener("close", this.#handleClose);
    this.#socket.removeEventListener("error", this.#handleClose);
    for (const subscription of this.#active.values()) {
      subscription();
    }
    this.#active.clear();
  }
}
