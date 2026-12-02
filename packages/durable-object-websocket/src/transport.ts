import type { RpcTransport } from "capnweb";

/** Cap'n Web transport over a hibernatable WebSocket. The Durable Object feeds socket events in. */
export class HibernatableWebSocketTransport implements RpcTransport {
  readonly #socket: WebSocket;
  readonly #queue: string[] = [];
  #pending: PromiseWithResolvers<string> | undefined;
  #failure: { reason: unknown } | undefined;

  constructor(socket: WebSocket) {
    this.#socket = socket;
  }

  send(message: string): void {
    this.#socket.send(message);
  }

  receive(): Promise<string> {
    const message = this.#queue.shift();
    if (message !== undefined) return Promise.resolve(message);
    if (this.#failure) return Promise.reject(this.#failure.reason);
    this.#pending = Promise.withResolvers<string>();
    return this.#pending.promise;
  }

  abort(reason: unknown): void {
    let message = reason instanceof Error ? reason.message : String(reason);
    const bytes = new TextEncoder().encode(message);
    // Close reasons longer than 123 bytes throw.
    if (bytes.length > 123) {
      message = new TextDecoder().decode(bytes.subarray(0, 123), { stream: true });
    }
    this.#socket.close(3000, message);
    this.fail(reason);
  }

  deliver(message: string | ArrayBuffer): void {
    if (this.#failure) return;
    if (typeof message !== "string") {
      this.fail(new TypeError("Received unexpected message type from WebSocket."));
      return;
    }
    const pending = this.#pending;
    if (pending === undefined) {
      this.#queue.push(message);
      return;
    }
    this.#pending = undefined;
    pending.resolve(message);
  }

  fail(reason: unknown): void {
    if (this.#failure) return;
    this.#failure = { reason };
    const pending = this.#pending;
    this.#pending = undefined;
    pending?.reject(reason);
  }
}
