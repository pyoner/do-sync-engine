import type { Topic } from "@do-sync-engine/core";

export type WireData = string | ArrayBuffer | ArrayBufferView;

export type Codec = {
  readonly encode: (message: unknown) => WireData;
  readonly decode: (data: WireData) => unknown;
};

export type ClientMessage =
  | { readonly type: "subscribe"; readonly topic: Topic }
  | { readonly type: "unsubscribe"; readonly topic: Topic }
  | { readonly type: "sync"; readonly mutation: string; readonly params: readonly unknown[] };

export type ServerMessage =
  | { readonly type: "event"; readonly topic: Topic; readonly value: unknown }
  | { readonly type: "error"; readonly name?: string; readonly message: string };

const decoder = new TextDecoder();

export const jsonCodec: Codec = {
  encode: (message) => JSON.stringify(message),
  decode: (data) => {
    if (typeof data === "string") return JSON.parse(data) as unknown;
    return JSON.parse(decoder.decode(data)) as unknown;
  },
};

export function isWireData(value: unknown): value is WireData {
  return typeof value === "string" || value instanceof ArrayBuffer || ArrayBuffer.isView(value);
}

export function isTopic(value: unknown): value is Topic {
  if (value === null || typeof value !== "object") return false;
  const candidate = value as { name?: unknown; params?: unknown };
  return typeof candidate.name === "string" && Array.isArray(candidate.params);
}

export function parseClientMessage(value: unknown): ClientMessage | null {
  if (value === null || typeof value !== "object") return null;
  const msg = value as {
    type?: unknown;
    topic?: unknown;
    mutation?: unknown;
    params?: unknown;
  };
  if (msg.type === "subscribe" || msg.type === "unsubscribe") {
    if (!isTopic(msg.topic)) return null;
    return { type: msg.type, topic: msg.topic };
  }
  if (msg.type === "sync" && typeof msg.mutation === "string" && Array.isArray(msg.params)) {
    return { type: "sync", mutation: msg.mutation, params: msg.params };
  }
  return null;
}

export function parseServerMessage(value: unknown): ServerMessage | null {
  if (value === null || typeof value !== "object") return null;
  const msg = value as {
    type?: unknown;
    topic?: unknown;
    value?: unknown;
    name?: unknown;
    message?: unknown;
  };
  if (msg.type === "event") {
    if (!isTopic(msg.topic)) return null;
    return { type: "event", topic: msg.topic, value: msg.value };
  }
  if (msg.type === "error" && typeof msg.message === "string") {
    return typeof msg.name === "string"
      ? { type: "error", name: msg.name, message: msg.message }
      : { type: "error", message: msg.message };
  }
  return null;
}

export function decodeClientMessage(data: unknown, codec: Codec): ClientMessage {
  if (!isWireData(data)) {
    throw new TypeError("Unsupported WebSocket message data");
  }
  const decoded = codec.decode(data);
  const message = parseClientMessage(decoded);
  if (message === null) {
    throw new TypeError("Invalid sync message");
  }
  return message;
}

export function toError(cause: unknown): Error {
  return cause instanceof Error ? cause : new Error(String(cause), { cause });
}
