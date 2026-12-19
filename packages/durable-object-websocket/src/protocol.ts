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
    return { type: msg.type, topic: { name: msg.topic.name, params: msg.topic.params } };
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

/**
 * Throws a TypeError when `JSON.stringify` followed by `JSON.parse` would not give back `value`.
 * `label` names `value` in the error message, for example `"topic.params"`.
 */
export function assertJsonPreserved(value: unknown, label: string): void {
  checkJson(value, label, [], new Set());
}

function checkJson(
  value: unknown,
  label: string,
  path: Array<string | number>,
  ancestors: Set<object>,
): void {
  const problem = jsonProblem(value, ancestors);
  if (problem !== undefined) throw lossError(label, path, `is ${problem}`);
  if (value === null || typeof value !== "object") return;

  ancestors.add(value);
  if (Array.isArray(value)) {
    const length = value.length;
    for (let index = 0; index < length; index++) {
      path.push(index);
      const descriptor = Object.getOwnPropertyDescriptor(value, index);
      if (descriptor === undefined) throw lossError(label, path, "is an empty array slot");
      checkJson(dataValue(descriptor, label, path), label, path, ancestors);
      path.pop();
    }
    // Own keys are the indexes 0..length-1 and "length"; JSON drops any other key.
    if (Reflect.ownKeys(value).length !== length + 1) {
      throw lossError(label, path, "is an array with properties that are not indexes");
    }
  } else {
    for (const key of Reflect.ownKeys(value)) {
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      // JSON skips non-enumerable properties, so they are not part of the sent value.
      if (descriptor?.enumerable !== true) continue;
      if (typeof key === "symbol") {
        throw lossError(label, path, "has a property with a symbol key");
      }
      path.push(key);
      checkJson(dataValue(descriptor, label, path), label, path, ancestors);
      path.pop();
    }
  }
  // Track only the current path so repeated non-cyclic references stay valid.
  ancestors.delete(value);
}

/** Rejects accessors: JSON would call the getter again and could get a different value. */
function dataValue(
  descriptor: PropertyDescriptor,
  label: string,
  path: ReadonlyArray<string | number>,
): unknown {
  if (descriptor.get !== undefined || descriptor.set !== undefined) {
    throw lossError(label, path, "is an accessor property");
  }
  return descriptor.value;
}

function lossError(
  label: string,
  path: ReadonlyArray<string | number>,
  problem: string,
): TypeError {
  return new TypeError(
    `${formatPath(label, path)} ${problem}. The default JSON codec cannot send this value without change. Use a custom codec.`,
  );
}

function jsonProblem(value: unknown, ancestors: Set<object>): string | undefined {
  switch (typeof value) {
    case "string":
    case "boolean":
      return undefined;
    case "number":
      return Number.isFinite(value) ? undefined : String(value);
    case "object": {
      if (value === null) return undefined;
      if (ancestors.has(value)) return "a circular reference";
      if (!Array.isArray(value)) {
        const proto: object | null = Object.getPrototypeOf(value);
        if (proto !== Object.prototype && proto !== null) {
          // Read the constructor through its descriptor, so no getter runs.
          const ctor: unknown = Object.getOwnPropertyDescriptor(proto, "constructor")?.value;
          return typeof ctor === "function" && ctor.name !== ""
            ? `a ${ctor.name} object`
            : "an object that is not a plain object";
        }
      }
      return toJsonProblem(value);
    }
    default:
      return typeof value;
  }
}

/** Finds `toJSON` on `value` or its prototypes through descriptors, so no getter runs. */
function toJsonProblem(value: object): string | undefined {
  for (let object: object | null = value; object !== null; object = Object.getPrototypeOf(object)) {
    const descriptor = Object.getOwnPropertyDescriptor(object, "toJSON");
    if (descriptor === undefined) continue;
    if (descriptor.get !== undefined || descriptor.set !== undefined) {
      return "an object with a toJSON accessor";
    }
    return typeof descriptor.value === "function" ? "an object with a toJSON method" : undefined;
  }
  return undefined;
}

function formatPath(label: string, path: ReadonlyArray<string | number>): string {
  let out = label;
  for (const part of path) {
    out +=
      typeof part === "number"
        ? `[${part}]`
        : /^[A-Za-z_$][\w$]*$/.test(part)
          ? `.${part}`
          : `[${JSON.stringify(part)}]`;
  }
  return out;
}
