import type { BaseParams, Topic } from "./types.ts";

type WalkMode = "strict" | "lenient";
type Writer = (token: string) => void;

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, "0");
  }
  return out;
}

function encodeToString(
  value: unknown,
  mode: WalkMode,
  seen: Set<object>,
  refIds: Map<object, number>,
): string {
  let out = "";
  walkCanonical(
    value,
    (token) => {
      out += token;
    },
    mode,
    seen,
    refIds,
  );
  return out;
}

function walkCanonical(
  value: unknown,
  write: Writer,
  mode: WalkMode,
  seen: Set<object>,
  refIds: Map<object, number>,
): void {
  if (value === undefined) {
    write("u;");
    return;
  }
  if (value === null) {
    write("l;");
    return;
  }

  const kind = typeof value;
  if (kind === "boolean") {
    write(value ? "b:1;" : "b:0;");
    return;
  }
  if (kind === "number") {
    if (Object.is(value, -0)) {
      write("n:0;");
      return;
    }
    if (Number.isNaN(value)) {
      write("n:NaN;");
      return;
    }
    write(`n:${String(value)};`);
    return;
  }
  if (kind === "bigint") {
    write(`i:${String(value)};`);
    return;
  }
  if (kind === "string") {
    const str = value as string;
    write(`s:${str.length}:${str};`);
    return;
  }
  if (kind === "function" || kind === "symbol") {
    if (mode === "strict") {
      throw new TypeError(`Unsupported ${kind} value in topic params`);
    }
    const label = kind === "symbol" ? String(value) : (value as { name?: string }).name || "";
    write(`${kind === "symbol" ? "y" : "f"}:${label.length}:${label};`);
    return;
  }

  if (value instanceof Date) {
    const time = value.getTime();
    write(`d:${Number.isNaN(time) ? "NaN" : String(time)};`);
    return;
  }
  if (value instanceof RegExp) {
    write(`r:${value.source.length}:${value.source}:${value.flags};`);
    return;
  }
  if (ArrayBuffer.isView(value)) {
    const bytes = new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
    const ctorName = value.constructor?.name ?? "View";
    write(`v:${ctorName.length}:${ctorName}:${bytes.byteLength}:${bytesToHex(bytes)};`);
    return;
  }
  if (value instanceof ArrayBuffer) {
    const bytes = new Uint8Array(value);
    write(`ab:${bytes.byteLength}:${bytesToHex(bytes)};`);
    return;
  }

  const obj = value as object;
  if (seen.has(obj)) {
    if (mode === "strict") {
      throw new TypeError("Circular reference in topic params");
    }
    const id = refIds.get(obj) ?? 0;
    write(`c:${id};`);
    return;
  }

  seen.add(obj);
  if (mode === "lenient" && !refIds.has(obj)) {
    refIds.set(obj, refIds.size);
  }
  try {
    if (Array.isArray(obj)) {
      write(`a:${obj.length}:[`);
      for (const item of obj) {
        walkCanonical(item, write, mode, seen, refIds);
      }
      write("];");
      return;
    }

    if (obj instanceof Set) {
      const encoded: string[] = [];
      for (const item of obj) {
        encoded.push(encodeToString(item, mode, seen, refIds));
      }
      encoded.sort();
      write(`e:${encoded.length}:[`);
      for (const item of encoded) {
        write(`${item.length}:${item}`);
      }
      write("];");
      return;
    }

    if (obj instanceof Map) {
      const entries: Array<[string, string]> = [];
      for (const [k, v] of obj) {
        entries.push([
          encodeToString(k, mode, seen, refIds),
          encodeToString(v, mode, seen, refIds),
        ]);
      }
      entries.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : a[1] < b[1] ? -1 : 1));
      write(`m:${entries.length}:[`);
      for (const [k, v] of entries) {
        write(`${k.length}:${k}=${v.length}:${v}`);
      }
      write("];");
      return;
    }

    const record = obj as Record<string, unknown>;
    const keys = Object.keys(record).sort();
    write(`o:${keys.length}:{`);
    for (const key of keys) {
      write(`${key.length}:${key}=`);
      walkCanonical(record[key], write, mode, seen, refIds);
    }
    if (mode === "lenient" && obj instanceof Error) {
      write(`err:${obj.name.length}:${obj.name}:${obj.message.length}:${obj.message}`);
    }
    write("};");
  } finally {
    seen.delete(obj);
  }
}

export function topicKey(topic: Topic): string {
  if (
    topic === null ||
    typeof topic !== "object" ||
    typeof topic.name !== "string" ||
    !Array.isArray(topic.params)
  ) {
    throw new TypeError("Topic must be an object with a string name and array params");
  }

  let out = "";
  const seen = new Set<object>();
  const refIds = new Map<object, number>();
  const write: Writer = (token) => {
    out += token;
  };
  write(`t:${topic.name.length}:${topic.name}:`);
  walkCanonical(topic.params, write, "strict", seen, refIds);
  return out;
}

function cloneRecursive<T>(value: T, seen: WeakMap<object, unknown>): T {
  if (value === null || typeof value !== "object") return value;

  if (value instanceof Date) return new Date(value.getTime()) as T;
  if (value instanceof RegExp) return new RegExp(value.source, value.flags) as T;
  if (value instanceof ArrayBuffer) return value.slice(0) as T;
  if (value instanceof DataView) {
    return new DataView(
      value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength),
    ) as T;
  }
  if (ArrayBuffer.isView(value)) {
    const bufferCopy = value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength);
    return Reflect.construct(value.constructor, [bufferCopy]) as T;
  }

  const existing = seen.get(value);
  if (existing !== undefined) return existing as T;

  if (Array.isArray(value)) {
    const copy: unknown[] = [];
    seen.set(value, copy);
    for (const item of value) {
      copy.push(cloneRecursive(item, seen));
    }
    return copy as T;
  }

  if (value instanceof Set) {
    const copy = new Set<unknown>();
    seen.set(value, copy);
    for (const item of value) {
      copy.add(cloneRecursive(item, seen));
    }
    return copy as T;
  }

  if (value instanceof Map) {
    const copy = new Map<unknown, unknown>();
    seen.set(value, copy);
    for (const [k, v] of value) {
      copy.set(cloneRecursive(k, seen), cloneRecursive(v, seen));
    }
    return copy as T;
  }

  const copy: Record<string, unknown> = {};
  seen.set(value, copy);
  for (const key of Object.keys(value)) {
    // Define an own property, so a key such as "__proto__" stays data, as topicKey reads it.
    Object.defineProperty(copy, key, {
      value: cloneRecursive((value as Record<string, unknown>)[key], seen),
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }
  return copy as T;
}

export function cloneValue<T>(value: T): T {
  return cloneRecursive(value, new WeakMap());
}

/**
 * Returns a deep copy of `topic` with only `name` and `params`. It reads each value of the
 * input once, so a Proxy or getter cannot give the copy and a later `topicKey` call different
 * values. Typed-array views copy only their own bytes.
 */
export function cloneTopic<Name extends string, Params extends BaseParams>(
  topic: Topic<Name, Params>,
): Topic<Name, Params> {
  return {
    name: topic.name,
    params: cloneValue(topic.params),
  };
}

export function fingerprint(value: unknown): string {
  // Four independent 32-bit Math.imul lanes produce a 128-bit digest in O(1) memory.
  let h0 = 0x811c9dc5;
  let h1 = 0x9e3779b1;
  let h2 = 0x85ebca6b;
  let h3 = 0xc2b2ae35;
  let length = 0;

  const write: Writer = (token) => {
    for (let i = 0; i < token.length; i++) {
      const ch = token.charCodeAt(i);
      h0 = Math.imul(h0 ^ ch, 0x01000193);
      h1 = Math.imul(h1 ^ (ch + 0x9e37), 0x85ebca6b);
      h2 = Math.imul(h2 ^ ((ch << 5) | (ch >>> 11)), 0xc2b2ae35);
      h3 = Math.imul(h3 ^ (ch ^ length), 0x27d4eb2f);
      length = (length + 1) | 0;
    }
  };

  walkCanonical(value, write, "lenient", new Set(), new Map());

  h0 = Math.imul(h0 ^ (h0 >>> 16) ^ length, 0x85ebca6b);
  h1 = Math.imul(h1 ^ (h1 >>> 13) ^ h0, 0xc2b2ae35);
  h2 = Math.imul(h2 ^ (h2 >>> 16) ^ h1, 0x27d4eb2f);
  h3 = Math.imul(h3 ^ (h3 >>> 15) ^ h2, 0x165667b1);

  return (
    (h0 >>> 0).toString(16).padStart(8, "0") +
    (h1 >>> 0).toString(16).padStart(8, "0") +
    (h2 >>> 0).toString(16).padStart(8, "0") +
    (h3 >>> 0).toString(16).padStart(8, "0")
  );
}
