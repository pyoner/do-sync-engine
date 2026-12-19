import { describe, expect, it } from "vite-plus/test";
import { SyncEngine, type Mutation, type Query } from "@do-sync-engine/core";
import { createWebSocketTransport, type ClientSocket } from "../src/client.ts";
import {
  WebSocketHub,
  type HibernatingSocket,
  type HibernationContext,
} from "../src/hibernation.ts";
import type { Codec, WireData } from "../src/protocol.ts";
import { SocketSession, type ServerSocket } from "../src/session.ts";

type TestQueries = {
  value: Query<[], number>;
  echoParams: Query<[bigint, undefined | null], { count: bigint; optional: undefined | null }>;
};
type TestMutations = {
  bump: Mutation<[], void>;
};

function createFakeSocketEnd() {
  const listeners = new Map<string, Set<(event?: unknown) => void>>();
  return {
    listeners,
    addEventListener(type: string, fn: (event?: unknown) => void) {
      const set = listeners.get(type) ?? new Set();
      set.add(fn);
      listeners.set(type, set);
    },
    removeEventListener(type: string, fn: (event?: unknown) => void) {
      listeners.get(type)?.delete(fn);
    },
    emit(type: string, event?: unknown) {
      for (const fn of [...(listeners.get(type) ?? [])]) fn(event);
    },
  };
}

function createSocketPair() {
  const serverEnd = createFakeSocketEnd();
  const clientEnd = createFakeSocketEnd();
  let closed = false;

  const server: ServerSocket = {
    send: (data: WireData) => {
      if (closed) throw new Error("socket closed");
      clientEnd.emit("message", { data });
    },
    addEventListener: serverEnd.addEventListener as ServerSocket["addEventListener"],
    removeEventListener: serverEnd.removeEventListener as ServerSocket["removeEventListener"],
  };

  const client: ClientSocket = {
    readyState: 1,
    send: (data: WireData) => {
      if (closed) throw new Error("socket closed");
      serverEnd.emit("message", { data });
    },
    close: () => {
      if (closed) return;
      closed = true;
      clientEnd.emit("close");
      serverEnd.emit("close");
    },
    addEventListener: clientEnd.addEventListener as ClientSocket["addEventListener"],
    removeEventListener: clientEnd.removeEventListener as ClientSocket["removeEventListener"],
  };

  return {
    server,
    client,
    serverEnd,
    injectRawToServer: (data: unknown) => serverEnd.emit("message", { data }),
  };
}

function connectInProcess<Q extends TestQueries, M extends TestMutations>(
  engine: SyncEngine<Q, M>,
  options?: { codec?: Codec },
) {
  const pair = createSocketPair();
  const session = new SocketSession(engine, pair.server, options);
  const events: Array<{ topic: { name: string; params: readonly unknown[] }; value: unknown }> = [];
  const errors: Error[] = [];

  const transport = createWebSocketTransport<Q, M>({
    url: "ws://in-process",
    codec: options?.codec,
    WebSocket: class {
      constructor() {
        return pair.client;
      }
    } as unknown as new (url: string) => ClientSocket,
  });

  let openResolve!: () => void;
  const opened = new Promise<void>((resolve) => {
    openResolve = resolve;
  });

  const conn = transport.connect({
    onOpen: () => openResolve(),
    onEvent: (event) => events.push(event),
    onError: (error) => errors.push(error),
    onClose: () => {},
  });

  return { pair, session, conn, events, errors, opened };
}

function encodeTagged(value: unknown): unknown {
  if (typeof value === "bigint") return { __t: "bigint", v: value.toString() };
  if (value === undefined) return { __t: "undefined" };
  if (Array.isArray(value)) return value.map(encodeTagged);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value as Record<string, unknown>).map(([k, v]) => [k, encodeTagged(v)]),
    );
  }
  return value;
}

function decodeTagged(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(decodeTagged);
  if (value !== null && typeof value === "object") {
    const obj = value as Record<string, unknown>;
    if (obj.__t === "bigint" && typeof obj.v === "string") return BigInt(obj.v);
    if (obj.__t === "undefined") return undefined;
    return Object.fromEntries(Object.entries(obj).map(([k, v]) => [k, decodeTagged(v)]));
  }
  return value;
}

const taggedCodec: Codec = {
  encode: (message) => JSON.stringify(encodeTagged(message)),
  decode: (data) =>
    decodeTagged(JSON.parse(typeof data === "string" ? data : new TextDecoder().decode(data))),
};

describe("SocketSession and client transport (in-process)", () => {
  it("subscribes, syncs live updates, unsubscribes, and disposes cleanly", async () => {
    let current = 0;
    let queryRuns = 0;
    const engine = new SyncEngine<TestQueries, TestMutations>({
      queries: {
        value: {
          tables: ["value"],
          run: () => {
            queryRuns += 1;
            return current;
          },
        },
        echoParams: { tables: [], run: (count, optional) => ({ count, optional }) },
      },
      mutations: {
        bump: {
          tables: ["value"],
          run: () => {
            current += 1;
          },
        },
      },
    });

    const { conn, session, events, opened } = connectInProcess(engine);
    await opened;

    conn.subscribe({ name: "value", params: [] });
    expect(events.map((e) => e.value)).toEqual([0]);

    conn.sync("bump", []);
    expect(events.map((e) => e.value)).toEqual([0, 1]);

    conn.unsubscribe({ name: "value", params: [] });
    const runsAfterUnsub = queryRuns;
    conn.sync("bump", []);
    expect(queryRuns).toBe(runsAfterUnsub);

    conn.subscribe({ name: "value", params: [] });
    expect(events.map((e) => e.value)).toEqual([0, 1, 2]);

    session[Symbol.dispose]();
    const runsAfterDispose = queryRuns;
    engine.sync("bump", []);
    expect(queryRuns).toBe(runsAfterDispose);
    conn[Symbol.dispose]();
  });

  it("preserves previous subscription on failed replacement", async () => {
    let shouldFail = false;
    let current = 0;
    const engine = new SyncEngine<TestQueries, TestMutations>({
      queries: {
        value: {
          tables: ["value"],
          run: () => {
            if (shouldFail) throw new Error("query failed");
            return current;
          },
        },
        echoParams: { tables: [], run: (count, optional) => ({ count, optional }) },
      },
      mutations: {
        bump: {
          tables: ["value"],
          run: () => {
            current += 1;
          },
        },
      },
    });

    const { conn, session, events, errors, opened } = connectInProcess(engine);
    await opened;

    conn.subscribe({ name: "value", params: [] });
    expect(events.map((e) => e.value)).toEqual([0]);

    shouldFail = true;
    conn.subscribe({ name: "value", params: [] });
    expect(errors).toHaveLength(1);
    expect(errors[0]?.name).toBe("QueryExecutionError");

    shouldFail = false;
    conn.sync("bump", []);
    expect(events.map((e) => e.value)).toEqual([0, 1]);

    session[Symbol.dispose]();
    conn[Symbol.dispose]();
  });

  it("self-disposes dead sockets without disrupting sibling sockets", () => {
    let value = 0;
    let queryRuns = 0;
    const engine = new SyncEngine({
      queries: {
        value: {
          tables: ["v"],
          run: () => {
            queryRuns += 1;
            return value;
          },
        },
      },
      mutations: {
        inc: {
          tables: ["v"],
          run: () => {
            value += 1;
          },
        },
      },
    });

    let deadSends = 0;
    const deadEnd = createFakeSocketEnd();
    const deadSocket: ServerSocket = {
      send: () => {
        deadSends += 1;
        if (deadSends > 1) throw new Error("socket closed");
      },
      addEventListener: deadEnd.addEventListener as ServerSocket["addEventListener"],
      removeEventListener: deadEnd.removeEventListener as ServerSocket["removeEventListener"],
    };

    const healthyEnd = createFakeSocketEnd();
    const healthyMessages: string[] = [];
    const healthySocket: ServerSocket = {
      send: (data) => {
        healthyMessages.push(String(data));
      },
      addEventListener: healthyEnd.addEventListener as ServerSocket["addEventListener"],
      removeEventListener: healthyEnd.removeEventListener as ServerSocket["removeEventListener"],
    };

    const deadSession = new SocketSession(engine, deadSocket);
    const healthySession = new SocketSession(engine, healthySocket);

    deadEnd.emit("message", {
      data: JSON.stringify({ type: "subscribe", topic: { name: "value", params: [] } }),
    });
    healthyEnd.emit("message", {
      data: JSON.stringify({ type: "subscribe", topic: { name: "value", params: [] } }),
    });
    expect(healthyMessages).toHaveLength(1);

    engine.sync("inc", []);
    expect(healthyMessages).toHaveLength(2);

    healthySession[Symbol.dispose]();
    const runsAfterHealthyDispose = queryRuns;
    engine.sync("inc", []);
    expect(queryRuns).toBe(runsAfterHealthyDispose);
    deadSession[Symbol.dispose]();
  });

  it("sends error frames on unknown query, unknown mutation, malformed JSON, and invalid shapes", async () => {
    const engine = new SyncEngine<TestQueries, TestMutations>({
      queries: {
        value: { tables: ["v"], run: () => 1 },
        echoParams: { tables: [], run: (count, optional) => ({ count, optional }) },
      },
      mutations: { bump: { tables: ["v"], run: () => {} } },
    });

    const { pair, conn, session, errors, opened } = connectInProcess(engine);
    await opened;

    conn.subscribe({ name: "unknownQuery" as never, params: [] as never });
    expect(errors[0]?.name).toBe("UnknownQueryError");

    conn.sync("unknownMutation" as never, [] as never);
    expect(errors[1]?.name).toBe("UnknownMutationError");

    pair.injectRawToServer("{bad json");
    expect(errors[2]).toBeInstanceOf(Error);

    pair.injectRawToServer(JSON.stringify({ type: "subscribe", topic: "nope" }));
    expect(errors[3]?.name).toBe("TypeError");

    session[Symbol.dispose]();
    conn[Symbol.dispose]();
  });

  it("supports custom codecs preserving bigint and null vs undefined", async () => {
    const engine = new SyncEngine<TestQueries, TestMutations>({
      queries: {
        value: { tables: ["v"], run: () => 0 },
        echoParams: { tables: [], run: (count, optional) => ({ count, optional }) },
      },
      mutations: { bump: { tables: ["v"], run: () => {} } },
    });

    const { conn, session, events, opened } = connectInProcess(engine, { codec: taggedCodec });
    await opened;

    conn.subscribe({ name: "echoParams", params: [1n, undefined] });
    conn.subscribe({ name: "echoParams", params: [1n, null] });
    expect(events.map((e) => e.value)).toEqual([
      { count: 1n, optional: undefined },
      { count: 1n, optional: null },
    ]);

    session[Symbol.dispose]();
    conn[Symbol.dispose]();
  });

  it("enforces static compile-time type constraints on transport connections", () => {
    if (false as boolean) {
      const transport = createWebSocketTransport<TestQueries, TestMutations>({
        url: "ws://example.com",
      });
      const conn = transport.connect({
        onOpen: () => {},
        onEvent: () => {},
        onError: () => {},
        onClose: () => {},
      });

      conn.subscribe({ name: "value", params: [] });
      conn.unsubscribe({ name: "value", params: [] });
      conn.sync("bump", []);

      // @ts-expect-error — unknown query name
      conn.subscribe({ name: "missing", params: [] });
      // @ts-expect-error — wrong query param type
      conn.subscribe({ name: "value", params: [123] });
      // @ts-expect-error — unknown mutation name
      conn.sync("missing", []);
      // @ts-expect-error — wrong mutation param type
      conn.sync("bump", ["extra"]);
    }
  });
});

function createFakeHibernationContext() {
  const byTag = new Map<string, Set<HibernatingSocket>>();
  return {
    acceptWebSocket(ws: HibernatingSocket, tags: string[] = []) {
      for (const tag of tags) {
        const set = byTag.get(tag) ?? new Set();
        set.add(ws);
        byTag.set(tag, set);
      }
    },
    getWebSockets(tag?: string): readonly HibernatingSocket[] {
      if (tag !== undefined) return [...(byTag.get(tag) ?? [])];
      const all = new Set<HibernatingSocket>();
      for (const set of byTag.values()) {
        for (const ws of set) all.add(ws);
      }
      return [...all];
    },
    remove(ws: HibernatingSocket) {
      for (const set of byTag.values()) set.delete(ws);
    },
  } satisfies HibernationContext & { remove(ws: HibernatingSocket): void };
}

function createFakeHibernatingSocket(options?: {
  onSend?: (data: WireData) => void;
  onSerialize?: (value: unknown) => void;
}) {
  let attachment: unknown = null;
  const messages: string[] = [];
  const closeCalls: Array<{ code?: number; reason?: string }> = [];
  const ws: HibernatingSocket = {
    send: (data) => {
      options?.onSend?.(data);
      messages.push(String(data));
    },
    close: (code?: number, reason?: string) => {
      closeCalls.push({ code, reason });
    },
    serializeAttachment: (value) => {
      options?.onSerialize?.(value);
      attachment = structuredClone(value);
    },
    deserializeAttachment: () => structuredClone(attachment),
  };
  return {
    ws,
    messages,
    closeCalls,
    getAttachment: () => structuredClone(attachment) as { topics: unknown[] } | null,
    parseMessages: () => messages.map((m) => JSON.parse(m) as Record<string, unknown>),
  };
}

describe("WebSocketHub hibernation (in-process)", () => {
  it("evicts and rehydrates subscriptions silently on wake", () => {
    const ctx = createFakeHibernationContext();
    const socket = createFakeHibernatingSocket();
    ctx.acceptWebSocket(socket.ws, ["do-sync-engine"]);
    socket.ws.serializeAttachment({ topics: [] });

    let value = 10;
    const makeEngine = () =>
      new SyncEngine({
        queries: { value: { tables: ["v"], run: () => value } },
        mutations: {
          set: {
            tables: ["v"],
            run: (next: number) => {
              value = next;
            },
          },
        },
      });

    const engine1 = makeEngine();
    const hub1 = new WebSocketHub(ctx, engine1);
    hub1.webSocketMessage(
      socket.ws,
      JSON.stringify({ type: "subscribe", topic: { name: "value", params: [] } }),
    );
    expect(socket.parseMessages()).toEqual([
      { type: "event", topic: { name: "value", params: [] }, value: 10 },
    ]);
    expect(socket.getAttachment()).toEqual({ topics: [{ name: "value", params: [] }] });

    // Simulate DO eviction: drop engine1 & hub1 completely, wake fresh engine2 & hub2.
    const engine2 = makeEngine();
    const hub2 = new WebSocketHub(ctx, engine2);
    // Silent rehydration: no duplicate snapshot sent on wake.
    expect(socket.parseMessages()).toHaveLength(1);

    // Unchanged write is deduplicated against the seeded wake fingerprint.
    engine2.sync("set", [10]);
    expect(socket.parseMessages()).toHaveLength(1);

    // Changed write pushes immediately to the rehydrated socket.
    engine2.sync("set", [20]);
    expect(socket.parseMessages()).toEqual([
      { type: "event", topic: { name: "value", params: [] }, value: 10 },
      { type: "event", topic: { name: "value", params: [] }, value: 20 },
    ]);

    hub2[Symbol.dispose]();
  });

  it("handles post-wake unsubscribe, reserved close codes, and webSocketError", () => {
    const ctx = createFakeHibernationContext();
    const s1 = createFakeHibernatingSocket();
    const s2 = createFakeHibernatingSocket();
    const s3 = createFakeHibernatingSocket();
    for (const s of [s1, s2, s3]) {
      ctx.acceptWebSocket(s.ws, ["do-sync-engine"]);
      s.ws.serializeAttachment({ topics: [{ name: "value", params: [] }] });
    }

    let value = 1;
    let queryRuns = 0;
    const engine = new SyncEngine({
      queries: {
        value: {
          tables: ["v"],
          run: () => {
            queryRuns += 1;
            return value;
          },
        },
      },
      mutations: {
        inc: {
          tables: ["v"],
          run: () => {
            value += 1;
          },
        },
      },
    });
    const hub = new WebSocketHub(ctx, engine);

    hub.webSocketMessage(
      s1.ws,
      JSON.stringify({ type: "unsubscribe", topic: { name: "value", params: [] } }),
    );
    expect(s1.getAttachment()).toEqual({ topics: [] });

    // Reserved codes 1005/1006 must call close() without arguments.
    hub.webSocketClose(s2.ws, 1005, "", false);
    expect(s2.closeCalls).toEqual([{ code: undefined, reason: undefined }]);
    expect(s2.getAttachment()).toEqual({ topics: [] });

    hub.webSocketError(s3.ws, new Error("boom"));
    expect(s3.getAttachment()).toEqual({ topics: [] });

    const runsAfterCleanup = queryRuns;
    engine.sync("inc", []);
    expect(queryRuns).toBe(runsAfterCleanup);
    hub[Symbol.dispose]();
  });

  it("rolls back cleanly on attachment overflow without leaving orphan subscriptions", () => {
    const ctx = createFakeHibernationContext();
    let rejectNext = false;
    const socket = createFakeHibernatingSocket({
      onSerialize: () => {
        if (rejectNext) throw new Error("attachment exceeds 16 KB");
      },
    });
    ctx.acceptWebSocket(socket.ws, ["do-sync-engine"]);
    socket.ws.serializeAttachment({ topics: [] });

    let otherRuns = 0;
    let value = 0;
    const engine = new SyncEngine({
      queries: {
        a: { tables: ["a"], run: () => value },
        b: {
          tables: ["b"],
          run: () => {
            otherRuns += 1;
            return value;
          },
        },
      },
      mutations: {
        touchB: {
          tables: ["b"],
          run: () => {
            value += 1;
          },
        },
      },
    });
    const hub = new WebSocketHub(ctx, engine);

    hub.webSocketMessage(
      socket.ws,
      JSON.stringify({ type: "subscribe", topic: { name: "a", params: [] } }),
    );
    rejectNext = true;
    hub.webSocketMessage(
      socket.ws,
      JSON.stringify({ type: "subscribe", topic: { name: "b", params: [] } }),
    );

    expect(otherRuns).toBe(0);
    expect(socket.getAttachment()).toEqual({ topics: [{ name: "a", params: [] }] });
    expect(socket.parseMessages().at(-1)).toMatchObject({
      type: "error",
      message: "attachment exceeds 16 KB",
    });

    engine.sync("touchB", []);
    expect(otherRuns).toBe(0);
    hub[Symbol.dispose]();
  });

  it("restores previous attachment when subscribe fails", () => {
    const ctx = createFakeHibernationContext();
    const socket = createFakeHibernatingSocket();
    ctx.acceptWebSocket(socket.ws, ["do-sync-engine"]);
    socket.ws.serializeAttachment({ topics: [] });

    let failB = false;
    let n = 0;
    const engine = new SyncEngine({
      queries: {
        a: { tables: ["a"], run: () => n },
        b: {
          tables: ["b"],
          run: () => {
            if (failB) throw new Error("b failed");
            return n;
          },
        },
      },
      mutations: {
        incA: {
          tables: ["a"],
          run: () => {
            n += 1;
          },
        },
      },
    });
    const hub = new WebSocketHub(ctx, engine);

    hub.webSocketMessage(
      socket.ws,
      JSON.stringify({ type: "subscribe", topic: { name: "a", params: [] } }),
    );
    failB = true;
    hub.webSocketMessage(
      socket.ws,
      JSON.stringify({ type: "subscribe", topic: { name: "b", params: [] } }),
    );

    expect(socket.getAttachment()).toEqual({ topics: [{ name: "a", params: [] }] });
    expect(socket.parseMessages().at(-1)).toMatchObject({
      type: "error",
      name: "QueryExecutionError",
    });

    engine.sync("incA", []);
    expect(socket.parseMessages().at(-1)).toEqual({
      type: "event",
      topic: { name: "a", params: [] },
      value: 1,
    });
    hub[Symbol.dispose]();
  });

  it("prunes removed queries on wake without failing sibling sockets", () => {
    const ctx = createFakeHibernationContext();
    const socket = createFakeHibernatingSocket();
    const healthy = createFakeHibernatingSocket();
    ctx.acceptWebSocket(socket.ws, ["do-sync-engine"]);
    ctx.acceptWebSocket(healthy.ws, ["do-sync-engine"]);
    socket.ws.serializeAttachment({
      topics: [
        { name: "removedQuery", params: [] },
        { name: "live", params: [] },
      ],
    });
    healthy.ws.serializeAttachment({ topics: [{ name: "live", params: [] }] });

    let n = 0;
    const engine = new SyncEngine({
      queries: { live: { tables: ["live"], run: () => n } },
      mutations: {
        inc: {
          tables: ["live"],
          run: () => {
            n += 1;
          },
        },
      },
    });
    const hub = new WebSocketHub(ctx, engine);

    expect(socket.getAttachment()).toEqual({ topics: [{ name: "live", params: [] }] });
    expect(socket.parseMessages()).toEqual([
      { type: "error", name: "UnknownQueryError", message: "Unknown query: removedQuery" },
    ]);
    expect(healthy.parseMessages()).toEqual([]);

    engine.sync("inc", []);
    expect(socket.parseMessages().at(-1)).toEqual({
      type: "event",
      topic: { name: "live", params: [] },
      value: 1,
    });
    expect(healthy.parseMessages()).toEqual([
      { type: "event", topic: { name: "live", params: [] }, value: 1 },
    ]);
    hub[Symbol.dispose]();
  });

  it("isolates sockets by tag across multiple hubs", () => {
    const ctx = createFakeHibernationContext();
    const alpha = createFakeHibernatingSocket();
    const beta = createFakeHibernatingSocket();
    ctx.acceptWebSocket(alpha.ws, ["alpha"]);
    ctx.acceptWebSocket(beta.ws, ["beta"]);
    alpha.ws.serializeAttachment({ topics: [{ name: "value", params: [] }] });
    beta.ws.serializeAttachment({ topics: [{ name: "value", params: [] }] });

    let a = 0;
    let b = 0;
    const engineA = new SyncEngine({
      queries: { value: { tables: ["v"], run: () => a } },
      mutations: { inc: { tables: ["v"], run: () => void (a += 1) } },
    });
    const engineB = new SyncEngine({
      queries: { value: { tables: ["v"], run: () => b } },
      mutations: { inc: { tables: ["v"], run: () => void (b += 10) } },
    });

    const hubA = new WebSocketHub(ctx, engineA, { tag: "alpha" });
    const hubB = new WebSocketHub(ctx, engineB, { tag: "beta" });

    engineA.sync("inc", []);
    engineB.sync("inc", []);
    expect(alpha.parseMessages()).toEqual([
      { type: "event", topic: { name: "value", params: [] }, value: 1 },
    ]);
    expect(beta.parseMessages()).toEqual([
      { type: "event", topic: { name: "value", params: [] }, value: 10 },
    ]);

    hubA[Symbol.dispose]();
    hubB[Symbol.dispose]();
  });

  it("self-cleans dead hibernating sockets without disrupting siblings", () => {
    const ctx = createFakeHibernationContext();
    let sends = 0;
    const dead = createFakeHibernatingSocket({
      onSend: () => {
        sends += 1;
        if (sends > 1) throw new Error("broken pipe");
      },
    });
    const healthy = createFakeHibernatingSocket();
    ctx.acceptWebSocket(dead.ws, ["do-sync-engine"]);
    ctx.acceptWebSocket(healthy.ws, ["do-sync-engine"]);
    dead.ws.serializeAttachment({ topics: [] });
    healthy.ws.serializeAttachment({ topics: [] });

    let n = 0;
    let queryRuns = 0;
    const engine = new SyncEngine({
      queries: {
        value: {
          tables: ["v"],
          run: () => {
            queryRuns += 1;
            return n;
          },
        },
      },
      mutations: {
        inc: {
          tables: ["v"],
          run: () => {
            n += 1;
          },
        },
      },
    });
    const hub = new WebSocketHub(ctx, engine);

    hub.webSocketMessage(
      dead.ws,
      JSON.stringify({ type: "subscribe", topic: { name: "value", params: [] } }),
    );
    hub.webSocketMessage(
      healthy.ws,
      JSON.stringify({ type: "subscribe", topic: { name: "value", params: [] } }),
    );

    engine.sync("inc", []);
    expect(healthy.parseMessages().at(-1)).toEqual({
      type: "event",
      topic: { name: "value", params: [] },
      value: 1,
    });
    expect(dead.getAttachment()).toEqual({ topics: [] });

    hub.webSocketClose(healthy.ws, 1000, "done", true);
    const runsAfterAllDead = queryRuns;
    engine.sync("inc", []);
    expect(queryRuns).toBe(runsAfterAllDead);
    hub[Symbol.dispose]();
  });
});
