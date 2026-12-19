import { describe, expect, it } from "vite-plus/test";
import { SyncEngine, type Mutation, type Query } from "@do-sync-engine/core";
import { createWebSocketTransport, type ClientSocket } from "../src/client.ts";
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
