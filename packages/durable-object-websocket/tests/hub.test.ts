import { execFileSync } from "node:child_process";
import { describe, expect, it } from "vite-plus/test";
import {
  SyncEngine,
  type Mutation,
  type MutationRecord,
  type Query,
  type QueryRecord,
} from "@do-sync-engine/core";
import {
  createWebSocketTransport,
  type ClientSocket,
  type SocketMessageEvent,
} from "../src/client.ts";
import {
  jsonCodec,
  WebSocketHub,
  type Codec,
  type HibernatingSocket,
  type HibernationContext,
  type WebSocketHubOptions,
  type WireData,
} from "../src/hub.ts";

const TAG = "do-sync-engine";
const VALUE = { name: "value", params: [] } as const;

type HubPort = Pick<
  WebSocketHub,
  "accept" | "webSocketMessage" | "webSocketClose" | "webSocketError"
>;
type Listener = (event?: SocketMessageEvent) => void;

// Runs microtasks queued before this call, such as a scheduled onOpen or onClose.
const tick = () => Promise.resolve();

function createEvents() {
  const listeners = new Map<string, Set<Listener>>();
  return {
    add(type: string, fn: Listener) {
      const set = listeners.get(type) ?? new Set();
      set.add(fn);
      listeners.set(type, set);
    },
    remove(type: string, fn: Listener) {
      listeners.get(type)?.delete(fn);
    },
    emit(type: string, event?: SocketMessageEvent) {
      for (const fn of [...(listeners.get(type) ?? [])]) fn(event);
    },
  };
}

/** Fake Durable Object state: getWebSockets returns open sockets in acceptance order. */
function createContext() {
  let accepted: Array<{ ws: HibernatingSocket; tags: readonly string[] }> = [];
  return {
    acceptWebSocket(ws: HibernatingSocket, tags: string[] = []) {
      accepted.push({ ws, tags });
    },
    getWebSockets(tag?: string): readonly HibernatingSocket[] {
      return accepted
        .filter((entry) => tag === undefined || entry.tags.includes(tag))
        .map((entry) => entry.ws);
    },
    remove(ws: HibernatingSocket) {
      accepted = accepted.filter((entry) => entry.ws !== ws);
    },
  } satisfies HibernationContext & { remove(ws: HibernatingSocket): void };
}

type Context = ReturnType<typeof createContext>;

type SocketHooks = {
  serverSend?: (data: WireData) => void;
  serialize?: (value: unknown) => void;
  deserialize?: () => unknown;
};

/** A hibernating server socket bridged to a ClientSocket; client close/error reach the hub. */
function createSocket(ctx: Context, route: { hub: HubPort }, hooks: SocketHooks = {}) {
  const events = createEvents();
  let readyState = 1;
  let attachment: unknown = null;
  const received: string[] = [];
  const clientSent: string[] = [];
  const closeCalls: Array<{ code?: number; reason?: string }> = [];
  const shutDown = () => {
    readyState = 3;
    ctx.remove(server);
  };

  const server: HibernatingSocket = {
    send(data) {
      hooks.serverSend?.(data);
      if (readyState !== 1) throw new Error("WebSocket is closed");
      received.push(String(data));
      events.emit("message", { data });
    },
    close(code, reason) {
      closeCalls.push({ code, reason });
      if (readyState >= 2) return;
      shutDown();
      events.emit("close");
    },
    serializeAttachment(value) {
      hooks.serialize?.(value);
      attachment = structuredClone(value);
    },
    deserializeAttachment() {
      return hooks.deserialize ? hooks.deserialize() : structuredClone(attachment);
    },
  };

  const client: ClientSocket = {
    get readyState() {
      return readyState;
    },
    send(data) {
      if (readyState !== 1) throw new Error("WebSocket is closed");
      clientSent.push(String(data));
      route.hub.webSocketMessage(server, data);
    },
    close(code, reason) {
      if (readyState >= 2) return;
      shutDown();
      events.emit("close");
      route.hub.webSocketClose(server, code ?? 1005, reason ?? "", true);
    },
    addEventListener: events.add as ClientSocket["addEventListener"],
    removeEventListener: events.remove as ClientSocket["removeEventListener"],
  };

  return {
    server,
    client,
    received,
    clientSent,
    closeCalls,
    attachment: () => structuredClone(attachment),
    seed(value: unknown) {
      attachment = structuredClone(value);
    },
    frames: () => received.map((frame) => JSON.parse(frame) as unknown),
    fail(error: unknown) {
      shutDown();
      events.emit("error");
      route.hub.webSocketError(server, error);
    },
  };
}

type Socket = ReturnType<typeof createSocket>;

function createWorld() {
  const ctx = createContext();
  const route = {} as { hub: HubPort };
  return {
    ctx,
    start<Q extends QueryRecord, M extends MutationRecord>(
      engine: SyncEngine<Q, M>,
      options?: WebSocketHubOptions,
    ) {
      const hub = new WebSocketHub(ctx, engine, options);
      route.hub = hub;
      return hub;
    },
    open(hooks?: SocketHooks) {
      const socket = createSocket(ctx, route, hooks);
      route.hub.accept(socket.server);
      return socket;
    },
    /** A socket that an earlier hub instance accepted before hibernation. */
    hibernated(attachment: unknown, hooks?: SocketHooks, tag = TAG) {
      const socket = createSocket(ctx, route, hooks);
      ctx.acceptWebSocket(socket.server, [tag]);
      socket.seed(attachment);
      return socket;
    },
  };
}

function socketClass(socket: ClientSocket) {
  return class {
    constructor() {
      return socket;
    }
  } as unknown as new (url: string) => ClientSocket;
}

function connect<Q extends QueryRecord = QueryRecord, M extends MutationRecord = MutationRecord>(
  socket: ClientSocket,
  codec?: Codec,
) {
  const events: Array<{ topic: { name: string; params: readonly unknown[] }; value: unknown }> = [];
  const errors: Error[] = [];
  const closes: Error[] = [];
  let opens = 0;
  const conn = createWebSocketTransport<Q, M>({
    url: "ws://test",
    codec,
    WebSocket: socketClass(socket),
  }).connect({
    onOpen: () => {
      opens += 1;
    },
    onEvent: (event) => events.push(event),
    onError: (error) => errors.push(error),
    onClose: (error) => closes.push(error),
  });
  return {
    conn,
    events,
    errors,
    closes,
    opens: () => opens,
    values: () => events.map((e) => e.value),
  };
}

type CounterState = { value: number; runs: number; writes: unknown[] };

function createCounter(state: CounterState = { value: 0, runs: 0, writes: [] }) {
  const engine = new SyncEngine({
    queries: {
      value: {
        tables: ["v"],
        run: () => {
          state.runs += 1;
          return state.value;
        },
      },
      echo: { tables: ["v"], run: (...params: unknown[]) => params },
    },
    mutations: {
      set: {
        tables: ["v"],
        run: (next: number) => {
          state.value = next;
        },
      },
      write: {
        tables: ["v"],
        run: (value: unknown) => {
          state.writes.push(value);
        },
      },
    },
  });
  return { engine, state };
}

function frame(message: unknown): string {
  return JSON.stringify(message);
}

function encodeTagged(value: unknown): unknown {
  if (typeof value === "bigint") return { __t: "bigint", v: value.toString() };
  if (value === undefined) return { __t: "undefined" };
  if (Array.isArray(value)) return value.map(encodeTagged);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, encodeTagged(v)]));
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

function expectFailureClose(socket: Socket) {
  expect(socket.closeCalls).toEqual([{ code: 1011, reason: expect.any(String) }]);
}

describe("WebSocketHub with the client transport", () => {
  it("subscribes, delivers updates, unsubscribes, and stops Queries after the client closes", async () => {
    const { engine, state } = createCounter();
    const world = createWorld();
    world.start(engine);
    const socket = world.open();
    const c = connect(socket.client);
    await tick();
    expect(c.opens()).toBe(1);

    c.conn.subscribe(VALUE);
    c.conn.sync("set", [1]);
    expect(c.values()).toEqual([0, 1]);
    expect(socket.attachment()).toEqual({ topics: [VALUE] });

    c.conn.unsubscribe(VALUE);
    expect(socket.attachment()).toEqual({ topics: [] });
    const runsAfterUnsubscribe = state.runs;
    c.conn.sync("set", [2]);
    expect(state.runs).toBe(runsAfterUnsubscribe);

    c.conn.subscribe(VALUE);
    expect(c.values()).toEqual([0, 1, 2]);

    socket.client.close(1000, "done");
    expect(c.closes).toHaveLength(1);
    expect(socket.closeCalls).toEqual([{ code: 1000, reason: "done" }]);
    expect(socket.attachment()).toEqual({ topics: [] });
    const runsAfterClose = state.runs;
    engine.sync("set", [3]);
    expect(state.runs).toBe(runsAfterClose);
  });

  it("cleans up when the client reports a socket error", () => {
    const { engine, state } = createCounter();
    const world = createWorld();
    world.start(engine);
    const socket = world.open();
    const c = connect(socket.client);
    c.conn.subscribe(VALUE);

    socket.fail(new Error("network lost"));
    expect(c.closes).toHaveLength(1);
    expect(socket.attachment()).toEqual({ topics: [] });
    const runs = state.runs;
    engine.sync("set", [1]);
    expect(state.runs).toBe(runs);
  });

  it("keeps the previous Subscription when a replacement fails", () => {
    let fail = false;
    let current = 0;
    const engine = new SyncEngine({
      queries: {
        value: {
          tables: ["v"],
          run: () => {
            if (fail) throw new Error("query failed");
            return current;
          },
        },
        other: { tables: ["o"], run: () => 0 },
      },
      mutations: {
        bump: {
          tables: ["v"],
          run: () => {
            current += 1;
          },
        },
      },
    });
    const world = createWorld();
    world.start(engine);
    const socket = world.open();
    const c = connect(socket.client);

    c.conn.subscribe(VALUE);
    fail = true;
    c.conn.subscribe(VALUE);
    c.conn.subscribe({ name: "other", params: [] });
    c.conn.subscribe({ name: "value", params: [1] });
    expect(c.errors.map((e) => e.name)).toEqual(["QueryExecutionError", "QueryExecutionError"]);
    expect(socket.attachment()).toEqual({ topics: [VALUE, { name: "other", params: [] }] });

    fail = false;
    c.conn.sync("bump", []);
    expect(c.values()).toEqual([0, 0, 1]);
  });

  it("sends error frames for unknown names, malformed JSON, and invalid shapes", () => {
    const { engine } = createCounter();
    const world = createWorld();
    const hub = world.start(engine);
    const socket = world.open();
    const c = connect(socket.client);

    c.conn.subscribe({ name: "unknownQuery", params: [] });
    c.conn.sync("unknownMutation", []);
    hub.webSocketMessage(socket.server, "{bad json");
    hub.webSocketMessage(socket.server, frame({ type: "subscribe", topic: "nope" }));

    expect(c.errors.map((e) => e.name)).toEqual([
      "UnknownQueryError",
      "UnknownMutationError",
      "SyntaxError",
      "TypeError",
    ]);
    expect(c.closes).toEqual([]);
    expect(socket.closeCalls).toEqual([]);
  });

  it("supports custom codecs that preserve bigint and undefined versus null", () => {
    const engine = new SyncEngine({
      queries: {
        echoParams: {
          tables: [],
          run: (count: bigint, optional: undefined | null) => ({ count, optional }),
        },
      },
      mutations: {},
    });
    const world = createWorld();
    world.start(engine, { codec: taggedCodec });
    const socket = world.open();
    const c = connect<{ echoParams: Query<[bigint, undefined | null], unknown> }>(
      socket.client,
      taggedCodec,
    );

    c.conn.subscribe({ name: "echoParams", params: [1n, undefined] });
    c.conn.subscribe({ name: "echoParams", params: [1n, null] });
    expect(c.values()).toEqual([
      { count: 1n, optional: undefined },
      { count: 1n, optional: null },
    ]);
  });

  it("enforces compile-time types on transport connections", () => {
    type TestQueries = { value: Query<[], number> };
    type TestMutations = { bump: Mutation<[], void> };
    if (false as boolean) {
      const conn = createWebSocketTransport<TestQueries, TestMutations>({
        url: "ws://example.com",
      }).connect({ onOpen: () => {}, onEvent: () => {}, onError: () => {}, onClose: () => {} });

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

describe("WebSocketHub failure handling", () => {
  it("closes a socket whose first send fails during subscribe and runs no later Queries for it", () => {
    const { engine, state } = createCounter();
    const world = createWorld();
    world.start(engine);
    const socket = world.open({
      serverSend: () => {
        throw new Error("broken pipe");
      },
    });
    const c = connect(socket.client);

    c.conn.subscribe(VALUE);
    expectFailureClose(socket);
    expect(socket.attachment()).toEqual({ topics: [] });
    expect(c.closes).toHaveLength(1);

    const runs = state.runs;
    engine.sync("set", [1]);
    expect(state.runs).toBe(runs);
  });

  it("closes a socket with 1011 when an Event cannot be encoded", () => {
    const { engine, state } = createCounter();
    const failingCodec: Codec = {
      encode: (message) => {
        const event = message as { type: string; value?: unknown };
        if (event.type === "event" && event.value === 13) throw new Error("cannot encode 13");
        return jsonCodec.encode(message);
      },
      decode: jsonCodec.decode,
    };
    const world = createWorld();
    world.start(engine, { codec: failingCodec });
    const socket = world.open();
    const c = connect(socket.client);

    c.conn.subscribe(VALUE);
    c.conn.sync("set", [13]);
    expectFailureClose(socket);
    expect(socket.frames()).toEqual([{ type: "event", topic: VALUE, value: 0 }]);
    expect(c.closes).toHaveLength(1);
    expect(c.errors).toEqual([]);
    expect(socket.attachment()).toEqual({ topics: [] });

    const runs = state.runs;
    engine.sync("set", [14]);
    expect(state.runs).toBe(runs);
  });

  it("ignores frames and closes of sockets it does not own, and runs nothing", () => {
    const { engine, state } = createCounter();
    const world = createWorld();
    const hub = world.start(engine);
    const closed = world.open();
    closed.client.close(1000, "bye");
    const closeCallsAfterClose = closed.closeCalls.length;
    const stranger = createSocket(world.ctx, { hub });

    for (const socket of [closed, stranger]) {
      hub.webSocketMessage(socket.server, frame({ type: "subscribe", topic: VALUE }));
      hub.webSocketMessage(socket.server, frame({ type: "sync", mutation: "write", params: [1] }));
      hub.webSocketClose(socket.server, 1000, "again", true);
      hub.webSocketError(socket.server, new Error("late"));
    }
    expect(closed.closeCalls).toHaveLength(closeCallsAfterClose);
    expect(stranger.closeCalls).toEqual([]);
    expect(state.runs).toBe(0);
    expect(state.writes).toEqual([]);
  });

  it("does nothing when it accepts a socket again", () => {
    const { engine, state } = createCounter();
    const world = createWorld();
    const hub = world.start(engine);
    const socket = world.open();
    socket.client.send(frame({ type: "subscribe", topic: VALUE }));

    hub.accept(socket.server);
    expect(world.ctx.getWebSockets(TAG)).toHaveLength(1);
    expect(socket.attachment()).toEqual({ topics: [VALUE] });
    socket.client.close(1000, "bye");
    const runs = state.runs;
    engine.sync("set", [1]);
    expect(state.runs).toBe(runs);
  });

  it("closes owned sockets with 1001 and cancels their Subscriptions on dispose", () => {
    const { engine, state } = createCounter();
    const world = createWorld();
    const hub = world.start(engine);
    const socket = world.open();
    socket.client.send(frame({ type: "subscribe", topic: VALUE }));

    hub[Symbol.dispose]();
    expect(socket.closeCalls).toEqual([{ code: 1001, reason: expect.any(String) }]);
    expect(socket.client.readyState).toBe(3);
    const runs = state.runs;
    engine.sync("set", [1]);
    expect(state.runs).toBe(runs);
  });

  it("closes a socket whose initial attachment cannot be written", () => {
    const { engine, state } = createCounter();
    const world = createWorld();
    const hub = world.start(engine);
    const socket = createSocket(
      world.ctx,
      { hub },
      {
        serialize: () => {
          throw new Error("storage failed");
        },
      },
    );

    expect(() => hub.accept(socket.server)).toThrow("storage failed");
    expectFailureClose(socket);
    hub.webSocketMessage(socket.server, frame({ type: "sync", mutation: "write", params: [1] }));
    expect(state.writes).toEqual([]);
  });

  it("keeps old topics and Subscriptions when the attachment overflows", () => {
    const { engine, state } = createCounter();
    const world = createWorld();
    world.start(engine);
    const socket = world.open({
      serialize: (value) => {
        if ((value as { topics: unknown[] }).topics.length > 1) {
          throw new Error("attachment exceeds 16 KB");
        }
      },
    });
    const c = connect(socket.client);

    c.conn.subscribe(VALUE);
    c.conn.subscribe({ name: "echo", params: [1] });
    expect(c.errors.map((e) => e.message)).toEqual(["attachment exceeds 16 KB"]);
    expect(socket.attachment()).toEqual({ topics: [VALUE] });

    c.conn.sync("set", [1]);
    expect(c.values()).toEqual([0, 1]);
    expect(state.runs).toBe(2);
  });

  it("closes the socket when an unsubscribe cannot be persisted", () => {
    const { engine, state } = createCounter();
    let failWrites = false;
    const world = createWorld();
    world.start(engine);
    const socket = world.open({
      serialize: () => {
        if (failWrites) throw new Error("storage failed");
      },
    });
    const c = connect(socket.client);

    c.conn.subscribe(VALUE);
    failWrites = true;
    c.conn.unsubscribe(VALUE);
    expectFailureClose(socket);
    expect(c.closes).toHaveLength(1);

    const runs = state.runs;
    engine.sync("set", [1]);
    expect(state.runs).toBe(runs);
  });

  it("closes a failed socket without disrupting a sibling", () => {
    const { engine } = createCounter();
    let sends = 0;
    const world = createWorld();
    world.start(engine);
    const dead = world.open({
      serverSend: () => {
        sends += 1;
        if (sends > 1) throw new Error("broken pipe");
      },
    });
    const healthy = world.open();
    const deadClient = connect(dead.client);
    const healthyClient = connect(healthy.client);

    deadClient.conn.subscribe(VALUE);
    healthyClient.conn.subscribe(VALUE);
    healthyClient.conn.sync("set", [1]);

    expectFailureClose(dead);
    expect(deadClient.closes).toHaveLength(1);
    expect(healthyClient.values()).toEqual([0, 1]);
    healthyClient.conn.sync("set", [2]);
    expect(healthyClient.values()).toEqual([0, 1, 2]);
  });
});

describe("WebSocketHub wake from hibernation", () => {
  it("restores Subscriptions silently and handles later frames and reserved close codes", () => {
    const first = createCounter();
    const world = createWorld();
    world.start(first.engine);
    const socket = world.open();
    const c = connect(socket.client);
    c.conn.subscribe(VALUE);
    expect(c.values()).toEqual([0]);

    // Eviction: a new engine and hub restore from the same Durable Object state.
    const second = createCounter(first.state);
    world.start(second.engine);
    expect(c.values()).toEqual([0]);

    second.engine.sync("set", [0]);
    expect(c.values()).toEqual([0]);
    c.conn.sync("set", [5]);
    expect(c.values()).toEqual([0, 5]);

    c.conn.unsubscribe(VALUE);
    expect(socket.attachment()).toEqual({ topics: [] });

    // Reserved close codes (1005, 1006, 1015) must reach close() without arguments.
    socket.client.close();
    expect(socket.closeCalls).toEqual([{ code: undefined, reason: undefined }]);
  });

  it("prunes removed Queries and duplicate topics and persists the cleaned list", () => {
    const { engine } = createCounter();
    const world = createWorld();
    const socket = world.hibernated({
      topics: [
        { name: "removedQuery", params: [] },
        VALUE,
        { name: "value", params: [] },
        { name: 5, params: [] },
        { name: "echo", params: [1] },
      ],
    });
    const healthy = world.hibernated({ topics: [VALUE] });
    world.start(engine);

    expect(socket.attachment()).toEqual({ topics: [VALUE, { name: "echo", params: [1] }] });
    expect(socket.frames()).toEqual([
      { type: "error", name: "UnknownQueryError", message: "Unknown query: removedQuery" },
    ]);
    expect(healthy.frames()).toEqual([]);
    expect(healthy.attachment()).toEqual({ topics: [VALUE] });

    engine.sync("set", [1]);
    expect(socket.frames().slice(1)).toEqual([{ type: "event", topic: VALUE, value: 1 }]);
    expect(healthy.frames()).toEqual([{ type: "event", topic: VALUE, value: 1 }]);
  });

  it("reports a corrupt attachment, resets it, and keeps the socket usable", () => {
    const { engine } = createCounter();
    const world = createWorld();
    const throwing = world.hibernated(null, {
      deserialize: () => {
        throw new Error("corrupt attachment");
      },
    });
    const garbage = world.hibernated("garbage");
    world.start(engine);

    expect(throwing.frames()).toEqual([
      { type: "error", name: "Error", message: "corrupt attachment" },
    ]);
    expect(throwing.attachment()).toEqual({ topics: [] });
    expect(garbage.frames()).toEqual([]);
    expect(garbage.attachment()).toEqual({ topics: [] });

    const c = connect(throwing.client);
    c.conn.subscribe(VALUE);
    expect(c.values()).toEqual([0]);
    expect(throwing.attachment()).toEqual({ topics: [VALUE] });
  });

  it("restores a healthy socket after the first socket dies during wake", () => {
    const { engine, state } = createCounter();
    const world = createWorld();
    const dead = world.hibernated(
      { topics: [{ name: "removedQuery", params: [] }, VALUE] },
      {
        serverSend: () => {
          throw new Error("broken pipe");
        },
      },
    );
    const healthy = world.hibernated({ topics: [VALUE] });
    world.start(engine);

    expectFailureClose(dead);
    expect(dead.attachment()).toEqual({ topics: [] });
    expect(state.runs).toBe(1);

    engine.sync("set", [1]);
    expect(healthy.frames()).toEqual([{ type: "event", topic: VALUE, value: 1 }]);
    expect(healthy.attachment()).toEqual({ topics: [VALUE] });
  });

  it("isolates sockets by tag across hubs", () => {
    const a = createCounter();
    const b = createCounter();
    const world = createWorld();
    const alpha = world.hibernated({ topics: [VALUE] }, undefined, "alpha");
    const beta = world.hibernated({ topics: [VALUE] }, undefined, "beta");
    world.start(a.engine, { tag: "alpha" });
    world.start(b.engine, { tag: "beta" });

    a.engine.sync("set", [1]);
    b.engine.sync("set", [10]);
    expect(alpha.frames()).toEqual([{ type: "event", topic: VALUE, value: 1 }]);
    expect(beta.frames()).toEqual([{ type: "event", topic: VALUE, value: 10 }]);
  });

  it("routes every socket event to all hubs of one Durable Object, in either order", () => {
    for (const reversed of [false, true]) {
      const a = createCounter();
      const b = createCounter();
      const ctx = createContext();
      const hubA = new WebSocketHub(ctx, a.engine, { tag: "alpha" });
      const hubB = new WebSocketHub(ctx, b.engine, { tag: "beta" });
      const hubs = reversed ? [hubB, hubA] : [hubA, hubB];
      // A Durable Object that forwards each WebSocket event to every hub it hosts.
      const fanout: HubPort = {
        accept: () => {},
        webSocketMessage: (ws, message) => {
          for (const hub of hubs) hub.webSocketMessage(ws, message);
        },
        webSocketClose: (ws, code, reason, wasClean) => {
          for (const hub of hubs) hub.webSocketClose(ws, code, reason, wasClean);
        },
        webSocketError: (ws, error) => {
          for (const hub of hubs) hub.webSocketError(ws, error);
        },
      };
      const alpha = createSocket(ctx, { hub: fanout });
      const beta = createSocket(ctx, { hub: fanout });
      hubA.accept(alpha.server);
      hubB.accept(beta.server);

      for (const socket of [alpha, beta]) {
        socket.client.send(frame({ type: "subscribe", topic: VALUE }));
        socket.client.send(frame({ type: "sync", mutation: "set", params: [5] }));
      }
      expect([alpha.closeCalls, beta.closeCalls]).toEqual([[], []]);
      expect(alpha.frames()).toEqual([
        { type: "event", topic: VALUE, value: 0 },
        { type: "event", topic: VALUE, value: 5 },
      ]);
      expect(beta.frames()).toEqual(alpha.frames());

      // Closing alpha reaches both hubs; only its owner closes it, and beta keeps working.
      alpha.client.close(1000, "bye");
      expect(alpha.closeCalls).toEqual([{ code: 1000, reason: "bye" }]);
      b.engine.sync("set", [6]);
      expect(beta.frames().at(-1)).toEqual({ type: "event", topic: VALUE, value: 6 });
      expect(beta.closeCalls).toEqual([]);
    }
  });
});

describe("package entries in plain Node", () => {
  it("loads the ./hub and ./client sources without a bundler or Workers shims", () => {
    const source = (path: string) => new URL(path, import.meta.url).href;
    // A child Node process imports the files, so this tests real module loading.
    const script = `
      const hub = await import(${JSON.stringify(source("../src/hub.ts"))});
      const client = await import(${JSON.stringify(source("../src/client.ts"))});
      console.log(typeof hub.WebSocketHub, typeof client.createWebSocketTransport);
    `;
    const output = execFileSync(process.execPath, ["--input-type=module", "-e", script], {
      encoding: "utf8",
    });
    expect(output.trim()).toBe("function function");
  });
});

function createClientSocket(initialState = 1, send?: (data: WireData) => void) {
  const events = createEvents();
  let readyState = initialState;
  const sent: WireData[] = [];
  let closeCount = 0;
  const socket: ClientSocket = {
    get readyState() {
      return readyState;
    },
    send(data) {
      send?.(data);
      sent.push(data);
    },
    close() {
      closeCount += 1;
      readyState = 3;
    },
    addEventListener: events.add as ClientSocket["addEventListener"],
    removeEventListener: events.remove as ClientSocket["removeEventListener"],
  };
  return {
    socket,
    sent,
    emit: events.emit,
    closeCount: () => closeCount,
    setReadyState(state: number) {
      readyState = state;
    },
  };
}

const holes: unknown[] = [];
holes[1] = 1;
const cycle: Record<string, unknown> = {};
cycle.self = cycle;

const lossyParams: Array<[string, readonly unknown[]]> = [
  ["undefined", [undefined]],
  ["undefined property", [{ a: undefined }]],
  ["NaN", [Number.NaN]],
  ["Infinity", [Number.POSITIVE_INFINITY]],
  ["Date", [new Date(0)]],
  ["bigint", [1n]],
  ["array hole", holes],
  ["cycle", [cycle]],
  ["Map", [new Map()]],
  ["Set", [new Set()]],
  ["RegExp", [/a/]],
  ["Uint8Array", [new Uint8Array(1)]],
  ["symbol", [Symbol("s")]],
  ["function", [() => 1]],
  ["toJSON object", [{ toJSON: () => 1 }]],
];

describe("client transport", () => {
  it("sends null, -0, and repeated non-cyclic references with JSON", () => {
    const { engine } = createCounter();
    const world = createWorld();
    world.start(engine);
    const socket = world.open();
    const c = connect(socket.client);
    const shared = { a: 1 };

    c.conn.subscribe({ name: "echo", params: [null] });
    c.conn.subscribe({ name: "echo", params: [-0] });
    c.conn.subscribe({ name: "echo", params: [shared, [shared]] });
    expect(c.values()).toEqual([[null], [0], [{ a: 1 }, [{ a: 1 }]]]);
  });

  it.each(lossyParams)("throws TypeError before sending %s with JSON", (_label, params) => {
    const { engine, state } = createCounter();
    const world = createWorld();
    world.start(engine);
    const socket = world.open();
    const c = connect(socket.client);

    expect(() => c.conn.subscribe({ name: "echo", params })).toThrow(TypeError);
    expect(() => c.conn.unsubscribe({ name: "echo", params })).toThrow(TypeError);
    expect(() => c.conn.sync("write", params)).toThrow(TypeError);
    expect(socket.clientSent).toEqual([]);
    expect(state.writes).toEqual([]);
    expect(c.closes).toEqual([]);
  });

  it("throws TypeError before sending accessors, extra array keys, or symbol keys", () => {
    const { engine, state } = createCounter();
    const world = createWorld();
    world.start(engine);
    const socket = world.open();
    const c = connect(socket.client);

    let reads = 0;
    const flaky = {};
    Object.defineProperty(flaky, "value", {
      enumerable: true,
      get: () => (reads++ === 0 ? 1 : undefined),
    });
    const extra = Object.assign([1], { extra: 1 });
    const arrayGetter = [0];
    Object.defineProperty(arrayGetter, 0, { enumerable: true, get: () => (reads++, 1) });
    const toJsonGetter = {};
    Object.defineProperty(toJsonGetter, "toJSON", {
      enumerable: false,
      get: () => (reads++, () => 1),
    });
    const inheritedToJson = Object.create(
      Object.defineProperty({}, "toJSON", { get: () => (reads++, () => 1) }),
    ) as object;

    expect(() => c.conn.sync("write", [toJsonGetter])).toThrow(TypeError);
    expect(() => c.conn.sync("write", [inheritedToJson])).toThrow(TypeError);
    expect(() => c.conn.sync("write", [flaky])).toThrow(TypeError);
    expect(() => c.conn.subscribe({ name: "echo", params: extra })).toThrow(TypeError);
    expect(() => c.conn.subscribe({ name: "echo", params: [extra] })).toThrow(TypeError);
    expect(() => c.conn.sync("write", [{ [Symbol("s")]: 1 }])).toThrow(TypeError);
    expect(() => c.conn.sync("write", arrayGetter)).toThrow(TypeError);
    expect(reads).toBe(0);
    expect(socket.clientSent).toEqual([]);
    expect(state.writes).toEqual([]);
  });

  it("throws TypeError before sending a malformed sync call", () => {
    const { socket, sent } = createClientSocket();
    const { conn } = connect(socket);
    expect(() => conn.sync(1 as never, [] as never)).toThrow(TypeError);
    expect(() => conn.sync("m" as never, "not-an-array" as never)).toThrow(TypeError);
    expect(sent).toEqual([]);
  });

  it("throws TypeError before sending an invalid Topic", () => {
    const { socket, sent } = createClientSocket();
    const { conn } = connect(socket);
    expect(() => conn.subscribe({ name: 1, params: [] } as never)).toThrow(TypeError);
    expect(() => conn.unsubscribe(null as never)).toThrow(TypeError);
    expect(sent).toEqual([]);
  });

  it("throws local encode failures synchronously and stays usable", () => {
    let failure: unknown = new RangeError("cannot encode");
    const codec: Codec = {
      encode: (message) => {
        if ((message as { type: string }).type === "sync") throw failure;
        return jsonCodec.encode(message);
      },
      decode: jsonCodec.decode,
    };
    const { socket, sent } = createClientSocket();
    const c = connect(socket, codec);

    let thrown: unknown;
    try {
      c.conn.sync("write", [1]);
    } catch (error) {
      thrown = error;
    }
    expect(thrown).toBe(failure);

    failure = "plain string";
    expect(() => c.conn.sync("write", [1])).toThrow(
      expect.objectContaining({ message: "plain string", cause: "plain string" }),
    );
    expect(sent).toEqual([]);

    c.conn.subscribe({ name: "echo", params: [undefined] });
    expect(sent).toHaveLength(1);
    expect(c.closes).toEqual([]);
  });

  it("ends the session once when send throws and no native close event follows", async () => {
    const sendError = new Error("send failed");
    const fake = createClientSocket(1, () => {
      throw sendError;
    });
    const c = connect(fake.socket);
    await tick();

    expect(() => c.conn.sync("write", [1])).not.toThrow();
    expect(c.closes).toHaveLength(1);
    expect(c.closes[0]?.cause).toBe(sendError);
    expect(fake.closeCount()).toBe(1);

    fake.emit("close");
    fake.emit("error");
    expect(() => c.conn.subscribe({ name: "x", params: [undefined] })).not.toThrow();
    expect(() => c.conn.unsubscribe(null as never)).not.toThrow();
    expect(() => c.conn.sync("m", [Number.NaN])).not.toThrow();
    expect(c.closes).toHaveLength(1);
    expect(fake.sent).toEqual([]);
  });

  it("reports one close for a socket that is already closing or closed", async () => {
    for (const state of [2, 3]) {
      const fake = createClientSocket(state);
      const c = connect(fake.socket);
      expect(c.closes).toEqual([]);
      // Before the scheduled close: lossy and valid operations neither throw nor send.
      expect(() => c.conn.subscribe({ name: "x", params: [undefined] })).not.toThrow();
      expect(() => c.conn.sync("m", [Number.NaN])).not.toThrow();
      c.conn.subscribe({ name: "x", params: [] });
      c.conn.unsubscribe({ name: "x", params: [] });
      c.conn.sync("m", []);
      expect(fake.sent).toEqual([]);
      await tick();
      fake.emit("close");
      expect(c.closes).toHaveLength(1);
      expect(c.opens()).toBe(0);
      expect(() => c.conn.subscribe({ name: "x", params: [undefined] })).not.toThrow();
      expect(() => c.conn.sync("m", [Number.NaN])).not.toThrow();
      expect(fake.sent).toEqual([]);
    }
  });

  it("waits for the open event on a connecting socket", async () => {
    const fake = createClientSocket(0);
    const c = connect(fake.socket);
    await tick();
    expect(c.opens()).toBe(0);
    fake.setReadyState(1);
    fake.emit("open");
    fake.emit("open");
    expect(c.opens()).toBe(1);
  });

  it("suppresses scheduled callbacks after disposal", async () => {
    for (const state of [1, 3]) {
      const fake = createClientSocket(state);
      const c = connect(fake.socket);
      c.conn[Symbol.dispose]();
      await tick();
      expect([c.opens(), c.closes.length]).toEqual([0, 0]);
    }
  });

  it("reports remote error frames through onError and keeps the session open", () => {
    const fake = createClientSocket();
    const c = connect(fake.socket);
    fake.emit("message", {
      data: frame({ type: "error", name: "UnknownMutationError", message: "Unknown mutation: x" }),
    });
    expect(c.errors.map((e) => [e.name, e.message])).toEqual([
      ["UnknownMutationError", "Unknown mutation: x"],
    ]);
    expect(c.closes).toEqual([]);
  });
});
