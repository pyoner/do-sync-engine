import { exports } from "cloudflare:workers";
import { describe, expect, it } from "vite-plus/test";
import { SyncEngine, type Query } from "@do-sync-engine/core";
import { createWebSocketTransport, type ClientSocket } from "../src/client.ts";
import type { Codec } from "../src/protocol.ts";
import { SocketSession } from "../src/session.ts";
import type { FixtureMutations, FixtureQueries } from "./cloudflare-worker.ts";

const worker = exports as unknown as {
  default: { fetch(request: Request): Promise<Response> };
};

function createTrackedClient<Q extends FixtureQueries, M extends FixtureMutations>(
  socket: WebSocket,
) {
  const events: Array<{ topic: { name: string; params: readonly unknown[] }; value: unknown }> = [];
  const errors: Error[] = [];
  const waiters = new Set<() => void>();
  const notify = () => {
    for (const waiter of [...waiters]) waiter();
  };

  const transport = createWebSocketTransport<Q, M>({
    url: "ws://example.com",
    WebSocket: class {
      constructor() {
        return socket as unknown as ClientSocket;
      }
    } as unknown as new (url: string) => ClientSocket,
  });

  let openResolve!: () => void;
  const opened = new Promise<void>((resolve) => {
    openResolve = resolve;
  });

  const conn = transport.connect({
    onOpen: () => openResolve(),
    onEvent: (event) => {
      events.push(event);
      notify();
    },
    onError: (error) => {
      errors.push(error);
      notify();
    },
    onClose: () => {},
  });

  const waitFor = (predicate: () => boolean): Promise<void> => {
    if (predicate()) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const check = () => {
        if (!predicate()) return;
        waiters.delete(check);
        resolve();
      };
      waiters.add(check);
    });
  };

  return { conn, events, errors, opened, waitFor };
}

async function connect() {
  const response = await worker.default.fetch(
    new Request("https://example.com", { headers: { Upgrade: "websocket" } }),
  );
  const socket = response.webSocket!;
  socket.accept();
  const client = createTrackedClient<FixtureQueries, FixtureMutations>(socket);
  await client.opened;
  return { ...client, socket };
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

describe("Durable Object plain WebSocket transport", () => {
  it("rejects non-WebSocket requests", async () => {
    const response = await worker.default.fetch(new Request("https://example.com"));
    expect([response.status, await response.text()]).toEqual([
      400,
      "This endpoint only accepts WebSocket requests.",
    ]);
  });

  it("handles subscribe and mutation updates", async () => {
    const { conn, events, waitFor, socket } = await connect();
    try {
      const key = `sub-${crypto.randomUUID()}`;
      conn.subscribe({ name: "counter", params: [key] });
      await waitFor(() => events.some((e) => (e.value as { value: number }).value === 0));

      conn.sync("increment", [key, 2]);
      await waitFor(() => events.some((e) => (e.value as { value: number }).value === 2));
      expect(events).toHaveLength(2);
    } finally {
      conn[Symbol.dispose]();
      socket.close();
    }
  });

  it("isolates equivalent topic subscriptions across sockets", async () => {
    const first = await connect();
    const second = await connect();
    try {
      const key = `multi-${crypto.randomUUID()}`;
      first.conn.subscribe({ name: "counter", params: [key] });
      await first.waitFor(() => first.events.length === 1);

      second.conn.subscribe({ name: "counter", params: [key] });
      await second.waitFor(() => second.events.length === 1);

      first.conn.sync("increment", [key, 1]);
      await first.waitFor(() => first.events.length === 2);
      await second.waitFor(() => second.events.length === 2);
      expect(first.events[1]?.value).toEqual({ key, value: 1 });
      expect(second.events[1]?.value).toEqual({ key, value: 1 });
    } finally {
      first.conn[Symbol.dispose]();
      first.socket.close();
      second.conn[Symbol.dispose]();
      second.socket.close();
    }
  });

  it("unsubscribes using separately serialized equivalent topics and deduplicates", async () => {
    const client = await connect();
    try {
      const key1 = `unsub1-${crypto.randomUUID()}`;
      const key2 = `unsub2-${crypto.randomUUID()}`;
      client.conn.subscribe({ name: "counter", params: [key1] });
      client.conn.subscribe({ name: "counter", params: [key2] });
      await client.waitFor(() => client.events.length === 2);

      client.conn.unsubscribe({ name: "counter", params: [key1] });
      client.conn.sync("increment", [key1, 1]);
      client.conn.sync("increment", [key2, 5]);
      await client.waitFor(() =>
        client.events.some(
          (e) =>
            (e.value as { key: string; value: number }).key === key2 &&
            (e.value as { value: number }).value === 5,
        ),
      );
      expect(client.events.filter((e) => (e.value as { key: string }).key === key1)).toHaveLength(
        1,
      );
      expect(client.events.filter((e) => (e.value as { key: string }).key === key2)).toHaveLength(
        2,
      );

      client.conn.unsubscribe({ name: "counter", params: [key2] });
      client.conn.unsubscribe({ name: "counter", params: ["unknown"] });
    } finally {
      client.conn[Symbol.dispose]();
      client.socket.close();
    }
  });

  it("isolates connections and preserves active listeners after another closes", async () => {
    const first = await connect();
    const second = await connect();
    try {
      const key = `iso-${crypto.randomUUID()}`;
      first.conn.subscribe({ name: "counter", params: [key] });
      second.conn.subscribe({ name: "counter", params: [key] });
      await first.waitFor(() => first.events.length === 1);
      await second.waitFor(() => second.events.length === 1);

      first.conn.unsubscribe({ name: "counter", params: [key] });
      first.conn.sync("increment", [key, 4]);
      await second.waitFor(() => second.events.length === 2);
      expect(first.events).toHaveLength(1);

      first.conn[Symbol.dispose]();
      first.socket.close();
      second.conn.sync("increment", [key, 3]);
      await second.waitFor(() => second.events.length === 3);
      expect(second.events[2]?.value).toEqual({ key, value: 7 });
    } finally {
      second.conn[Symbol.dispose]();
      second.socket.close();
    }
  });

  it("preserves previous subscription on failed replace and disposes on close", async () => {
    type DirectQueries = { value: Query<[], number> };
    type DirectMutations = { bump: { tables: string[]; run(): void } };
    let shouldFail = false;
    let current = 0;
    let queryRuns = 0;
    const engine = new SyncEngine<DirectQueries, DirectMutations>({
      queries: {
        value: {
          tables: ["value"],
          run: () => {
            queryRuns += 1;
            if (shouldFail) throw new Error("query failed");
            return current;
          },
        },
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

    const pair = new WebSocketPair();
    pair[0].accept();
    pair[1].accept();
    const session = new SocketSession(engine, pair[1]);
    const client = createTrackedClient<
      DirectQueries & FixtureQueries,
      DirectMutations & FixtureMutations
    >(pair[0]);
    await client.opened;

    try {
      client.conn.subscribe({ name: "value", params: [] });
      await client.waitFor(() => client.events.length === 1);

      shouldFail = true;
      client.conn.subscribe({ name: "value", params: [] });
      await client.waitFor(() => client.errors.length === 1);
      expect(client.errors[0]?.name).toBe("QueryExecutionError");

      shouldFail = false;
      client.conn.sync("bump", []);
      await client.waitFor(() => client.events.length === 2);
      expect(client.events[1]?.value).toBe(1);

      session[Symbol.dispose]();
      const runsAfterDispose = queryRuns;
      engine.sync("bump", []);
      expect(queryRuns).toBe(runsAfterDispose);
    } finally {
      session[Symbol.dispose]();
      client.conn[Symbol.dispose]();
      pair[0].close();
      pair[1].close();
    }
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

    function createFakeSocket(sendImpl: (data: unknown) => void) {
      const listeners = new Map<string, Set<(event?: unknown) => void>>();
      return {
        send: sendImpl,
        addEventListener: (type: string, fn: (event?: unknown) => void) => {
          const set = listeners.get(type) ?? new Set();
          set.add(fn);
          listeners.set(type, set);
        },
        removeEventListener: (type: string, fn: (event?: unknown) => void) => {
          listeners.get(type)?.delete(fn);
        },
        emitMessage: (data: string) => {
          for (const fn of listeners.get("message") ?? []) fn({ data });
        },
      };
    }

    let deadSends = 0;
    const deadSocket = createFakeSocket(() => {
      deadSends += 1;
      if (deadSends > 1) throw new Error("socket closed");
    });
    const healthyMessages: string[] = [];
    const healthySocket = createFakeSocket((data) => healthyMessages.push(String(data)));

    const deadSession = new SocketSession(engine, deadSocket as never);
    const healthySession = new SocketSession(engine, healthySocket as never);

    deadSocket.emitMessage(
      JSON.stringify({ type: "subscribe", topic: { name: "value", params: [] } }),
    );
    healthySocket.emitMessage(
      JSON.stringify({ type: "subscribe", topic: { name: "value", params: [] } }),
    );
    expect(healthyMessages).toHaveLength(1);

    engine.sync("inc", []);
    expect(healthyMessages).toHaveLength(2);

    healthySession[Symbol.dispose]();
    const runsAfterHealthyDispose = queryRuns;
    engine.sync("inc", []);
    // Dead socket already unsubscribed itself when its send threw.
    expect(queryRuns).toBe(runsAfterHealthyDispose);
    deadSession[Symbol.dispose]();
  });

  it("sends error frames on unknown query, unknown mutation, and malformed JSON", async () => {
    const client = await connect();
    try {
      client.conn.subscribe({ name: "unknownQuery" as never, params: [] as never });
      await client.waitFor(() => client.errors.length === 1);
      expect(client.errors[0]?.name).toBe("UnknownQueryError");

      client.conn.sync("unknownMutation" as never, [] as never);
      await client.waitFor(() => client.errors.length === 2);
      expect(client.errors[1]?.name).toBe("UnknownMutationError");

      client.socket.send("{bad json");
      await client.waitFor(() => client.errors.length === 3);
      expect(client.errors[2]).toBeInstanceOf(Error);
    } finally {
      client.conn[Symbol.dispose]();
      client.socket.close();
    }
  });

  it("supports custom codecs preserving bigint and null vs undefined", async () => {
    const engine = new SyncEngine<FixtureQueries, FixtureMutations>({
      queries: {
        counter: { tables: ["c"], run: (key) => ({ key, value: 0 }) },
        echoParams: {
          tables: [],
          run: (count, optional) => ({ count, optional }),
        },
      },
      mutations: { increment: { tables: ["c"], run: () => {} } },
    });

    const pair = new WebSocketPair();
    pair[0].accept();
    pair[1].accept();
    const session = new SocketSession(engine, pair[1], { codec: taggedCodec });

    const events: Array<{ value: { count: bigint; optional: undefined | null } }> = [];
    const waiters = new Set<() => void>();
    const transport = createWebSocketTransport<FixtureQueries, FixtureMutations>({
      url: "ws://example.com",
      codec: taggedCodec,
      WebSocket: class {
        constructor() {
          return pair[0] as unknown as ClientSocket;
        }
      } as unknown as new (url: string) => ClientSocket,
    });

    let openResolve!: () => void;
    const opened = new Promise<void>((resolve) => {
      openResolve = resolve;
    });
    const conn = transport.connect({
      onOpen: () => openResolve(),
      onEvent: (event) => {
        events.push(event as { value: { count: bigint; optional: undefined | null } });
        for (const w of [...waiters]) w();
      },
      onError: () => {},
      onClose: () => {},
    });
    await opened;

    try {
      conn.subscribe({ name: "echoParams", params: [1n, undefined] });
      conn.subscribe({ name: "echoParams", params: [1n, null] });
      await new Promise<void>((resolve) => {
        const check = () => {
          if (events.length < 2) return;
          waiters.delete(check);
          resolve();
        };
        waiters.add(check);
        check();
      });

      expect(events.map((e) => e.value)).toEqual([
        { count: 1n, optional: undefined },
        { count: 1n, optional: null },
      ]);
    } finally {
      session[Symbol.dispose]();
      conn[Symbol.dispose]();
      pair[0].close();
      pair[1].close();
    }
  });

  it("enforces static compile-time type constraints on transport connections", () => {
    if (false as boolean) {
      const transport = createWebSocketTransport<FixtureQueries, FixtureMutations>({
        url: "ws://example.com",
      });
      const conn = transport.connect({
        onOpen: () => {},
        onEvent: () => {},
        onError: () => {},
        onClose: () => {},
      });

      conn.subscribe({ name: "counter", params: ["a"] });
      conn.unsubscribe({ name: "counter", params: ["a"] });
      conn.sync("increment", ["a", 1]);

      // @ts-expect-error — unknown query name
      conn.subscribe({ name: "missing", params: [] });
      // @ts-expect-error — wrong query param type
      conn.subscribe({ name: "counter", params: [123] });
      // @ts-expect-error — unknown mutation name
      conn.sync("missing", []);
      // @ts-expect-error — wrong mutation param type
      conn.sync("increment", ["a", "1"]);
    }
  });
});
