import { describe, expect, it } from "vite-plus/test";
import { SyncEngine, topicKey } from "@do-sync-engine/core";
import type {
  Mutation,
  MutationRecord,
  OpParams,
  Query,
  QueryRecord,
  StringKey,
  Subscription,
  SyncConnection,
  SyncTransport,
  SyncTransportHandlers,
  Topic,
} from "@do-sync-engine/core";
import { createSyncStore, type SyncStore } from "../src/index.ts";

type Filter = { active: boolean; meta: { page: number } };
type Queries = {
  count: Query<[], number>;
  other: Query<[], number>;
  filtered: Query<[Filter], string>;
  value: Query<[], unknown>;
};
type Mutations = {
  increment: Mutation<[], void>;
  fail: Mutation<[], void>;
  setLabel: Mutation<[string], void>;
};

type WireOp = { readonly op: "subscribe" | "unsubscribe" | "sync"; readonly name: string };
type Session<Q extends QueryRecord> = {
  readonly handlers: SyncTransportHandlers<Q>;
  readonly wire: WireOp[];
  disposed: boolean;
};

/**
 * Transport backed by a real SyncEngine. Engine failures arrive through `onError`, as
 * they would over the wire. `reject` simulates a local rejection: the operation throws
 * before anything is sent.
 */
function createMemoryTransport<Q extends QueryRecord, M extends MutationRecord>(
  engine: SyncEngine<Q, M>,
  options?: { deferOpen?: boolean; reject?: (op: WireOp) => Error | undefined },
) {
  const sessions: Array<Session<Q>> = [];

  const transport: SyncTransport<Q, M> = {
    connect(handlers): SyncConnection<Q, M> {
      const session: Session<Q> = { handlers, wire: [], disposed: false };
      sessions.push(session);
      const active = new Map<string, Subscription>();
      const dispatch = (op: WireOp, run: () => void) => {
        if (session.disposed) return;
        const rejection = options?.reject?.(op);
        if (rejection !== undefined) throw rejection;
        session.wire.push(op);
        try {
          run();
        } catch (error) {
          handlers.onError(error as Error);
        }
      };

      if (!options?.deferOpen) handlers.onOpen();

      return {
        subscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>) {
          dispatch({ op: "subscribe", name: topic.name }, () => {
            const key = topicKey(topic);
            const sub = engine.subscribe(topic, (event) => {
              if (!session.disposed) handlers.onEvent(event as never);
            });
            const previous = active.get(key);
            active.set(key, sub);
            previous?.();
          });
        },
        unsubscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>) {
          dispatch({ op: "unsubscribe", name: topic.name }, () => {
            const key = topicKey(topic);
            active.get(key)?.();
            active.delete(key);
          });
        },
        sync<Name extends StringKey<M>>(mutation: Name, params: OpParams<M[Name]>) {
          dispatch({ op: "sync", name: mutation }, () => engine.sync(mutation, params));
        },
        [Symbol.dispose]() {
          if (session.disposed) return;
          session.disposed = true;
          for (const sub of active.values()) sub();
          active.clear();
        },
      };
    },
  };

  return {
    transport,
    sessions,
    openLatest: () => sessions.at(-1)?.handlers.onOpen(),
    closeSession: (index: number, error: Error) => sessions[index]?.handlers.onClose(error),
  };
}

/** Transport that only records operations. `script` runs inline inside `connect()`. */
function createManualTransport(script?: (handlers: SyncTransportHandlers<Queries>) => void) {
  const sessions: Array<Session<Queries>> = [];
  const transport: SyncTransport<Queries, Mutations> = {
    connect(handlers) {
      const session: Session<Queries> = { handlers, wire: [], disposed: false };
      sessions.push(session);
      script?.(handlers);
      const record = (op: WireOp) => {
        if (!session.disposed) session.wire.push(op);
      };
      return {
        subscribe: (topic) => record({ op: "subscribe", name: topic.name }),
        unsubscribe: (topic) => record({ op: "unsubscribe", name: topic.name }),
        sync: (mutation) => record({ op: "sync", name: mutation }),
        [Symbol.dispose]() {
          session.disposed = true;
        },
      };
    },
  };
  const emit = (name: "count" | "other", value: number) =>
    sessions.at(-1)?.handlers.onEvent({ topic: { name, params: [] }, value });
  return { transport, sessions, emit };
}

function createFixtureEngine(readValue: () => unknown = () => 0) {
  let count = 0;
  let label = "initial";
  let countRuns = 0;
  const engine = new SyncEngine<Queries, Mutations>({
    queries: {
      count: {
        tables: ["count"],
        run: () => {
          countRuns += 1;
          return count;
        },
      },
      other: { tables: ["other"], run: () => 10 },
      filtered: {
        tables: ["label"],
        run: (filter) => `${filter.active ? "on" : "off"}:${filter.meta.page}:${label}`,
      },
      value: { tables: ["value"], run: readValue },
    },
    mutations: {
      increment: {
        tables: ["count"],
        run: () => {
          count += 1;
        },
      },
      fail: {
        tables: ["count"],
        run: () => {
          throw new Error("mutation exploded");
        },
      },
      setLabel: {
        tables: ["label"],
        run: (next) => {
          label = next;
        },
      },
    },
  });
  return { engine, getCountRuns: () => countRuns };
}

const countTopic = { name: "count", params: [] } as const;
const otherTopic = { name: "other", params: [] } as const;
const missingTopic = { name: "missing" as never, params: [] as never };

const context = (client: SyncStore<Queries, Mutations>) => client.store.getSnapshot().context;
const wireOf = (session: Session<Queries> | undefined) =>
  session?.wire.map(({ op, name }) => `${op}:${name}`);

describe("createSyncStore lifecycle", () => {
  it("walks idle -> connecting -> ready -> disconnected", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions, openLatest } = createMemoryTransport(engine, { deferOpen: true });
    using client = createSyncStore({ transport });
    const types: string[] = [];
    client.store.on("*", (event) => types.push(event.type));

    expect(context(client).status).toBe("idle");
    expect(client.store.can.disconnect()).toBe(false);
    client.connect();
    expect(context(client).status).toBe("connecting");
    expect(client.store.can.connect()).toBe(false);

    openLatest();
    expect(context(client).status).toBe("ready");

    client.disconnect();
    expect(context(client).status).toBe("disconnected");
    expect(sessions[0]?.disposed).toBe(true);
    expect(types).toEqual(["connecting", "opened", "disconnected"]);
  });

  it("evaluates can.* probes without side effects", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    const probe = () => [
      client.store.can.connect(),
      client.store.can.disconnect(),
      client.store.can.subscribe({ topic: countTopic, key: "count" }),
      client.store.can.unsubscribe({ topic: countTopic, key: "count" }),
      client.store.can.sync({ mutation: "increment", params: [] }),
    ];

    expect(probe()).toEqual([true, false, true, true, false]);
    expect(probe()).toEqual([true, false, true, true, false]);
    client.connect();
    expect(wireOf(sessions[0])).toEqual([]);
    expect(context(client).topics).toEqual({});

    client.subscribe(countTopic, "count");
    expect(probe()).toEqual([false, true, true, true, true]);
    expect(wireOf(sessions[0])).toEqual(["subscribe:count"]);
    expect(context(client).topics).toEqual({ count: 0 });
  });

  it("restores a Topic that was subscribed before the connection opened", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions, openLatest } = createMemoryTransport(engine, { deferOpen: true });
    using client = createSyncStore({ transport });

    client.connect();
    client.subscribe(countTopic, "count");
    expect(wireOf(sessions[0])).toEqual([]);

    openLatest();
    expect(wireOf(sessions[0])).toEqual(["subscribe:count"]);
    expect(context(client).topics).toEqual({ count: 0 });
  });

  it("never runs or replays a Mutation outside ready", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions, openLatest } = createMemoryTransport(engine, { deferOpen: true });
    using client = createSyncStore({ transport });

    client.subscribe(countTopic, "count");
    client.sync("increment", []);
    client.connect();
    client.sync("increment", []);
    openLatest();
    expect(context(client).topics.count).toBe(0);

    client.disconnect();
    client.sync("increment", []);
    client.connect();
    openLatest();
    expect(context(client).topics.count).toBe(0);
    expect(sessions.flatMap((session) => wireOf(session))).not.toContain("sync:increment");
  });

  it("shows a restored inline Event exactly once after connect() returns", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    const synced: unknown[] = [];
    const failures: Error[] = [];
    client.store.on("synced", ({ key, value }) => synced.push([key, value]));
    client.store.on("failed", ({ error }) => failures.push(error));

    client.subscribe(countTopic, "count");
    client.subscribe(missingTopic, "missing");
    client.connect();

    expect(context(client).status).toBe("ready");
    expect(context(client).topics).toEqual({ count: 0 });
    expect(synced).toEqual([["count", 0]]);
    // The engine rejected the unknown query; the transport reported it through onError.
    expect(failures.map((error) => error.name)).toEqual(["UnknownQueryError"]);
    expect(wireOf(sessions[0])).toEqual(["subscribe:count", "subscribe:missing"]);
  });

  it("lets the first ready observer and opened listener write after the restore", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions, openLatest } = createMemoryTransport(engine, { deferOpen: true });
    using client = createSyncStore({ transport });
    let wroteOnReady = false;
    client.store.subscribe(({ context: { status } }) => {
      if (status !== "ready" || wroteOnReady) return;
      wroteOnReady = true;
      client.sync("increment", []);
    });
    client.store.on("opened", () => client.subscribe(countTopic, "second"));

    client.subscribe(countTopic, "count");
    client.connect();
    openLatest();

    expect(wireOf(sessions[0])).toEqual(["subscribe:count", "sync:increment"]);
    expect(context(client).topics).toEqual({ count: 1, second: 1 });
  });

  it("delivers callbacks from inside connect() in arrival order after the restore", () => {
    const failure = new TypeError("late report");
    const { transport, sessions } = createManualTransport((handlers) => {
      handlers.onOpen();
      handlers.onEvent({ topic: countTopic, value: 5 });
      handlers.onError(failure);
    });
    using client = createSyncStore({ transport });
    const types: string[] = [];
    client.store.on("*", (event) => types.push(event.type));

    client.subscribe(countTopic, "count");
    client.connect();

    expect(wireOf(sessions[0])).toEqual(["subscribe:count"]);
    expect(types).toEqual(["connecting", "opened", "synced", "failed"]);
    expect(context(client).topics).toEqual({ count: 5 });
    expect(context(client).error).toBe(failure);
  });

  it("drops an Event from inside connect() when its registration was replaced", () => {
    const { transport } = createManualTransport((handlers) => {
      handlers.onOpen();
      handlers.onEvent({ topic: countTopic, value: 5 });
    });
    using client = createSyncStore({ transport });
    client.store.on("opened", () => {
      client.unsubscribe(countTopic, "count");
      client.subscribe(countTopic, "count");
    });

    client.subscribe(countTopic, "count");
    client.connect();
    expect(context(client).topics).toEqual({});
  });

  it("delivers inline callbacks in arrival order after installing the connection", () => {
    const failure = new TypeError("late report");
    // Opens inline in connect(); the restore's subscribe delivers an Event and an error inline.
    const transport: SyncTransport<Queries, Mutations> = {
      connect(handlers) {
        handlers.onOpen();
        return {
          subscribe: (topic) => {
            handlers.onEvent({ topic: topic as never, value: 5 });
            handlers.onError(failure);
          },
          unsubscribe: () => {},
          sync: () => {},
          [Symbol.dispose]: () => {},
        };
      },
    };
    using client = createSyncStore({ transport });
    const types: string[] = [];
    client.store.on("*", (event) => types.push(event.type));

    client.subscribe(countTopic, "count");
    client.connect();

    expect(types).toEqual(["connecting", "opened", "synced", "failed"]);
    expect(context(client).topics).toEqual({ count: 5 });
    expect(context(client).error).toBe(failure);
  });

  it("does not publish ready when the close is already known", () => {
    for (const script of [
      (handlers: SyncTransportHandlers<Queries>) => {
        handlers.onClose(new Error("closed first"));
        handlers.onOpen();
      },
      (handlers: SyncTransportHandlers<Queries>) => {
        handlers.onOpen();
        handlers.onClose(new Error("closed second"));
      },
    ]) {
      const { transport, sessions } = createManualTransport(script);
      using client = createSyncStore({ transport });
      const types: string[] = [];
      client.store.on("*", (event) => types.push(event.type));
      client.subscribe(countTopic, "count");

      client.connect();
      expect(types).toEqual(["connecting", "closed"]);
      expect(context(client).status).toBe("disconnected");
      expect(sessions[0]?.disposed).toBe(true);
      expect(wireOf(sessions[0])).toEqual([]);
    }
  });

  it("reports closure when connect() throws after an inline open", () => {
    const transport: SyncTransport<Queries, Mutations> = {
      connect(handlers) {
        handlers.onOpen();
        throw new Error("dial failed");
      },
    };
    using client = createSyncStore({ transport });
    const types: string[] = [];
    client.store.on("*", (event) => types.push(event.type));

    client.connect();
    expect(types).toEqual(["connecting", "closed"]);
    expect(context(client)).toMatchObject({ status: "disconnected" });
    expect(context(client).error?.message).toBe("dial failed");
  });

  it("does not announce or write to a session that closed during the ready notification", () => {
    let syncCalls = 0;
    const transport: SyncTransport<Queries, Mutations> = {
      connect(handlers) {
        handlers.onOpen();
        return {
          subscribe: () => {},
          unsubscribe: () => {},
          sync: () => {
            syncCalls += 1;
            handlers.onClose(new Error("send failed"));
          },
          [Symbol.dispose]: () => {},
        };
      },
    };
    using client = createSyncStore({ transport });
    const types: string[] = [];
    client.store.on("*", (event) => types.push(event.type));
    client.store.subscribe(({ context: { status } }) => {
      if (status !== "ready") return;
      client.sync("increment", []);
      client.sync("increment", []);
    });

    client.connect();
    expect(syncCalls).toBe(1);
    expect(types).toEqual(["connecting", "closed"]);
    expect(context(client).status).toBe("disconnected");
  });

  it("keeps connecting and opening when connecting or ready listeners throw", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    const opened: string[] = [];
    client.store.on("opened", () => opened.push("opened"));
    let throwOn: string | undefined = "connecting";
    client.store.subscribe(({ context: { status } }) => {
      if (status !== throwOn) return;
      throwOn = undefined;
      throw new Error(`${status} listener failed`);
    });

    expect(() => client.connect()).toThrow("connecting listener failed");
    expect(sessions).toHaveLength(1);
    expect(context(client).status).toBe("ready");
    expect(opened).toEqual(["opened"]);

    client.disconnect();
    throwOn = "ready";
    expect(() => client.connect()).toThrow("ready listener failed");
    expect(context(client).status).toBe("ready");
    expect(opened).toEqual(["opened", "opened"]);
    expect(client.store.can.connect()).toBe(false);
  });

  it("exposes a read-only store view with only the public command probes", () => {
    const { engine } = createFixtureEngine();
    const { transport } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    const view = client.store as object;

    for (const hidden of ["trigger", "send", "with", "transition", "inspect"]) {
      expect(hidden in view).toBe(false);
    }
    expect(Object.keys(client.store.can).sort()).toEqual([
      "connect",
      "disconnect",
      "subscribe",
      "sync",
      "unsubscribe",
    ]);
    expect(Object.isFrozen(view)).toBe(true);

    // Selectors keep working on the view.
    const statuses: string[] = [];
    const selection = client.store.select((state) => state.status);
    selection.subscribe((status) => statuses.push(status));
    client.connect();
    expect(client.store.get().context.status).toBe("ready");
    expect(statuses).toContain("ready");
  });

  it("processes a queued close after an opened listener throws", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions, openLatest, closeSession } = createMemoryTransport(engine, {
      deferOpen: true,
    });
    using client = createSyncStore({ transport });
    client.store.on("opened", () => {
      closeSession(0, new Error("gone"));
      throw new Error("listener failed");
    });

    client.connect();
    expect(() => openLatest()).toThrow("listener failed");
    expect(context(client).status).toBe("disconnected");
    expect(context(client).error?.message).toBe("gone");
    expect(sessions[0]?.disposed).toBe(true);
  });

  it("ignores callbacks from a superseded session", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions, openLatest, closeSession } = createMemoryTransport(engine, {
      deferOpen: true,
    });
    using client = createSyncStore({ transport });
    const closed: Error[] = [];
    client.store.on("closed", ({ error }) => closed.push(error));

    client.connect();
    client.disconnect();
    client.connect();

    sessions[0]?.handlers.onOpen();
    sessions[0]?.handlers.onError(new Error("stale error"));
    sessions[0]?.handlers.onEvent({ topic: countTopic, value: 999 });
    closeSession(0, new Error("stale close"));
    expect(context(client)).toMatchObject({ status: "connecting", error: null });
    expect(closed).toHaveLength(0);

    openLatest();
    client.subscribe(countTopic, "count");
    expect(context(client).topics.count).toBe(0);

    closeSession(1, new Error("transport failed"));
    expect(context(client).status).toBe("disconnected");
    expect(closed[0]?.message).toBe("transport failed");
    expect(context(client).error).toBe(closed[0]);
    expect(sessions[1]?.disposed).toBe(true);
    expect(context(client).topics).toEqual({});
  });

  it("disconnects or reconnects safely from observers in every status", () => {
    const { engine } = createFixtureEngine();

    // Disconnect while listeners see `connecting`: the store must not dial.
    {
      const { transport, sessions } = createMemoryTransport(engine);
      using client = createSyncStore({ transport });
      client.store.subscribe(({ context: { status } }) => {
        if (status === "connecting") client.disconnect();
      });
      client.connect();
      expect(sessions).toHaveLength(0);
      expect(context(client).status).toBe("disconnected");
    }

    // Disconnect and reconnect while `connecting`: the store dials once.
    {
      const { transport, sessions } = createMemoryTransport(engine);
      using client = createSyncStore({ transport });
      let restarted = false;
      client.store.subscribe(({ context: { status } }) => {
        if (status !== "connecting" || restarted) return;
        restarted = true;
        client.disconnect();
        client.connect();
      });
      client.connect();
      expect(sessions).toHaveLength(1);
      expect(context(client).status).toBe("ready");
    }

    // Disconnect while listeners see `ready`: `opened` is not emitted.
    {
      const { transport, sessions } = createMemoryTransport(engine);
      using client = createSyncStore({ transport });
      const types: string[] = [];
      client.store.on("*", (event) => types.push(event.type));
      client.store.subscribe(({ context: { status } }) => {
        if (status === "ready") client.disconnect();
      });
      client.connect();
      expect(types).toEqual(["connecting", "disconnected"]);
      expect(sessions[0]?.disposed).toBe(true);
    }

    // Reconnect while listeners see `disconnected`: the old session is already released.
    {
      const { transport, sessions } = createMemoryTransport(engine);
      using client = createSyncStore({ transport });
      let reconnected = false;
      client.store.subscribe(({ context: { status } }) => {
        if (status !== "disconnected" || reconnected) return;
        reconnected = true;
        expect(sessions[0]?.disposed).toBe(true);
        client.connect();
      });
      client.subscribe(countTopic, "count");
      client.connect();
      client.disconnect();
      expect(sessions).toHaveLength(2);
      expect(sessions[1]?.disposed).toBe(false);
      expect(wireOf(sessions[1])).toEqual(["subscribe:count"]);
      expect(context(client)).toMatchObject({ status: "ready", topics: { count: 0 } });
    }

    // Reconnect from a `closed` listener.
    {
      const { transport, sessions, closeSession } = createMemoryTransport(engine, {
        deferOpen: true,
      });
      using client = createSyncStore({ transport });
      client.store.on("closed", () => client.connect());
      client.connect();
      closeSession(0, new Error("boom"));
      expect(sessions).toHaveLength(2);
      expect(sessions[0]?.disposed).toBe(true);
      expect(sessions[1]?.disposed).toBe(false);
      expect(context(client).status).toBe("connecting");
    }
  });

  it("disposes permanently from every status", () => {
    const { engine, getCountRuns } = createFixtureEngine();
    for (const setup of ["idle", "connecting", "ready", "disconnected"] as const) {
      const { transport, sessions, openLatest } = createMemoryTransport(engine, {
        deferOpen: true,
      });
      const client = createSyncStore({ transport });
      client.subscribe(countTopic, "count");
      if (setup !== "idle") client.connect();
      if (setup === "ready" || setup === "disconnected") openLatest();
      if (setup === "disconnected") client.disconnect();
      const runs = getCountRuns();

      client[Symbol.dispose]();
      expect(context(client)).toEqual({ status: "disconnected", error: null, topics: {} });
      expect(sessions.every((session) => session.disposed)).toBe(true);
      expect([
        client.store.can.connect(),
        client.store.can.disconnect(),
        client.store.can.subscribe({ topic: countTopic, key: "count" }),
        client.store.can.unsubscribe({ topic: countTopic, key: "count" }),
        client.store.can.sync({ mutation: "increment", params: [] }),
      ]).toEqual([false, false, false, false, false]);

      client.connect();
      client.subscribe(countTopic, "again");
      expect(sessions).toHaveLength(setup === "idle" ? 0 : 1);
      engine.sync("increment", []);
      expect(getCountRuns()).toBe(runs);
    }
  });
});

describe("createSyncStore Topic ownership", () => {
  it("shares one registration between keys and releases it after the final key", () => {
    const { engine, getCountRuns } = createFixtureEngine();
    const { transport, sessions } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    client.connect();

    client.subscribe(countTopic, "a");
    client.subscribe(countTopic, "b");
    expect(context(client).topics).toEqual({ a: 0, b: 0 });

    client.unsubscribe(countTopic, "a");
    client.sync("increment", []);
    expect(context(client).topics).toEqual({ b: 1 });

    client.unsubscribe(countTopic, "b");
    const runs = getCountRuns();
    engine.sync("increment", []);
    expect(getCountRuns()).toBe(runs);
    expect(wireOf(sessions[0])).toEqual(["subscribe:count", "sync:increment", "unsubscribe:count"]);
  });

  it("seeds a joining key from a populated sibling, also for falsy values", () => {
    for (const value of [0, false, "", null, undefined]) {
      const { engine } = createFixtureEngine(() => value);
      const { transport, sessions } = createMemoryTransport(engine);
      using client = createSyncStore({ transport });
      const synced: unknown[] = [];
      client.store.on("synced", (event) => synced.push([event.key, event.value]));
      client.connect();

      client.subscribe({ name: "value", params: [] }, "a");
      client.subscribe({ name: "value", params: [] }, "b");
      expect(Object.hasOwn(context(client).topics, "b")).toBe(true);
      expect(context(client).topics.b).toBe(value);
      expect(synced).toEqual([
        ["a", value],
        ["b", value],
      ]);
      expect(wireOf(sessions[0])).toEqual(["subscribe:value"]);
    }
  });

  it("fills every key of a pending Topic with one Event", () => {
    const { transport, sessions, emit } = createManualTransport((handlers) => handlers.onOpen());
    using client = createSyncStore({ transport });
    client.connect();

    client.subscribe(countTopic, "a");
    client.subscribe(countTopic, "a");
    client.subscribe(countTopic, "b");
    expect(context(client).topics).toEqual({});
    expect(wireOf(sessions[0])).toEqual(["subscribe:count"]);

    emit("count", 3);
    expect(context(client).topics).toEqual({ a: 3, b: 3 });
  });

  it("drops queued Events of a released registration when the Topic is registered again", () => {
    const { engine } = createFixtureEngine();
    const { transport, openLatest } = createMemoryTransport(engine, { deferOpen: true });
    using client = createSyncStore({ transport });
    const synced: unknown[] = [];
    client.store.on("synced", ({ key, value }) => synced.push([key, value]));
    client.store.on("opened", () => {
      // The restore queued the first Event (0). Release and register the Topic again.
      client.unsubscribe(countTopic, "c");
      engine.sync("increment", []);
      client.subscribe(countTopic, "c");
    });
    client.subscribe(countTopic, "c");

    client.connect();
    openLatest();
    expect(synced).toEqual([["c", 1]]);
    expect(context(client).topics).toEqual({ c: 1 });
  });

  it("clears the old value when a key moves to a pending Topic", () => {
    const { transport, sessions, emit } = createManualTransport((handlers) => handlers.onOpen());
    using client = createSyncStore({ transport });
    client.connect();

    client.subscribe(otherTopic, "b");
    emit("other", 10);
    client.subscribe(countTopic, "a");
    client.subscribe(countTopic, "b");
    expect(Object.hasOwn(context(client).topics, "b")).toBe(false);
    expect(wireOf(sessions[0])).toEqual([
      "subscribe:other",
      "subscribe:count",
      "unsubscribe:other",
    ]);

    emit("other", 11);
    emit("count", 4);
    expect(context(client).topics).toEqual({ a: 4, b: 4 });
  });

  it("releases a vacated Topic on rebind and ignores a stale unsubscribe", () => {
    const { engine, getCountRuns } = createFixtureEngine();
    const { transport, sessions } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    client.connect();

    client.subscribe(countTopic, "slot");
    client.subscribe(otherTopic, "slot");
    expect(context(client).topics).toEqual({ slot: 10 });
    expect(wireOf(sessions[0])).toEqual([
      "subscribe:count",
      "subscribe:other",
      "unsubscribe:count",
    ]);

    client.unsubscribe(countTopic, "slot");
    const runs = getCountRuns();
    engine.sync("increment", []);
    expect(getCountRuns()).toBe(runs);
    expect(context(client).topics).toEqual({ slot: 10 });

    // Structurally equal params in a different key order match the same Topic.
    client.subscribe({ name: "filtered", params: [{ active: true, meta: { page: 1 } }] }, "f");
    client.sync("setLabel", ["updated"]);
    expect(context(client).topics.f).toBe("on:1:updated");
    client.unsubscribe({ name: "filtered", params: [{ meta: { page: 1 }, active: true }] }, "f");
    expect(Object.hasOwn(context(client).topics, "f")).toBe(false);
  });

  it("keeps the old binding after a local rejection and leaves no phantom owner", () => {
    const { engine } = createFixtureEngine();
    const rejection = new TypeError("rejected before dispatch");
    let rejectOther = true;
    let rejected = 0;
    const { transport, sessions } = createMemoryTransport(engine, {
      reject: ({ op, name }) => {
        if (op !== "subscribe" || name !== "other" || !rejectOther) return undefined;
        rejected += 1;
        return rejection;
      },
    });
    using client = createSyncStore({ transport });
    client.connect();

    client.subscribe(countTopic, "b");
    client.subscribe(otherTopic, "b");
    expect(context(client).error).toBe(rejection);
    expect(context(client).topics).toEqual({ b: 0 });
    client.sync("increment", []);
    expect(context(client).topics).toEqual({ b: 1 });

    client.subscribe(otherTopic, "c");
    expect(rejected).toBe(2);
    rejectOther = false;
    client.subscribe(otherTopic, "c");
    expect(context(client).topics).toEqual({ b: 1, c: 10 });
    expect(wireOf(sessions[0])).toEqual(["subscribe:count", "sync:increment", "subscribe:other"]);
  });

  it("does not roll back a rebind when an unrelated error arrives later", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    client.connect();

    client.subscribe(countTopic, "b");
    client.subscribe(otherTopic, "b");
    sessions[0]?.handlers.onError(new Error("unrelated"));
    client.sync("increment", []);
    expect(context(client)).toMatchObject({ status: "ready", topics: { b: 10 } });
    expect(context(client).error?.message).toBe("unrelated");
  });

  it("applies offline edits and restores only the latest intent", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    client.connect();
    client.disconnect();

    client.subscribe(countTopic, "a");
    client.subscribe(otherTopic, "a");
    client.subscribe({ name: "filtered", params: [{ active: true, meta: { page: 1 } }] }, "f");
    client.unsubscribe({ name: "filtered", params: [{ active: true, meta: { page: 1 } }] }, "f");
    client.subscribe(missingTopic, "x");
    client.unsubscribe(missingTopic, "y");

    client.connect();
    expect(wireOf(sessions[1])).toEqual(["subscribe:other", "subscribe:missing"]);
    expect(context(client).topics).toEqual({ a: 10 });
  });

  it("reads a Topic once, so a getter cannot split its identity from the sent Topic", () => {
    const sentTopics: Topic[] = [];
    const transport: SyncTransport<Queries, Mutations> = {
      connect(handlers) {
        handlers.onOpen();
        return {
          subscribe: (topic) => {
            sentTopics.push(topic);
            handlers.onEvent({ topic: topic as never, value: "seen" });
          },
          unsubscribe: () => {},
          sync: () => {},
          [Symbol.dispose]: () => {},
        };
      },
    };
    using client = createSyncStore({ transport });
    let reads = 0;
    const filter: Filter = {
      active: true,
      meta: {
        get page() {
          reads += 1;
          return reads;
        },
      },
    };

    client.connect();
    client.subscribe({ name: "filtered", params: [filter] }, "f");
    expect(reads).toBe(1);
    expect(sentTopics).toEqual([
      { name: "filtered", params: [{ active: true, meta: { page: 1 } }] },
    ]);
    expect(context(client).topics).toEqual({ f: "seen" });
  });

  it("copies Proxy Topics, bounds typed-array params and reports invalid params as TypeError", () => {
    const sentTopics: Topic[] = [];
    const transport: SyncTransport<Queries, Mutations> = {
      connect(handlers) {
        handlers.onOpen();
        return {
          subscribe: (topic) => {
            sentTopics.push(topic);
            handlers.onEvent({ topic: topic as never, value: "seen" });
          },
          unsubscribe: () => {},
          sync: () => {},
          [Symbol.dispose]: () => {},
        };
      },
    };
    using client = createSyncStore({ transport });
    client.connect();

    const reactive = new Proxy({ active: true, meta: new Proxy({ page: 1 }, {}) }, {});
    client.subscribe({ name: "filtered", params: [reactive] }, "proxy");
    expect(context(client).topics).toEqual({ proxy: "seen" });
    expect(sentTopics[0]?.params).toEqual([{ active: true, meta: { page: 1 } }]);

    const view = new Uint8Array(1024).subarray(10, 14);
    client.subscribe({ name: "filtered", params: [view] } as never, "bytes");
    expect((sentTopics[1]!.params[0] as Uint8Array).buffer.byteLength).toBe(4);

    client.subscribe({ name: "filtered", params: [Symbol("s")] } as never, "bad");
    expect(context(client).error?.name).toBe("TypeError");
    expect(sentTopics).toHaveLength(2);
  });

  it("does not follow later changes to the caller's Topic object", () => {
    const { engine } = createFixtureEngine();
    const { transport } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    const filter: Filter = { active: true, meta: { page: 1 } };

    client.subscribe({ name: "filtered", params: [filter] }, "f");
    filter.meta.page = 2;
    client.connect();
    expect(context(client).topics).toEqual({ f: "on:1:initial" });
  });

  it("clears results while offline and restores after closed and after disconnect", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions, closeSession } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    client.subscribe(countTopic, "a");
    client.subscribe(countTopic, "b");

    client.connect();
    expect(context(client).topics).toEqual({ a: 0, b: 0 });
    closeSession(0, new Error("dropped"));
    expect(context(client)).toMatchObject({ status: "disconnected", topics: {} });

    client.connect();
    expect(wireOf(sessions[1])).toEqual(["subscribe:count"]);
    client.disconnect();
    expect(context(client).topics).toEqual({});

    // Another client changes the data while this store is disconnected.
    engine.sync("increment", []);
    client.connect();
    expect(wireOf(sessions[2])).toEqual(["subscribe:count"]);
    expect(context(client).topics).toEqual({ a: 1, b: 1 });
  });

  it("removes a locally rejected Topic during restore and keeps the others", () => {
    const { engine } = createFixtureEngine();
    let rejectOther = true;
    const { transport, sessions } = createMemoryTransport(engine, {
      reject: ({ op, name }) =>
        op === "subscribe" && name === "other" && rejectOther
          ? new TypeError("lossy topic")
          : undefined,
    });
    using client = createSyncStore({ transport });
    const failures: Error[] = [];
    client.store.on("failed", ({ error }) => failures.push(error));
    client.subscribe(countTopic, "a");
    client.subscribe(otherTopic, "b");

    client.connect();
    expect(failures.map(({ message }) => message)).toEqual(["lossy topic"]);
    expect(context(client)).toMatchObject({ status: "ready", topics: { a: 0 } });

    rejectOther = false;
    client.disconnect();
    client.connect();
    expect(wireOf(sessions[1])).toEqual(["subscribe:count"]);
  });

  it("ends the session when the final release cannot be sent", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions } = createMemoryTransport(engine, {
      reject: ({ op }) => (op === "unsubscribe" ? new Error("cannot send") : undefined),
    });
    using client = createSyncStore({ transport });
    client.connect();
    client.subscribe(countTopic, "a");

    client.unsubscribe(countTopic, "a");
    expect(context(client).status).toBe("disconnected");
    expect(context(client).error?.message).toBe("cannot send");
    expect(sessions[0]?.disposed).toBe(true);
  });

  it("keeps a result that a closed listener restores during a failed release", () => {
    const { engine } = createFixtureEngine();
    let rejectRelease = true;
    const { transport, sessions } = createMemoryTransport(engine, {
      reject: ({ op }) =>
        op === "unsubscribe" && rejectRelease ? new Error("cannot send") : undefined,
    });
    using client = createSyncStore({ transport });
    client.store.on("closed", () => {
      rejectRelease = false;
      client.connect();
      client.subscribe(countTopic, "a");
    });
    client.connect();
    client.subscribe(countTopic, "a");

    client.unsubscribe(countTopic, "a");
    expect(sessions[0]?.disposed).toBe(true);
    expect(wireOf(sessions[1])).toEqual(["subscribe:count"]);
    expect(context(client)).toMatchObject({ status: "ready", topics: { a: 0 } });
  });

  it("stores a result for the key __proto__ as an own property", () => {
    const { engine } = createFixtureEngine();
    const { transport } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    client.connect();

    client.subscribe(countTopic, "__proto__");
    const { topics } = context(client);
    expect(Object.hasOwn(topics, "__proto__")).toBe(true);
    expect(Object.getPrototypeOf(topics)).toBe(Object.prototype);
    client.sync("increment", []);
    expect(Object.getOwnPropertyDescriptor(context(client).topics, "__proto__")?.value).toBe(1);
  });

  it("reports command failures with their original errors and stays ready", () => {
    const { engine } = createFixtureEngine();
    const { transport } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    const failures: Error[] = [];
    client.store.on("failed", ({ error }) => failures.push(error));
    client.connect();

    client.sync("fail", []);
    expect(failures[0]?.name).toBe("MutationExecutionError");
    client.subscribe(missingTopic, "bad");
    expect(failures[1]?.name).toBe("UnknownQueryError");
    expect(context(client)).toMatchObject({ status: "ready", error: failures[1] });
  });
});
