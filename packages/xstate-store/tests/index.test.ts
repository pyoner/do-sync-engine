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
import { createSyncStore } from "../src/index.ts";

type Filter = { active: boolean; meta: { page: number } };
type Queries = {
  count: Query<[], number>;
  other: Query<[], number>;
  filtered: Query<[Filter], string>;
};
type Mutations = {
  increment: Mutation<[], void>;
  fail: Mutation<[], void>;
  setLabel: Mutation<[string], void>;
};

type FakeSession<Q extends QueryRecord> = {
  handlers: SyncTransportHandlers<Q>;
  disposed: boolean;
};

function createMemoryTransport<Q extends QueryRecord, M extends MutationRecord>(
  engine: SyncEngine<Q, M>,
  options?: { deferOpen?: boolean },
): {
  transport: SyncTransport<Q, M>;
  sessions: Array<FakeSession<Q>>;
  openLatest: () => void;
  closeSession: (index: number, error: Error) => void;
} {
  const sessions: Array<FakeSession<Q>> = [];

  const transport: SyncTransport<Q, M> = {
    connect(handlers): SyncConnection<Q, M> {
      const session: FakeSession<Q> = { handlers, disposed: false };
      sessions.push(session);
      const active = new Map<string, Subscription>();

      if (!options?.deferOpen) {
        handlers.onOpen();
      }

      return {
        subscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>) {
          const key = topicKey(topic);
          const sub = engine.subscribe(topic, (event) => {
            handlers.onEvent(event as never);
          });
          const previous = active.get(key);
          active.set(key, sub);
          previous?.();
        },
        unsubscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>) {
          const key = topicKey(topic);
          const sub = active.get(key);
          if (sub === undefined) return;
          active.delete(key);
          sub();
        },
        sync<Name extends StringKey<M>>(mutation: Name, params: OpParams<M[Name]>) {
          engine.sync(mutation, params);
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
    closeSession: (index, error) => sessions[index]?.handlers.onClose(error),
  };
}

function createFixtureEngine() {
  let count = 0;
  let other = 10;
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
      other: { tables: ["other"], run: () => other },
      filtered: {
        tables: ["label"],
        run: (filter) => `${filter.active ? "on" : "off"}:${filter.meta.page}:${label}`,
      },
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
  return { engine, getCountRuns: () => countRuns, setOther: (next: number) => (other = next) };
}

const status = (client: { store: { getSnapshot: () => { context: { status: string } } } }) =>
  client.store.getSnapshot().context.status;

describe("createSyncStore", () => {
  it("walks idle -> connecting -> ready -> disconnected", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions, openLatest } = createMemoryTransport(engine, { deferOpen: true });
    using client = createSyncStore({ transport });
    const types: string[] = [];
    client.store.on("*", (event) => types.push(event.type));

    expect(status(client)).toBe("idle");
    expect(client.store.can.disconnect()).toBe(false);
    client.connect();
    expect(status(client)).toBe("connecting");
    expect(client.store.can.connect()).toBe(false);

    openLatest();
    expect(status(client)).toBe("ready");

    client.disconnect();
    expect(status(client)).toBe("disconnected");
    expect(sessions[0]?.disposed).toBe(true);
    expect(types).toEqual(["connecting", "opened", "disconnected"]);
  });

  it("only allows subscribe, unsubscribe and sync when ready", () => {
    const { engine } = createFixtureEngine();
    const { transport, openLatest, closeSession } = createMemoryTransport(engine, {
      deferOpen: true,
    });
    using client = createSyncStore({ transport });
    const countTopic = { name: "count", params: [] } as const;
    const can = () => [
      client.store.can.subscribe({ topic: countTopic, key: "count" }),
      client.store.can.unsubscribe({ topic: countTopic, key: "count" }),
      client.store.can.sync({ mutation: "increment", params: [] }),
    ];

    expect(can()).toEqual([false, false, false]);
    client.subscribe(countTopic);
    client.sync("increment", []);
    expect(client.store.getSnapshot().context).toMatchObject({ status: "idle", error: null });

    client.connect();
    expect(can()).toEqual([false, false, false]);
    openLatest();
    expect(can()).toEqual([true, true, true]);

    closeSession(0, new Error("dropped"));
    expect(can()).toEqual([false, false, false]);
  });

  it("subscribes, syncs live updates, rebinds keys, and matches structural topics", () => {
    const { engine } = createFixtureEngine();
    const { transport } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    const syncedEvents: Array<{ key: string; value: unknown }> = [];
    client.store.on("synced", ({ key, value }) => syncedEvents.push({ key, value }));

    client.connect();
    expect(status(client)).toBe("ready");

    client.subscribe({ name: "count", params: [] }, "slot");
    expect(client.store.getSnapshot().context.topics.slot).toBe(0);

    client.sync("increment", []);
    expect(client.store.getSnapshot().context.topics.slot).toBe(1);

    // Rebind "slot" from count to other; count updates must no longer overwrite "slot".
    client.subscribe({ name: "other", params: [] }, "slot");
    client.unsubscribe({ name: "count", params: [] }, "unused");
    expect(client.store.getSnapshot().context.topics.slot).toBe(10);
    client.sync("increment", []);
    expect(client.store.getSnapshot().context.topics.slot).toBe(10);

    // Equivalent params with different key order still match.
    client.subscribe(
      { name: "filtered", params: [{ active: true, meta: { page: 1 } }] },
      "filtered",
    );
    expect(client.store.getSnapshot().context.topics.filtered).toBe("on:1:initial");
    client.sync("setLabel", ["updated"]);
    expect(client.store.getSnapshot().context.topics.filtered).toBe("on:1:updated");

    client.unsubscribe(
      { name: "filtered", params: [{ meta: { page: 1 }, active: true }] },
      "filtered",
    );
    expect(client.store.getSnapshot().context.topics.filtered).toBeUndefined();
    expect(syncedEvents).toContainEqual({ key: "filtered", value: "on:1:updated" });
  });

  it("surfaces command errors as failed state while remaining ready", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions } = createMemoryTransport(engine);
    using client = createSyncStore({ transport });
    const failures: Error[] = [];
    client.store.on("failed", ({ error }) => failures.push(error));

    client.connect();
    client.sync("fail", []);
    expect(status(client)).toBe("ready");
    expect(failures).toHaveLength(1);
    expect(client.store.getSnapshot().context.error?.message).toBe(
      "Mutation execution failed: fail",
    );

    client.subscribe({ name: "missing" as never, params: [] as never }, "bad");
    expect(failures).toHaveLength(2);
    expect(client.store.getSnapshot().context.error?.message).toContain("Unknown query: missing");

    sessions[0]?.handlers.onError(new Error("wire error"));
    expect(failures.at(-1)?.message).toBe("wire error");
    expect(status(client)).toBe("ready");
  });

  it("fails the connection, clears topics, and ignores stale session callbacks", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions, openLatest, closeSession } = createMemoryTransport(engine, {
      deferOpen: true,
    });
    using client = createSyncStore({ transport });
    const errors: Error[] = [];
    client.store.on("closed", ({ error }) => errors.push(error));

    client.connect();
    client.disconnect();
    client.connect();

    // Stale callbacks from superseded session 0 must be ignored.
    sessions[0]?.handlers.onOpen();
    sessions[0]?.handlers.onError(new Error("stale error"));
    sessions[0]?.handlers.onEvent({ topic: { name: "count", params: [] }, value: 999 });
    closeSession(0, new Error("stale close"));
    expect(status(client)).toBe("connecting");
    expect(errors).toHaveLength(0);

    openLatest();
    client.subscribe({ name: "count", params: [] }, "count");
    expect(client.store.getSnapshot().context.topics.count).toBe(0);

    closeSession(1, new Error("transport failed"));
    expect(status(client)).toBe("disconnected");
    expect(errors[0]?.message).toBe("transport failed");
    expect(client.store.getSnapshot().context.error).toBe(errors[0]);
    expect(sessions[1]?.disposed).toBe(true);
    expect(client.store.getSnapshot().context.topics).toEqual({});
  });

  it("disposes failed session before a closed listener reconnects", () => {
    const { engine } = createFixtureEngine();
    const { transport, sessions, openLatest, closeSession } = createMemoryTransport(engine, {
      deferOpen: true,
    });
    using client = createSyncStore({ transport });
    client.store.on("closed", () => client.connect());

    client.connect();
    openLatest();
    closeSession(0, new Error("boom"));
    expect(sessions).toHaveLength(2);
    expect(sessions[0]?.disposed).toBe(true);
    expect(sessions[1]?.disposed).toBe(false);
    expect(status(client)).toBe("connecting");
  });

  it("disposal disconnects and cancels active engine subscriptions", () => {
    const { engine, getCountRuns } = createFixtureEngine();
    const { transport, sessions } = createMemoryTransport(engine);
    const client = createSyncStore({ transport });

    client.connect();
    client.subscribe({ name: "count", params: [] }, "count");
    expect(getCountRuns()).toBe(1);

    client[Symbol.dispose]();
    expect(sessions[0]?.disposed).toBe(true);
    expect(status(client)).toBe("disconnected");

    engine.sync("increment", []);
    expect(getCountRuns()).toBe(1);
  });
});
