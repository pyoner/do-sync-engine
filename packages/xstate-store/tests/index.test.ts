import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import type { Mutation, Query, Topics } from "@do-sync-engine/core";
import { createSyncStore } from "../src/index.ts";

type Queries = { count: Query<[], number>; other: Query<[], number> };
type Mutations = { increment: Mutation<[], void> };

function installFakeWebSocket() {
  class FakeWebSocket extends EventTarget {
    static CLOSING = 2;

    readyState = 1;
    closed = false;
    sent: string[] = [];

    constructor() {
      super();
      sockets.push(this);
    }

    send(message: string) {
      this.sent.push(message);
    }

    close() {
      this.closed = true;
      this.readyState = 3;
    }
  }
  const sockets: FakeWebSocket[] = [];
  vi.stubGlobal("WebSocket", FakeWebSocket);
  return sockets;
}

const countTopic: Topics<Queries> = { name: "count", params: [] };
const status = (client: { store: { getSnapshot: () => { context: { status: string } } } }) =>
  client.store.getSnapshot().context.status;

afterEach(() => vi.unstubAllGlobals());

describe("createSyncStore", () => {
  it("walks idle -> connecting -> ready -> disconnected", () => {
    const sockets = installFakeWebSocket();
    using client = createSyncStore<Queries, Mutations>({ url: "ws://localhost" });
    const types: string[] = [];
    client.store.on("*", (event) => types.push(event.type));

    expect(status(client)).toBe("idle");
    expect(client.store.can.disconnect()).toBe(false);
    client.connect();
    expect(status(client)).toBe("connecting");
    expect(client.store.can.connect()).toBe(false);

    sockets[0]?.dispatchEvent(new Event("open"));
    expect(status(client)).toBe("ready");
    expect(client.store.getSnapshot().context.transport).toBe(sockets[0]);

    client.disconnect();
    expect(status(client)).toBe("disconnected");
    expect(sockets[0]?.closed).toBe(true);
    expect(client.store.getSnapshot().context.transport).toBeNull();
    expect(types).toEqual(["connecting", "opened", "disconnected"]);
  });

  it("only allows subscribe, unsubscribe and sync when ready", () => {
    const sockets = installFakeWebSocket();
    using client = createSyncStore<Queries, Mutations>({ url: "ws://localhost" });
    const can = () => [
      client.store.can.subscribe({ topic: countTopic, key: "count" }),
      client.store.can.unsubscribe({ topic: countTopic, key: "count" }),
      client.store.can.sync({ mutation: "increment", params: [] }),
    ];

    expect(can()).toEqual([false, false, false]);
    expect(client.subscribe(countTopic)).toBeUndefined();
    expect(client.sync("increment", [])).toBeUndefined();
    expect(client.store.getSnapshot().context).toMatchObject({ status: "idle", error: null });

    client.connect();
    expect(can()).toEqual([false, false, false]);
    sockets[0]?.dispatchEvent(new Event("open"));
    expect(can()).toEqual([true, true, true]);

    sockets[0]?.dispatchEvent(new Event("error"));
    expect(can()).toEqual([false, false, false]);
  });

  it("fails the connection, clears topics, and ignores stale socket events", () => {
    const sockets = installFakeWebSocket();
    using client = createSyncStore<Queries, Mutations>({ url: "ws://localhost" });
    const errors: Error[] = [];
    client.store.on("closed", ({ error }) => errors.push(error));

    client.connect();
    client.disconnect();
    client.connect();
    sockets[0]?.dispatchEvent(new Event("error"));
    expect(status(client)).toBe("connecting");
    expect(errors).toHaveLength(0);

    sockets[1]?.dispatchEvent(new Event("error"));
    expect(status(client)).toBe("disconnected");
    expect(errors[0]?.message).toBe("WebSocket connection failed");
    expect(client.store.getSnapshot().context.error).toBe(errors[0]);
    expect(sockets[1]?.closed).toBe(true);
    expect(client.store.getSnapshot().context.topics).toEqual({});
  });

  it("closes the failed socket before a closed listener reconnects", () => {
    const sockets = installFakeWebSocket();
    using client = createSyncStore<Queries, Mutations>({ url: "ws://localhost" });
    client.store.on("closed", () => client.connect());

    client.connect();
    sockets[0]?.dispatchEvent(new Event("error"));
    expect(sockets).toHaveLength(2);
    expect(sockets[0]?.closed).toBe(true);
    expect(sockets[1]?.closed).toBe(false);
    expect(status(client)).toBe("connecting");
  });

  it("reconnects when the server reports a lost session", () => {
    const sockets = installFakeWebSocket();
    using client = createSyncStore<Queries, Mutations>({ url: "ws://localhost" });
    const types: string[] = [];
    client.store.on("*", (event) => types.push(event.type));
    const close = (code: number) => Object.assign(new Event("close"), { code });

    client.connect();
    sockets[0]?.dispatchEvent(new Event("open"));
    sockets[0]?.dispatchEvent(close(4000));
    expect(sockets).toHaveLength(2);
    expect(status(client)).toBe("connecting");
    expect(types).toEqual(["connecting", "opened", "closed", "connecting"]);

    sockets[1]?.dispatchEvent(new Event("open"));
    sockets[1]?.dispatchEvent(close(1000));
    expect(sockets).toHaveLength(2);
    expect(status(client)).toBe("disconnected");

    client.connect();
    client.disconnect();
    sockets[2]?.dispatchEvent(close(4000));
    expect(sockets).toHaveLength(3);
    expect(status(client)).toBe("disconnected");
  });

  it("resends only unanswered syncs after the server reports a lost session", async () => {
    const sockets = installFakeWebSocket();
    using client = createSyncStore<Queries, Mutations>({ url: "ws://localhost" });
    const close = (code: number) => Object.assign(new Event("close"), { code });
    const syncs = (index: number) =>
      sockets[index]?.sent.filter((message) => message.includes('"increment"')).length;

    client.connect();
    sockets[0]?.dispatchEvent(new Event("open"));
    client.sync("increment", []);
    client.sync("increment", []);
    expect(syncs(0)).toBe(2);
    // Answer the first sync; one macrotask drains the reply's promise chain.
    sockets[0]?.dispatchEvent(new MessageEvent("message", { data: '["resolve",1,null]' }));
    await new Promise((resolve) => setTimeout(resolve));

    sockets[0]?.dispatchEvent(close(4000));
    sockets[1]?.dispatchEvent(new Event("open"));
    expect(syncs(1)).toBe(1);

    // Other close codes give no guarantee the server skipped the sync.
    sockets[1]?.dispatchEvent(close(1000));
    client.connect();
    sockets[2]?.dispatchEvent(new Event("open"));
    expect(syncs(2)).toBe(0);

    // An explicit disconnect drops lost syncs.
    client.sync("increment", []);
    sockets[2]?.dispatchEvent(close(4000));
    client.disconnect();
    client.connect();
    sockets[4]?.dispatchEvent(new Event("open"));
    expect(syncs(4)).toBe(0);
  });

  it("disposal disconnects", () => {
    const sockets = installFakeWebSocket();
    const client = createSyncStore<Queries, Mutations>({ url: "ws://localhost" });
    client.connect();
    client[Symbol.dispose]();
    expect(sockets[0]?.closed).toBe(true);
    expect(status(client)).toBe("disconnected");
  });

  it("exposes query results as deeply readonly", () => {
    installFakeWebSocket();
    using client = createSyncStore<{ rows: Query<[], number[]> }, Mutations>({
      url: "ws://localhost",
    });
    const rows = client.store.getSnapshot().context.topics["rows"];
    // @ts-expect-error results are deeply readonly
    rows?.push(1);
    expect(rows).toBeUndefined();
  });
});
