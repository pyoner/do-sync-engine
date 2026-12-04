import { Effect, Option, Schema } from "effect";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import {
  createProtocol,
  type ProtocolQueries,
} from "@do-sync-engine/durable-object-websocket/protocol";
import type { Topics } from "@do-sync-engine/core";
import { createSyncStore } from "../src/index.ts";

const testProtocol = createProtocol({
  queries: {
    count: { result: Schema.Number },
    other: { result: Schema.Number },
  },
  mutations: {
    increment: {},
  },
});

const richProtocol = createProtocol({
  queries: {
    event: {
      params: Schema.Tuple([Schema.BigInt, Schema.Date]),
      result: Schema.Struct({
        id: Schema.BigInt,
        at: Schema.Date,
        note: Schema.Option(Schema.String),
      }),
    },
  },
  mutations: {
    record: { params: Schema.Tuple([Schema.BigInt, Schema.Date]) },
  },
});

type Queries = ProtocolQueries<typeof testProtocol>;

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
const otherTopic: Topics<Queries> = { name: "other", params: [] };
const status = (client: { store: { getSnapshot: () => { context: { status: string } } } }) =>
  client.store.getSnapshot().context.status;

afterEach(() => vi.unstubAllGlobals());

describe("createSyncStore", () => {
  it("walks idle -> connecting -> ready -> disconnected", () => {
    const sockets = installFakeWebSocket();
    using client = createSyncStore({ url: "ws://localhost", protocol: testProtocol });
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
    using client = createSyncStore({ url: "ws://localhost", protocol: testProtocol });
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

  it("sends protocol messages and routes Update and Error frames", () => {
    const sockets = installFakeWebSocket();
    using client = createSyncStore({ url: "ws://localhost", protocol: testProtocol });
    const synced: Array<{ key: string; value: unknown }> = [];
    client.store.on("synced", ({ key, value }) => synced.push({ key, value }));

    client.connect();
    sockets[0]?.dispatchEvent(new Event("open"));
    client.subscribe(countTopic, "c");
    client.sync("increment", []);

    expect(sockets[0]?.sent.map((m) => JSON.parse(m))).toEqual([
      { _tag: "Subscribe", topic: countTopic },
      { _tag: "Sync", mutation: "increment", params: [] },
    ]);

    sockets[0]?.dispatchEvent(
      new MessageEvent("message", {
        data: JSON.stringify({ _tag: "Update", topic: countTopic, value: 42 }),
      }),
    );
    expect(client.store.getSnapshot().context.topics["c"]).toBe(42);
    expect(synced).toEqual([{ key: "c", value: 42 }]);

    // Unsubscribed topic updates are ignored.
    sockets[0]?.dispatchEvent(
      new MessageEvent("message", {
        data: JSON.stringify({ _tag: "Update", topic: otherTopic, value: 99 }),
      }),
    );
    expect(client.store.getSnapshot().context.topics["other"]).toBeUndefined();

    // Server error frame sets context.error without disconnecting.
    sockets[0]?.dispatchEvent(
      new MessageEvent("message", {
        data: JSON.stringify({ _tag: "Error", tag: "UnknownMutationError", message: "boom" }),
      }),
    );
    expect(status(client)).toBe("ready");
    expect(client.store.getSnapshot().context.error?.message).toBe("boom");

    // Malformed server payload fails decoding without disconnecting.
    sockets[0]?.dispatchEvent(
      new MessageEvent("message", {
        data: JSON.stringify({ _tag: "Update", topic: countTopic, value: "not-a-number" }),
      }),
    );
    expect(status(client)).toBe("ready");
    expect(client.store.getSnapshot().context.error).toBeInstanceOf(Error);

    client.unsubscribe(countTopic, "c");
    expect(client.store.getSnapshot().context.topics["c"]).toBeUndefined();
    expect(JSON.parse(sockets[0]!.sent[2]!)).toEqual({ _tag: "Unsubscribe", topic: countTopic });
  });

  it("encodes and decodes BigInt, Date, and Option via canonical JSON codecs", () => {
    const sockets = installFakeWebSocket();
    using client = createSyncStore({ url: "ws://localhost", protocol: richProtocol });
    const at = new Date("2026-01-02T03:04:05.000Z");

    client.connect();
    sockets[0]?.dispatchEvent(new Event("open"));
    client.subscribe({ name: "event", params: [42n, at] });
    client.sync("record", [7n, at]);

    expect(sockets[0]?.sent.map((m) => JSON.parse(m))).toEqual([
      { _tag: "Subscribe", topic: { name: "event", params: ["42", at.toISOString()] } },
      { _tag: "Sync", mutation: "record", params: ["7", at.toISOString()] },
    ]);

    const encodedUpdate = Effect.runSync(
      richProtocol.encodeServerMessage({
        _tag: "Update",
        topic: { name: "event", params: [42n, at] },
        value: { id: 42n, at, note: Option.some("ok") },
      }),
    );
    sockets[0]?.dispatchEvent(new MessageEvent("message", { data: encodedUpdate }));
    expect(client.store.getSnapshot().context.topics["event"]).toEqual({
      id: 42n,
      at,
      note: Option.some("ok"),
    });
  });

  it("fails the connection, clears topics, and ignores stale socket events", () => {
    const sockets = installFakeWebSocket();
    using client = createSyncStore({ url: "ws://localhost", protocol: testProtocol });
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
    using client = createSyncStore({ url: "ws://localhost", protocol: testProtocol });
    client.store.on("closed", () => client.connect());

    client.connect();
    sockets[0]?.dispatchEvent(new Event("error"));
    expect(sockets).toHaveLength(2);
    expect(sockets[0]?.closed).toBe(true);
    expect(sockets[1]?.closed).toBe(false);
    expect(status(client)).toBe("connecting");
  });

  it("disposal disconnects", () => {
    const sockets = installFakeWebSocket();
    const client = createSyncStore({ url: "ws://localhost", protocol: testProtocol });
    client.connect();
    client[Symbol.dispose]();
    expect(sockets[0]?.closed).toBe(true);
    expect(status(client)).toBe("disconnected");
  });

  it("exposes query results as deeply readonly", () => {
    installFakeWebSocket();
    const rowsProtocol = createProtocol({
      queries: { rows: { result: Schema.Array(Schema.Number) } },
      mutations: {},
    });
    using client = createSyncStore({ url: "ws://localhost", protocol: rowsProtocol });
    const rows = client.store.getSnapshot().context.topics["rows"];
    // @ts-expect-error results are deeply readonly
    rows?.push(1);
    expect(rows).toBeUndefined();
  });
});
