import { env, exports } from "cloudflare:workers";
import { evictDurableObject } from "cloudflare:test";
import { Effect, Option } from "effect";
import { describe, expect, it } from "vite-plus/test";
import type { ClientMessage, ServerMessage, UpdateMessage } from "../src/protocol.ts";
import {
  fixtureProtocol,
  type FixtureMutations,
  type FixtureQueries,
} from "./cloudflare-worker.ts";

const worker = exports as unknown as {
  default: { fetch(request: Request): Promise<Response> };
};

type FixtureClientMessage = ClientMessage<FixtureQueries, FixtureMutations>;
type FixtureServerMessage = ServerMessage<FixtureQueries>;
type CounterUpdate = UpdateMessage<Pick<FixtureQueries, "counter">>;

const isCounterUpdate = (message: FixtureServerMessage): message is CounterUpdate =>
  message._tag === "Update" && message.topic.name === "counter";

async function connect(path = "/") {
  const response = await worker.default.fetch(
    new Request(`https://example.com${path}`, { headers: { Upgrade: "websocket" } }),
  );
  const socket = response.webSocket!;
  socket.accept();

  const received: FixtureServerMessage[] = [];
  const waiters = new Set<(message: FixtureServerMessage) => void>();
  let closed = false;

  socket.addEventListener("message", ({ data }) => {
    const message = Effect.runSync(fixtureProtocol.decodeServerMessage(String(data)));
    received.push(message);
    for (const waiter of [...waiters]) waiter(message);
  });
  socket.addEventListener("close", () => {
    closed = true;
  });

  const send = (message: FixtureClientMessage) => {
    socket.send(Effect.runSync(fixtureProtocol.encodeClientMessage(message)));
  };

  const sendRaw = (payload: Record<string, unknown>) => {
    socket.send(JSON.stringify(payload));
  };

  const waitFor = (
    predicate: (message: FixtureServerMessage) => boolean,
  ): Promise<FixtureServerMessage> => {
    const existing = received.find(predicate);
    if (existing !== undefined) return Promise.resolve(existing);
    return new Promise((resolve) => {
      const waiter = (message: FixtureServerMessage) => {
        if (!predicate(message)) return;
        waiters.delete(waiter);
        resolve(message);
      };
      waiters.add(waiter);
    });
  };

  return {
    socket,
    received,
    send,
    sendRaw,
    waitFor,
    isClosed: () => closed,
  };
}

describe("Durable Object WebSocket transport", () => {
  it("rejects non-WebSocket requests", async () => {
    const response = await worker.default.fetch(new Request("https://example.com"));
    expect([response.status, await response.text()]).toEqual([
      400,
      "This endpoint only accepts WebSocket requests.",
    ]);
  });

  it("keeps sockets open and delivers updates after hibernation", async () => {
    const stub = env.FIXTURE_SYNC_OBJECT.getByName("default");
    const subscriber = await connect();
    const caller = await connect();
    try {
      const key = `hib-${crypto.randomUUID()}`;
      subscriber.send({ _tag: "Subscribe", id: "s1", topic: { name: "counter", params: [key] } });
      await subscriber.waitFor((m) => m._tag === "Ack" && m.id === "s1");

      caller.send({ _tag: "Sync", id: "m1", mutation: "increment", params: [key, 3] });
      await caller.waitFor((m) => m._tag === "Ack" && m.id === "m1");
      await subscriber.waitFor((m) => isCounterUpdate(m) && m.value.value === 3);

      const updatesBefore = subscriber.received.filter(isCounterUpdate).length;
      await evictDurableObject(stub);

      // Mutation after hibernation wakes the DO, restores subscriber silently, and pushes on the same socket.
      caller.send({ _tag: "Sync", id: "m2", mutation: "increment", params: [key, 1] });
      await caller.waitFor((m) => m._tag === "Ack" && m.id === "m2");
      await subscriber.waitFor((m) => isCounterUpdate(m) && m.value.value === 4);

      expect(subscriber.isClosed()).toBe(false);
      expect(caller.isClosed()).toBe(false);
      const updatesAfter = subscriber.received.filter(isCounterUpdate);
      // Only one new update (value === 4): silent restore did not re-send value === 3.
      expect(updatesAfter).toHaveLength(updatesBefore + 1);
    } finally {
      subscriber.socket.close();
      caller.socket.close();
    }
  });

  it("handles subscribe, mutation updates, and optional Ack", async () => {
    const client = await connect();
    try {
      const key = `sub-${crypto.randomUUID()}`;
      // Without id: fire-and-forget (no Ack sent).
      client.send({ _tag: "Subscribe", topic: { name: "counter", params: [key] } });
      await client.waitFor((m) => isCounterUpdate(m) && m.value.value === 0);

      client.send({ _tag: "Sync", mutation: "increment", params: [key, 2] });
      await client.waitFor((m) => isCounterUpdate(m) && m.value.value === 2);
      expect(client.received.filter((m) => m._tag === "Ack")).toHaveLength(0);

      // With id: Ack sent after Update.
      client.send({ _tag: "Sync", id: "ack-1", mutation: "increment", params: [key, 5] });
      await client.waitFor((m) => m._tag === "Ack" && m.id === "ack-1");
      const updates = client.received.filter(isCounterUpdate);
      expect(updates.map((u) => u.value.value)).toEqual([0, 2, 7]);
    } finally {
      client.socket.close();
    }
  });

  it("isolates equivalent topic subscriptions across sockets", async () => {
    const first = await connect();
    const second = await connect();
    try {
      const key = `multi-${crypto.randomUUID()}`;
      first.send({ _tag: "Subscribe", id: "1", topic: { name: "counter", params: [key] } });
      await first.waitFor((m) => m._tag === "Ack" && m.id === "1");

      second.send({ _tag: "Subscribe", id: "2", topic: { name: "counter", params: [key] } });
      await second.waitFor((m) => m._tag === "Ack" && m.id === "2");

      first.send({ _tag: "Sync", id: "3", mutation: "increment", params: [key, 1] });
      await first.waitFor((m) => isCounterUpdate(m) && m.value.value === 1);
      await second.waitFor((m) => isCounterUpdate(m) && m.value.value === 1);
      expect(first.received.filter(isCounterUpdate)).toHaveLength(2);
      expect(second.received.filter(isCounterUpdate)).toHaveLength(2);
    } finally {
      first.socket.close();
      second.socket.close();
    }
  });

  it("unsubscribes and does not restore unsubscribed topics after hibernation", async () => {
    const stub = env.FIXTURE_SYNC_OBJECT.getByName("default");
    const client = await connect();
    try {
      const key1 = `unsub1-${crypto.randomUUID()}`;
      const key2 = `unsub2-${crypto.randomUUID()}`;
      const topic1 = { name: "counter" as const, params: [key1] as [string] };
      const topic2 = { name: "counter" as const, params: [key2] as [string] };

      client.send({ _tag: "Subscribe", id: "s1", topic: topic1 });
      client.send({ _tag: "Subscribe", id: "s2", topic: topic2 });
      await client.waitFor((m) => m._tag === "Ack" && m.id === "s2");

      client.send({ _tag: "Unsubscribe", id: "u1", topic: topic1 });
      await client.waitFor((m) => m._tag === "Ack" && m.id === "u1");

      await evictDurableObject(stub);

      client.send({ _tag: "Sync", id: "m1", mutation: "increment", params: [key1, 1] });
      client.send({ _tag: "Sync", id: "m2", mutation: "increment", params: [key2, 5] });
      await client.waitFor((m) => m._tag === "Ack" && m.id === "m2");

      const counterUpdates = client.received.filter(isCounterUpdate);
      const key1Updates = counterUpdates.filter((m) => m.value.key === key1);
      const key2Updates = counterUpdates.filter((m) => m.value.key === key2);
      // topic1 was unsubscribed before hibernation, so it only received its initial subscribe update.
      expect(key1Updates.map((m) => m.value.value)).toEqual([0]);
      // topic2 survived hibernation and received the updated value after increment.
      expect(key2Updates[key2Updates.length - 1]?.value.value).toBe(5);
    } finally {
      client.socket.close();
    }
  });

  it("isolates connections and preserves active listeners after another closes", async () => {
    const first = await connect();
    const second = await connect();
    try {
      const key = `iso-${crypto.randomUUID()}`;
      const topic = { name: "counter" as const, params: [key] as [string] };
      first.send({ _tag: "Subscribe", id: "s1", topic });
      second.send({ _tag: "Subscribe", id: "s2", topic });
      await first.waitFor((m) => m._tag === "Ack" && m.id === "s1");
      await second.waitFor((m) => m._tag === "Ack" && m.id === "s2");

      first.socket.close();

      second.send({ _tag: "Sync", id: "m1", mutation: "increment", params: [key, 4] });
      await second.waitFor((m) => isCounterUpdate(m) && m.value.value === 4);
      expect(second.received.filter(isCounterUpdate)).toHaveLength(2);
    } finally {
      second.socket.close();
    }
  });

  it("returns structured Error frames for unknown query, mutation, or invalid messages", async () => {
    const client = await connect();
    try {
      client.sendRaw({
        _tag: "Subscribe",
        id: "err-q",
        topic: { name: "unknownQuery", params: [] },
      });
      const subError = await client.waitFor((m) => m._tag === "Error" && m.id === "err-q");
      expect(subError).toMatchObject({
        _tag: "Error",
        id: "err-q",
        tag: "UnknownQueryError",
      });

      client.sendRaw({
        _tag: "Sync",
        id: "err-m",
        mutation: "unknownMutation",
        params: [],
      });
      const syncError = await client.waitFor((m) => m._tag === "Error" && m.id === "err-m");
      expect(syncError).toMatchObject({
        _tag: "Error",
        id: "err-m",
        tag: "UnknownMutationError",
      });

      client.sendRaw({
        _tag: "Subscribe",
        id: "err-params",
        topic: { name: "counter", params: [123] },
      });
      const paramsError = await client.waitFor((m) => m._tag === "Error" && m.id === "err-params");
      expect(paramsError).toMatchObject({
        _tag: "Error",
        id: "err-params",
        tag: "InvalidMessageError",
      });

      client.socket.send("{not valid json");
      const parseError = await client.waitFor(
        (m) => m._tag === "Error" && m.id === undefined && m.tag === "InvalidMessageError",
      );
      expect(parseError._tag).toBe("Error");

      client.sendRaw({ _tag: "Bogus", id: "err-schema" });
      const schemaError = await client.waitFor((m) => m._tag === "Error" && m.id === "err-schema");
      expect(schemaError).toMatchObject({
        _tag: "Error",
        id: "err-schema",
        tag: "InvalidMessageError",
      });
    } finally {
      client.socket.close();
    }
  });

  it("round-trips BigInt, Date, and Option via canonical JSON codecs including across hibernation", async () => {
    const stub = env.FIXTURE_SYNC_OBJECT.getByName("default");
    const client = await connect();
    try {
      const at = new Date("2026-01-02T03:04:05.000Z");
      client.send({
        _tag: "Subscribe",
        id: "s-some",
        topic: { name: "echoParams", params: [1n, at, Option.some("hello")] },
      });
      client.send({
        _tag: "Subscribe",
        id: "s-none",
        topic: { name: "echoParams", params: [2n, at, Option.none()] },
      });
      await client.waitFor((m) => m._tag === "Ack" && m.id === "s-none");

      const updates = client.received.filter(
        (m) => m._tag === "Update" && m.topic.name === "echoParams",
      );
      expect(updates).toEqual([
        {
          _tag: "Update",
          topic: { name: "echoParams", params: [1n, at, Option.some("hello")] },
          value: { count: 1n, at, note: Option.some("hello") },
        },
        {
          _tag: "Update",
          topic: { name: "echoParams", params: [2n, at, Option.none()] },
          value: { count: 2n, at, note: Option.none() },
        },
      ]);

      // Rich topic params survive DO hibernation attachment round-trip too.
      await evictDurableObject(stub);
      client.send({
        _tag: "Unsubscribe",
        id: "u-some",
        topic: { name: "echoParams", params: [1n, at, Option.some("hello")] },
      });
      await client.waitFor((m) => m._tag === "Ack" && m.id === "u-some");
    } finally {
      client.socket.close();
    }
  });

  it("enforces static compile-time protocol types", () => {
    if (false as boolean) {
      const validSub: FixtureClientMessage = {
        _tag: "Subscribe",
        topic: { name: "counter", params: ["a"] },
      };
      const validSync: FixtureClientMessage = {
        _tag: "Sync",
        id: "1",
        mutation: "increment",
        params: ["a", 1],
      };
      const badQuery: FixtureClientMessage = {
        _tag: "Subscribe",
        // @ts-expect-error - Unknown query name
        topic: { name: "nope", params: ["a"] },
      };
      const badParams: FixtureClientMessage = {
        _tag: "Subscribe",
        // @ts-expect-error - Wrong query param type
        topic: { name: "counter", params: [123] },
      };
      // @ts-expect-error - Unknown mutation name
      const badMutation: FixtureClientMessage = { _tag: "Sync", mutation: "nope", params: [] };
      void [validSub, validSync, badQuery, badParams, badMutation];
    }
  });
});
