import { env, exports } from "cloudflare:workers";
import { evictDurableObject, runInDurableObject } from "cloudflare:test";
import { describe, expect, it, vi } from "vite-plus/test";
import { createWebSocketTransport, type ClientSocket } from "../src/client.ts";
import type {
  ComposableSyncObject,
  FixtureMutations,
  FixtureQueries,
  FixtureSyncObject,
} from "./cloudflare-worker.ts";

const worker = exports as unknown as {
  default: { fetch(request: Request): Promise<Response> };
};
const { COMPOSABLE_SYNC_OBJECT, FIXTURE_SYNC_OBJECT } = env as {
  COMPOSABLE_SYNC_OBJECT: DurableObjectNamespace<ComposableSyncObject>;
  FIXTURE_SYNC_OBJECT: DurableObjectNamespace<FixtureSyncObject>;
};

function attachedKeys(stub: DurableObjectStub): Promise<unknown[]> {
  return runInDurableObject(stub, (_instance, state) =>
    state
      .getWebSockets("do-sync-engine")
      .flatMap(
        (ws) => (ws.deserializeAttachment() as { topics: Array<{ params: unknown[] }> }).topics,
      )
      .map((topic) => topic.params[0]),
  );
}

function createTrackedClient(socket: WebSocket) {
  const events: Array<{ topic: { name: string; params: readonly unknown[] }; value: unknown }> = [];
  const errors: Error[] = [];
  const closes: Error[] = [];
  const waiters = new Set<() => void>();
  const notify = () => {
    for (const waiter of [...waiters]) waiter();
  };

  const transport = createWebSocketTransport<FixtureQueries, FixtureMutations>({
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
    onClose: (error) => {
      closes.push(error);
      notify();
    },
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

  return { conn, events, errors, closes, opened, waitFor };
}

async function connect(path = "/") {
  const response = await worker.default.fetch(
    new Request(`https://example.com${path}`, { headers: { Upgrade: "websocket" } }),
  );
  const socket = response.webSocket!;
  socket.accept();
  const client = createTrackedClient(socket);
  await client.opened;
  return { ...client, socket };
}

describe("Durable Object WebSocket Hibernation transport", () => {
  it("rejects non-WebSocket requests", async () => {
    const response = await worker.default.fetch(new Request("https://example.com"));
    expect([response.status, await response.text()]).toEqual([
      400,
      "This endpoint only accepts WebSocket requests.",
    ]);
  });

  it("handles subscribe and mutation updates via DurableObjectWebSocket", async () => {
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

  it("composes WebSocketHub alongside HTTP routes and persists attachments", async () => {
    const health = await worker.default.fetch(new Request("https://example.com/composable/health"));
    expect([health.status, await health.text()]).toEqual([200, "ok"]);

    const { conn, events, waitFor, socket } = await connect("/composable/ws");
    const stub = COMPOSABLE_SYNC_OBJECT.getByName("default");
    try {
      const key = `comp-${crypto.randomUUID()}`;
      conn.subscribe({ name: "counter", params: [key] });
      await waitFor(() => events.some((e) => (e.value as { value: number }).value === 0));

      const subscribed = await runInDurableObject(stub, (_instance, state) => {
        const sockets = state.getWebSockets("do-sync-engine");
        return sockets.map((ws) => ws.deserializeAttachment() as { topics: unknown[] });
      });
      expect(
        subscribed.some((att) =>
          att.topics.some(
            (t) =>
              typeof t === "object" &&
              t !== null &&
              "name" in t &&
              t.name === "counter" &&
              "params" in t &&
              Array.isArray(t.params) &&
              t.params[0] === key,
          ),
        ),
      ).toBe(true);

      conn.sync("increment", [key, 3]);
      await waitFor(() => events.some((e) => (e.value as { value: number }).value === 3));
      expect(events).toHaveLength(2);

      conn.unsubscribe({ name: "counter", params: [key] });
      // Wait for a subsequent message round-trip so unsubscribe is processed before inspection.
      conn.sync("increment", [key, 1]);
      const unsubscribed = await runInDurableObject(stub, (_instance, state) => {
        return state
          .getWebSockets("do-sync-engine")
          .map((ws) => ws.deserializeAttachment() as { topics: unknown[] });
      });
      expect(
        unsubscribed.every(
          (att) =>
            !att.topics.some(
              (t) =>
                typeof t === "object" &&
                t !== null &&
                "params" in t &&
                Array.isArray(t.params) &&
                t.params[0] === key,
            ),
        ),
      ).toBe(true);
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

  it("removes topics when the client closes the socket", async () => {
    const { conn, events, waitFor, socket } = await connect();
    const stub = FIXTURE_SYNC_OBJECT.getByName("default");
    const key = `close-${crypto.randomUUID()}`;
    conn.subscribe({ name: "counter", params: [key] });
    await waitFor(() => events.length === 1);
    expect(await attachedKeys(stub)).toContain(key);

    socket.close(1000, "done");
    await vi.waitFor(async () => expect(await attachedKeys(stub)).not.toContain(key));
    conn[Symbol.dispose]();
  });

  it("closes the socket with 1011 when an Event cannot be encoded", async () => {
    const { conn, closes, waitFor, socket } = await connect();
    const closed = new Promise<number>((resolve) => {
      socket.addEventListener("close", (event) => resolve(event.code));
    });
    conn.subscribe({ name: "unencodable", params: [] });
    expect(await closed).toBe(1011);
    await waitFor(() => closes.length === 1);
  });

  it("restores Subscriptions silently after the Durable Object is evicted", async () => {
    const { conn, events, waitFor, socket } = await connect();
    try {
      const key = `wake-${crypto.randomUUID()}`;
      conn.subscribe({ name: "counter", params: [key] });
      await waitFor(() => events.length === 1);

      await evictDurableObject(FIXTURE_SYNC_OBJECT.getByName("default"));
      conn.sync("increment", [key, 2]);
      await waitFor(() => events.length === 2);
      expect(events.map((e) => e.value)).toEqual([
        { key, value: 0 },
        { key, value: 2 },
      ]);
    } finally {
      conn[Symbol.dispose]();
      socket.close();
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
});
