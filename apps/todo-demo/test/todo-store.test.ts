import { env, exports } from "cloudflare:workers";
import { evictDurableObject } from "cloudflare:test";
import { Effect } from "effect";
import { describe, expect, it, vi } from "vite-plus/test";
import { createSyncStore } from "@do-sync-engine/xstate-store";
import type {
  ClientMessage,
  ServerMessage,
} from "@do-sync-engine/durable-object-websocket/protocol";
import type { Topics } from "@do-sync-engine/core";
import {
  todoProtocol,
  type TodoMutations,
  type TodoQueries,
  type TodoSummary,
} from "../src/todo-protocol.ts";

type StoreContext = {
  status: string;
  topics: Record<string, unknown>;
  error: Error | null;
};
type StoreView = {
  getSnapshot: () => { context: StoreContext };
  subscribe: (listener: (snapshot: { context: StoreContext }) => void) => {
    unsubscribe: () => void;
  };
};

function waitForContext(store: StoreView, predicate: (context: StoreContext) => boolean) {
  const context = store.getSnapshot().context;
  if (predicate(context)) return Promise.resolve(context);

  let unsubscribe = () => {};
  const promise = new Promise<StoreContext>((resolve, reject) => {
    const subscription = store.subscribe(({ context }) => {
      if (context.error !== null) reject(context.error);
      else if (predicate(context)) resolve(context);
    });
    unsubscribe = () => subscription.unsubscribe();
  });
  void promise.then(
    () => unsubscribe(),
    () => unsubscribe(),
  );
  return promise;
}

describe("TodoStore WebSocket transport", () => {
  it("subscribes allTodos, adds a unique todo, observes it, and cleans up", async () => {
    const response = await exports.default.fetch(
      new Request("https://example.com/api/todos", { headers: { Upgrade: "websocket" } }),
    );
    expect(response.status).toBe(101);
    const socket = response.webSocket!;
    socket.accept();

    const received: Array<ServerMessage<TodoQueries>> = [];
    const waiters = new Set<(message: ServerMessage<TodoQueries>) => void>();
    socket.addEventListener("message", ({ data }) => {
      const message = Effect.runSync(todoProtocol.decodeServerMessage(String(data)));
      received.push(message);
      for (const waiter of [...waiters]) waiter(message);
    });

    const send = (message: ClientMessage<TodoQueries, TodoMutations>) => {
      socket.send(Effect.runSync(todoProtocol.encodeClientMessage(message)));
    };
    const waitFor = (
      predicate: (message: ServerMessage<TodoQueries>) => boolean,
    ): Promise<ServerMessage<TodoQueries>> => {
      const existing = received.find(predicate);
      if (existing !== undefined) return Promise.resolve(existing);
      return new Promise((resolve) => {
        const waiter = (message: ServerMessage<TodoQueries>) => {
          if (!predicate(message)) return;
          waiters.delete(waiter);
          resolve(message);
        };
        waiters.add(waiter);
      });
    };

    try {
      const topic: Topics<TodoQueries> = { name: "allTodos", params: [] };
      send({ _tag: "Subscribe", id: "s1", topic });
      await waitFor((m) => m._tag === "Ack" && m.id === "s1");

      const uniqueTitle = `round-trip-${crypto.randomUUID()}`;
      send({ _tag: "Sync", id: "m1", mutation: "addTodo", params: [uniqueTitle] });
      await waitFor((m) => m._tag === "Ack" && m.id === "m1");

      const addedUpdate = await waitFor(
        (m) =>
          m._tag === "Update" &&
          m.topic.name === "allTodos" &&
          m.value.some((todo) => todo.title === uniqueTitle),
      );
      expect(addedUpdate._tag).toBe("Update");
      const added =
        addedUpdate._tag === "Update"
          ? addedUpdate.value.find((todo) => todo.title === uniqueTitle)
          : undefined;
      expect(added).toBeDefined();

      if (added !== undefined) {
        send({ _tag: "Sync", id: "m2", mutation: "deleteTodo", params: [added.id] });
        await waitFor((m) => m._tag === "Ack" && m.id === "m2");
        const updates = received.filter((m) => m._tag === "Update");
        expect(updates[updates.length - 1]?.value.some((todo) => todo.title === uniqueTitle)).toBe(
          false,
        );
      }

      send({ _tag: "Unsubscribe", id: "u1", topic });
      await waitFor((m) => m._tag === "Ack" && m.id === "u1");
    } finally {
      socket.close();
    }
  });

  it("connects through createSyncStore, subscribes, syncs, and unsubscribes", async () => {
    const response = await exports.default.fetch(
      new Request("https://example.com/api/todos", { headers: { Upgrade: "websocket" } }),
    );
    expect(response.status).toBe(101);
    const socket = response.webSocket!;
    socket.accept();
    class FakeWebSocket {
      static CLOSING = WebSocket.CLOSING;

      constructor() {
        queueMicrotask(() => socket.dispatchEvent(new Event("open")));
        return socket as unknown as FakeWebSocket;
      }
    }
    vi.stubGlobal("WebSocket", FakeWebSocket);
    const client = createSyncStore({
      url: "ws://example.com/api/todos",
      protocol: todoProtocol,
    });
    const allTopic: Topics<TodoQueries> = { name: "allTodos", params: [] };
    const incompleteTopic: Topics<TodoQueries> = { name: "incompleteTodos", params: [] };
    const completedTopic: Topics<TodoQueries> = { name: "completedTodos", params: [] };
    const resultsKey = "todos";
    const syncedEvents: Array<{ key: string; value: unknown }> = [];
    client.store.on("synced", (event) => syncedEvents.push(event));

    try {
      client.connect();
      await waitForContext(client.store, ({ status }) => status === "ready");
      client.subscribe(allTopic, resultsKey);
      const firstTitle = `store-${crypto.randomUUID()}`;
      expect(client.store.can.sync({ mutation: "addTodo", params: [firstTitle] })).toBe(true);
      client.sync("addTodo", [firstTitle]);
      const updatedAll = (
        await waitForContext(
          client.store,
          ({ topics }) =>
            Array.isArray(topics[resultsKey]) &&
            topics[resultsKey].some(
              (todo) =>
                typeof todo === "object" &&
                todo !== null &&
                "title" in todo &&
                todo.title === firstTitle,
            ),
        )
      ).topics[resultsKey] as TodoSummary[];
      expect(syncedEvents).toContainEqual({
        type: "synced",
        key: resultsKey,
        value: updatedAll,
      });
      const firstTodo = updatedAll.find((todo) => todo.title === firstTitle);
      expect(firstTodo).toBeDefined();
      if (firstTodo === undefined) throw new Error("Added todo was not returned");

      client.sync("toggleTodo", [firstTodo.id]);
      await waitForContext(
        client.store,
        ({ topics }) =>
          Array.isArray(topics[resultsKey]) &&
          topics[resultsKey].some(
            (todo) =>
              typeof todo === "object" &&
              todo !== null &&
              "id" in todo &&
              todo.id === firstTodo.id &&
              "completed" in todo &&
              todo.completed === 1,
          ),
      );

      client.subscribe(incompleteTopic, resultsKey);
      await waitForContext(
        client.store,
        ({ topics }) =>
          Array.isArray(topics[resultsKey]) &&
          !topics[resultsKey].some(
            (todo) =>
              typeof todo === "object" && todo !== null && "id" in todo && todo.id === firstTodo.id,
          ),
      );
      client.unsubscribe(allTopic);

      client.subscribe(completedTopic, resultsKey);
      await waitForContext(
        client.store,
        ({ topics }) =>
          Array.isArray(topics[resultsKey]) &&
          topics[resultsKey].some(
            (todo) =>
              typeof todo === "object" && todo !== null && "id" in todo && todo.id === firstTodo.id,
          ),
      );
      client.unsubscribe(incompleteTopic);

      client.sync("deleteTodo", [firstTodo.id]);
      await waitForContext(
        client.store,
        ({ topics }) =>
          Array.isArray(topics[resultsKey]) &&
          !topics[resultsKey].some(
            (todo) =>
              typeof todo === "object" && todo !== null && "id" in todo && todo.id === firstTodo.id,
          ),
      );
      client.unsubscribe(completedTopic);
      client.disconnect();
      expect(client.store.getSnapshot().context.status).toBe("disconnected");
      expect(client.store.can.sync({ mutation: "deleteTodo", params: [firstTodo.id] })).toBe(false);
    } finally {
      client[Symbol.dispose]();
      socket.close();
      vi.unstubAllGlobals();
    }
  });

  it("keeps the same WebSocket and receives updates after the Durable Object hibernates", async () => {
    const created: LiveWebSocket[] = [];
    class LiveWebSocket extends EventTarget {
      static CONNECTING = 0;
      static OPEN = 1;
      static CLOSING = 2;
      static CLOSED = 3;
      #socket: WebSocket | undefined;

      constructor() {
        super();
        created.push(this);
        void exports.default
          .fetch(
            new Request("https://example.com/api/todos", { headers: { Upgrade: "websocket" } }),
          )
          .then((response) => {
            const socket = response.webSocket!;
            socket.accept();
            this.#socket = socket;
            socket.addEventListener("message", ({ data }) =>
              this.dispatchEvent(new MessageEvent("message", { data })),
            );
            socket.addEventListener("close", ({ code, reason }) =>
              this.dispatchEvent(new CloseEvent("close", { code, reason })),
            );
            socket.addEventListener("error", () => this.dispatchEvent(new Event("error")));
            this.dispatchEvent(new Event("open"));
          });
      }

      get readyState() {
        return this.#socket?.readyState ?? LiveWebSocket.CONNECTING;
      }

      send(message: string) {
        this.#socket?.send(message);
      }

      close() {
        this.#socket?.close();
      }
    }
    vi.stubGlobal("WebSocket", LiveWebSocket);
    const client = createSyncStore({
      url: "ws://example.com/api/todos",
      protocol: todoProtocol,
    });
    const allTopic: Topics<TodoQueries> = { name: "allTodos", params: [] };
    const resultsKey = "todos";
    const title = `hibernate-${crypto.randomUUID()}`;
    const hasTitle = (topics: Record<string, unknown>) =>
      Array.isArray(topics[resultsKey]) &&
      topics[resultsKey].some((todo: TodoSummary) => todo.title === title);

    try {
      client.connect();
      await waitForContext(client.store, ({ status }) => status === "ready");
      client.subscribe(allTopic, resultsKey);
      await waitForContext(client.store, ({ topics }) => Array.isArray(topics[resultsKey]));

      const seen: Array<[string, boolean]> = [];
      const watch = client.store.subscribe(({ context }) =>
        seen.push([context.status, Array.isArray(context.topics[resultsKey])]),
      );
      await evictDurableObject(env.TODO_STORE.getByName("default"));
      // This sync wakes the object; the existing socket stays open and receives the update.
      client.sync("addTodo", [title]);
      const { topics } = await waitForContext(client.store, ({ topics }) => hasTitle(topics));
      watch.unsubscribe();

      expect(created).toHaveLength(1);
      expect(seen.length).toBeGreaterThan(0);
      expect(seen.every(([status, hasResults]) => status === "ready" && hasResults)).toBe(true);
      const added = (topics[resultsKey] as TodoSummary[]).filter((todo) => todo.title === title);
      expect(added).toHaveLength(1);

      client.sync("deleteTodo", [added[0]!.id]);
      await waitForContext(client.store, ({ topics }) => !hasTitle(topics));
    } finally {
      client[Symbol.dispose]();
      vi.unstubAllGlobals();
    }
  });
});
