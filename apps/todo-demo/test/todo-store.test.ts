import { env, exports } from "cloudflare:workers";
import { evictDurableObject } from "cloudflare:test";
import { newWebSocketRpcSession, RpcStub } from "capnweb";
import { describe, expect, it, vi } from "vite-plus/test";
import { createSyncStore } from "@do-sync-engine/xstate-store";
import type { Service } from "@do-sync-engine/durable-object-websocket";
import type { Topics } from "@do-sync-engine/core";
import type { TodoMutations, TodoQueries, TodoSummary } from "../src/todo-protocol.ts";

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
describe("TodoStore Capnweb WebSocket transport", () => {
  it("subscribes allTodos, adds a unique todo, observes it, and cleans up", async () => {
    const response = await exports.default.fetch(
      new Request("https://example.com/api/todos", { headers: { Upgrade: "websocket" } }),
    );
    expect(response.status).toBe(101);
    const socket = response.webSocket!;
    socket.accept();
    const client = newWebSocketRpcSession<Service<TodoQueries, TodoMutations>>(socket);

    try {
      const topic = await client.createTopic("allTodos", []);
      if (topic instanceof Error) throw topic;

      const events: Array<{ value: TodoSummary[] }> = [];
      const waiters = new Set<() => void>();
      const listener = (event: { value: TodoSummary[] }) => {
        events.push(event);
        for (const waiter of [...waiters]) waiter();
      };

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

      const listenerStub = new RpcStub(listener);
      let subscribeResult: void | Error;
      try {
        subscribeResult = await client.subscribe(topic as never, listenerStub as never);
      } finally {
        listenerStub[Symbol.dispose]();
      }
      if (subscribeResult instanceof Error) throw subscribeResult;
      expect(subscribeResult).toBeUndefined();

      await waitFor(() => events.length >= 1);
      const uniqueTitle = `round-trip-${crypto.randomUUID()}`;
      const syncResult = await client.sync("addTodo", [uniqueTitle]);
      expect(syncResult).toBeUndefined();

      await waitFor(() => events.some((e) => e.value.some((todo) => todo.title === uniqueTitle)));

      const added = events.flatMap((e) => e.value).find((todo) => todo.title === uniqueTitle);
      expect(added).toBeDefined();

      if (added !== undefined) {
        await client.sync("deleteTodo", [added.id]);
        await waitFor(
          () =>
            events.length > 0 &&
            !events[events.length - 1]!.value.some((todo) => todo.title === uniqueTitle),
        );
      }

      const unsubResult = await client.unsubscribe(topic);
      expect(unsubResult).toBeUndefined();
    } finally {
      client[Symbol.dispose]();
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
    const client = createSyncStore<TodoQueries, TodoMutations>({
      url: "ws://example.com/api/todos",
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

  it("keeps results and resubscribes after the Durable Object hibernates", async () => {
    // Each construction opens a real socket to the Worker, so the store can reconnect.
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
    const client = createSyncStore<TodoQueries, TodoMutations>({
      url: "ws://example.com/api/todos",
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
      // This sync wakes the object, which closes the old socket with 4000.
      client.sync("addTodo", [title]);
      const { topics } = await waitForContext(client.store, ({ topics }) => hasTitle(topics));
      watch.unsubscribe();

      expect(created).toHaveLength(2);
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
