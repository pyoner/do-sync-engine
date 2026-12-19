import { exports } from "cloudflare:workers";
import { describe, expect, it } from "vite-plus/test";
import {
  createWebSocketTransport,
  type ClientSocket,
} from "@do-sync-engine/durable-object-websocket/client";
import { createSyncStore } from "@do-sync-engine/xstate-store";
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

function socketAdapter(socket: WebSocket): new (url: string) => ClientSocket {
  return class {
    constructor() {
      return socket as unknown as ClientSocket;
    }
  } as unknown as new (url: string) => ClientSocket;
}

describe("TodoStore plain WebSocket transport", () => {
  it("subscribes allTodos, adds a unique todo, observes it, and cleans up", async () => {
    const response = await exports.default.fetch(
      new Request("https://example.com/api/todos", { headers: { Upgrade: "websocket" } }),
    );
    expect(response.status).toBe(101);
    const socket = response.webSocket!;
    socket.accept();

    const transport = createWebSocketTransport<TodoQueries, TodoMutations>({
      url: "ws://example.com/api/todos",
      WebSocket: socketAdapter(socket),
    });

    const events: Array<{ value: TodoSummary[] }> = [];
    const waiters = new Set<() => void>();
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

    let openResolve!: () => void;
    const opened = new Promise<void>((resolve) => {
      openResolve = resolve;
    });
    const conn = transport.connect({
      onOpen: () => openResolve(),
      onEvent: (event) => {
        events.push(event as { value: TodoSummary[] });
        for (const waiter of [...waiters]) waiter();
      },
      onError: (error) => {
        throw error;
      },
      onClose: () => {},
    });

    try {
      await opened;
      conn.subscribe({ name: "allTodos", params: [] });
      await waitFor(() => events.length >= 1);

      const uniqueTitle = `round-trip-${crypto.randomUUID()}`;
      conn.sync("addTodo", [uniqueTitle]);
      await waitFor(() => events.some((e) => e.value.some((todo) => todo.title === uniqueTitle)));

      const added = events.flatMap((e) => e.value).find((todo) => todo.title === uniqueTitle);
      expect(added).toBeDefined();

      if (added !== undefined) {
        conn.sync("deleteTodo", [added.id]);
        await waitFor(
          () =>
            events.length > 0 &&
            !events[events.length - 1]!.value.some((todo) => todo.title === uniqueTitle),
        );
      }

      conn.unsubscribe({ name: "allTodos", params: [] });
    } finally {
      conn[Symbol.dispose]();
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

    const client = createSyncStore({
      transport: createWebSocketTransport<TodoQueries, TodoMutations>({
        url: "ws://example.com/api/todos",
        WebSocket: socketAdapter(socket),
      }),
    });
    const allTopic: Topics<TodoQueries> = { name: "allTodos", params: [] };
    const incompleteTopic: Topics<TodoQueries> = { name: "incompleteTodos", params: [] };
    const completedTopic: Topics<TodoQueries> = { name: "completedTodos", params: [] };
    const resultsKey = "todos";
    const syncedEvents: Array<{ key: string; value: unknown }> = [];
    client.store.on("synced", (event) => syncedEvents.push(event));

    try {
      // Subscribe before connecting: the store restores the Topic when the socket opens.
      client.subscribe(allTopic, resultsKey);
      client.connect();
      await waitForContext(client.store, ({ topics }) => Array.isArray(topics[resultsKey]));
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

      // Rebinding the key releases the previous Topic.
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
      client.unsubscribe(completedTopic, resultsKey);
      expect(client.store.getSnapshot().context.topics).toEqual({});
      client.disconnect();
      expect(client.store.getSnapshot().context.status).toBe("disconnected");
      expect(client.store.can.sync({ mutation: "deleteTodo", params: [firstTodo.id] })).toBe(false);
    } finally {
      client[Symbol.dispose]();
      socket.close();
    }
  });

  it("resumes the selected Topic after disconnect and shows changes made while offline", async () => {
    const sockets = await Promise.all([openSocket(), openSocket(), openSocket(), openSocket()]);
    const freshSockets = [...sockets];
    // Each connect() takes a new socket, as a browser WebSocket would.
    const transport = () =>
      createWebSocketTransport<TodoQueries, TodoMutations>({
        url: "ws://example.com/api/todos",
        WebSocket: class {
          constructor() {
            const next = freshSockets.shift();
            if (next === undefined) throw new Error("No test socket left");
            return next as unknown as ClientSocket;
          }
        } as unknown as new (url: string) => ClientSocket,
      });
    const client = createSyncStore({ transport: transport() });
    const other = createSyncStore({ transport: transport() });
    const key = "todos";
    const allTopic: Topics<TodoQueries> = { name: "allTodos", params: [] };
    const incompleteTopic: Topics<TodoQueries> = { name: "incompleteTodos", params: [] };
    const titles = (context: StoreContext) =>
      (context.topics[key] as TodoSummary[] | undefined)?.map((todo) => todo.title) ?? [];

    try {
      client.subscribe(allTopic, key);
      client.connect();
      await waitForContext(client.store, ({ topics }) => Array.isArray(topics[key]));

      // An unchanged subscription resumes on reconnect without a new subscribe call.
      client.disconnect();
      expect(client.store.getSnapshot().context.topics).toEqual({});
      client.connect();
      await waitForContext(client.store, ({ topics }) => Array.isArray(topics[key]));

      // While this client is offline, another client adds an active and a completed todo,
      // and this client changes its filter to Active.
      client.disconnect();
      const activeTitle = `offline-active-${crypto.randomUUID()}`;
      const completedTitle = `offline-completed-${crypto.randomUUID()}`;
      other.subscribe(allTopic, key);
      other.connect();
      await waitForContext(other.store, ({ status }) => status === "ready");
      other.sync("addTodo", [activeTitle]);
      other.sync("addTodo", [completedTitle]);
      const added = await waitForContext(
        other.store,
        (context) =>
          titles(context).includes(activeTitle) && titles(context).includes(completedTitle),
      );
      const todos = added.topics[key] as TodoSummary[];
      const completedTodo = todos.find((todo) => todo.title === completedTitle)!;
      other.sync("toggleTodo", [completedTodo.id]);
      await waitForContext(other.store, (context) =>
        (context.topics[key] as TodoSummary[]).some(
          (todo) => todo.id === completedTodo.id && todo.completed === 1,
        ),
      );
      client.subscribe(incompleteTopic, key);

      client.connect();
      const resumed = await waitForContext(client.store, (context) =>
        titles(context).includes(activeTitle),
      );
      // The restored Topic is incompleteTodos: the completed control is absent.
      expect(Object.keys(resumed.topics)).toEqual([key]);
      expect(titles(resumed)).not.toContain(completedTitle);

      for (const todo of todos) {
        if (todo.title === activeTitle || todo.title === completedTitle) {
          other.sync("deleteTodo", [todo.id]);
        }
      }
    } finally {
      client[Symbol.dispose]();
      other[Symbol.dispose]();
      for (const socket of sockets) socket.close();
    }
  });
});

async function openSocket(): Promise<WebSocket> {
  const response = await exports.default.fetch(
    new Request("https://example.com/api/todos", { headers: { Upgrade: "websocket" } }),
  );
  const socket = response.webSocket!;
  socket.accept();
  return socket;
}
