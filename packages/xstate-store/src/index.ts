import { createStoreLogic, type ExtractEvents, type Store } from "@xstate/store";
import { RpcStub, newWebSocketRpcSession } from "capnweb";
import { hash } from "ohash";
import type {
  ListenerEvent,
  MutationRecord,
  OpParams,
  OpResult,
  QueryRecord,
  StringKey,
  Topic,
  Topics,
} from "@do-sync-engine/core";
import type { Service } from "@do-sync-engine/durable-object-websocket";
import { SESSION_LOST_CLOSE_CODE } from "@do-sync-engine/durable-object-websocket/protocol";

/** A query result as delivered to listeners: deeply readonly. */
type Result<Q extends QueryRecord> = ListenerEvent<Topic, OpResult<Q[StringKey<Q>]>>["value"];
type Status = "idle" | "connecting" | "ready" | "disconnected";
type Context<Q extends QueryRecord> = {
  status: Status;
  error: Error | null;
  transport: WebSocket | null;
  topics: Record<string, Result<Q> | undefined>;
};
type SyncRequest<M extends MutationRecord> = {
  mutation: StringKey<M>;
  params: OpParams<M[StringKey<M>]>;
};
type Subscription<Q extends QueryRecord> = { topic: Topics<Q>; key: string };
type Events<Q extends QueryRecord, M extends MutationRecord> = {
  connect: {};
  disconnect: {};
  opened: { transport: WebSocket };
  lost: {};
  closed: { error: Error };
  failed: { error: Error };
  synced: { key: string; value: unknown };
  subscribe: { topic: Topics<Q>; key: string };
  unsubscribe: { topic: Topics<Q>; key: string };
  sync: SyncRequest<M>;
};
type Emitted<Q extends QueryRecord> = {
  connecting: {};
  disconnected: {};
  opened: {};
  reconnecting: {};
  closed: { error: Error };
  failed: { error: Error };
  synced: { key: string; value: Result<Q> };
};

export interface SyncStore<Q extends QueryRecord, M extends MutationRecord> {
  connect: () => void;
  disconnect: () => void;
  /** `key` defaults to `topic.name` and points at `store.context.topics[key]`. */
  subscribe: (topic: Topics<Q>, key?: string) => void;
  unsubscribe: (topic: Topics<Q>, key?: string) => void;
  sync: <Name extends StringKey<M>, Params extends OpParams<M[Name]>>(
    mutation: Name,
    params: Params,
  ) => void;
  store: Store<Context<Q>, Events<Q, M>, ExtractEvents<Emitted<Q>>>;
  [Symbol.dispose]: () => void;
}

const toError = (cause: unknown) =>
  new Error(cause instanceof Error ? cause.message : String(cause), { cause });

export function createSyncStore<Q extends QueryRecord, M extends MutationRecord>({
  url,
}: {
  url: string;
}): SyncStore<Q, M> {
  // Live socket + its RPC stub. Commands only run in `ready`, where these are current.
  let socket: WebSocket | undefined;
  let engine: RpcStub<Service> | undefined;

  const logic = createStoreLogic<Context<Q>, Events<Q, M>, Emitted<Q>>({
    context: (): Context<Q> => ({ status: "idle", error: null, transport: null, topics: {} }),
    on: {
      connect: (context, _event, enqueue) => {
        if (context.status !== "idle" && context.status !== "disconnected") return;
        enqueue.emit.connecting();
        enqueue.effect(open);
        return { ...context, status: "connecting", error: null };
      },
      disconnect: (context, _event, enqueue) => {
        if (context.status !== "connecting" && context.status !== "ready") return;
        enqueue.effect(() => {
          queued = [];
          subscriptions.clear();
          release();
        });
        enqueue.emit.disconnected();
        return { ...context, status: "disconnected", transport: null, topics: {}, error: null };
      },
      opened: (context, { transport }, enqueue) => {
        // In `ready`: the socket that replaces a lost session opened.
        if (context.status !== "connecting" && context.status !== "ready") return;
        enqueue.emit.opened();
        enqueue.effect(replay);
        return { ...context, status: "ready", transport };
      },
      lost: (context, _event, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.effect(() => {
          queued.push(...inflight);
          release();
          open();
        });
        enqueue.emit.reconnecting();
        return { ...context, transport: null };
      },
      closed: (context, { error }, enqueue) => {
        if (context.status !== "connecting" && context.status !== "ready") return;
        enqueue.effect(() => {
          subscriptions.clear();
          release();
        });
        enqueue.emit.closed({ error });
        return { ...context, status: "disconnected", transport: null, topics: {}, error };
      },
      failed: (context, { error }, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.emit.failed({ error });
        return { ...context, error };
      },
      synced: (context, { key, value }, enqueue) => {
        if (context.status !== "ready") return;
        const result = value as Result<Q>;
        enqueue.emit.synced({ key, value: result });
        return { ...context, topics: { ...context.topics, [key]: result } };
      },
      subscribe: (context, { topic, key }, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.effect(() => {
          const id = hash(topic);
          const entry = { topic, key };
          subscriptions.set(id, entry);
          sendSubscribe(id, entry);
        });
        return { ...context, error: null };
      },
      unsubscribe: (context, { topic, key }, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.effect(() => {
          subscriptions.delete(hash(topic));
          const current = engine;
          if (current === undefined) return;
          void current
            .unsubscribe(topic)
            .catch(toError)
            .then((result) => {
              if (engine === current && result instanceof Error) {
                store.trigger.failed({ error: result });
              }
            });
        });
        const { [key]: _removed, ...topics } = context.topics;
        return { ...context, topics };
      },
      sync: (context, { mutation, params }, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.effect(() => send({ mutation, params }));
      },
    },
  });
  const store = logic.createStore();

  // Syncs awaiting a reply on the current socket.
  let inflight = new Set<SyncRequest<M>>();
  // Syncs waiting for a live session; includes syncs unanswered when the server closed with SESSION_LOST_CLOSE_CODE (never applied).
  let queued: Array<SyncRequest<M>> = [];
  // Subscriptions the server should hold, by topic hash; replayed when a lost session is replaced.
  const subscriptions = new Map<string, Subscription<Q>>();

  function send(request: SyncRequest<M>) {
    const current = engine;
    if (current === undefined) {
      queued.push(request);
      return;
    }
    const pending = inflight;
    pending.add(request);
    void current
      .sync(request.mutation, request.params)
      .catch(toError)
      .then((result) => {
        pending.delete(request);
        if (engine === current && result instanceof Error) store.trigger.failed({ error: result });
      });
  }
  function sendSubscribe(id: string, entry: Subscription<Q>) {
    const current = engine;
    if (current === undefined) return;
    const listener = new RpcStub((event: { value: unknown }) => {
      if (engine === current) store.trigger.synced({ key: entry.key, value: event.value });
    });
    void current
      .subscribe(entry.topic, listener)
      .catch(toError)
      .finally(() => listener[Symbol.dispose]())
      .then((result) => {
        // Only a rejection from the live session: a lost session also rejects in-flight calls.
        if (engine === current && result instanceof Error) {
          if (subscriptions.get(id) === entry) subscriptions.delete(id);
          store.trigger.failed({ error: result });
        }
      });
  }
  function replay() {
    for (const [id, entry] of subscriptions) sendSubscribe(id, entry);
    const requests = queued;
    queued = [];
    for (const request of requests) send(request);
  }
  const fail = (ws: WebSocket, cause: unknown) => {
    if (socket === ws) store.trigger.closed({ error: toError(cause) });
  };
  function open() {
    try {
      const ws = new WebSocket(url);
      socket = ws;
      inflight = new Set();
      ws.addEventListener("open", () => {
        if (socket !== ws) return;
        try {
          const current = newWebSocketRpcSession<Service>(ws);
          engine = current;
          current.onRpcBroken((error) => fail(ws, error));
          store.trigger.opened({ transport: ws });
        } catch (cause) {
          fail(ws, cause);
        }
      });
      ws.addEventListener("error", () => fail(ws, new Error("WebSocket connection failed")));
      ws.addEventListener("close", (event) => {
        // `engine` is set only once this socket's session is live.
        if (socket === ws && engine !== undefined && event.code === SESSION_LOST_CLOSE_CODE) {
          store.trigger.lost();
        } else {
          fail(ws, new Error("WebSocket connection closed"));
        }
      });
    } catch (cause) {
      store.trigger.closed({ error: toError(cause) });
    }
  }
  function release() {
    const ws = socket;
    socket = undefined;
    engine?.[Symbol.dispose]();
    engine = undefined;
    if (ws !== undefined && ws.readyState < WebSocket.CLOSING) ws.close();
  }

  return {
    connect: (): void => store.trigger.connect(),
    disconnect: (): void => store.trigger.disconnect(),
    subscribe: (topic: Topics<Q>, key: string = topic.name) =>
      store.trigger.subscribe({ topic, key }),
    unsubscribe: (topic: Topics<Q>, key: string = topic.name) =>
      store.trigger.unsubscribe({ topic, key }),
    sync: <Name extends StringKey<M>, Params extends OpParams<M[Name]>>(
      mutation: Name,
      params: Params,
    ) => store.trigger.sync({ mutation, params } as SyncRequest<M>),
    store,
    [Symbol.dispose]: (): void => store.trigger.disconnect(),
  };
}
