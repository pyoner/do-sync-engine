import { Cause, Effect, Exit, Predicate } from "effect";
import { createStoreLogic, type ExtractEvents, type Store } from "@xstate/store";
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
import type {
  AnyProtocol,
  ClientMessage,
  ProtocolMutations,
  ProtocolQueries,
} from "@do-sync-engine/durable-object-websocket/protocol";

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
type Events<Q extends QueryRecord, M extends MutationRecord> = {
  connect: {};
  disconnect: {};
  opened: { transport: WebSocket };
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

const toError = (cause: unknown): Error =>
  Predicate.isError(cause) ? cause : new Error(String(cause), { cause });

const causeToError = (cause: Cause.Cause<unknown>): Error => toError(Cause.squash(cause));

export function createSyncStore<P extends AnyProtocol>({
  url,
  protocol,
}: {
  url: string;
  protocol: P;
}): SyncStore<ProtocolQueries<P>, ProtocolMutations<P>> {
  type Q = ProtocolQueries<P>;
  type M = ProtocolMutations<P>;

  let socket: WebSocket | undefined;
  /** Active topic hash -> store.context.topics key. */
  const subscriptions = new Map<string, string>();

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
          subscriptions.clear();
          release();
        });
        enqueue.emit.disconnected();
        return { ...context, status: "disconnected", transport: null, topics: {}, error: null };
      },
      opened: (context, { transport }, enqueue) => {
        if (context.status !== "connecting") return;
        enqueue.emit.opened();
        return { ...context, status: "ready", transport };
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
          subscriptions.set(hash(topic), key);
          send({ _tag: "Subscribe", topic });
        });
        return { ...context, error: null };
      },
      unsubscribe: (context, { topic, key }, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.effect(() => {
          subscriptions.delete(hash(topic));
          send({ _tag: "Unsubscribe", topic });
        });
        const { [key]: _removed, ...topics } = context.topics;
        return { ...context, topics };
      },
      sync: (context, { mutation, params }, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.effect(() => send({ _tag: "Sync", mutation, params } as ClientMessage<Q, M>));
      },
    },
  });
  const store = logic.createStore();

  function send(message: ClientMessage<Q, M>) {
    const current = socket;
    if (current === undefined) return;
    const encoded = Effect.runSyncExit(protocol.encodeClientMessage(message as never));
    if (Exit.isFailure(encoded)) {
      store.trigger.failed({ error: causeToError(encoded.cause) });
      return;
    }
    try {
      current.send(encoded.value);
    } catch (cause) {
      store.trigger.failed({ error: toError(cause) });
    }
  }

  function handleMessage(data: unknown) {
    if (!Predicate.isString(data)) return;
    const decoded = Effect.runSyncExit(protocol.decodeServerMessage(data));
    if (Exit.isFailure(decoded)) {
      store.trigger.failed({ error: causeToError(decoded.cause) });
      return;
    }
    const message = decoded.value;
    switch (message._tag) {
      case "Update": {
        const key = subscriptions.get(hash(message.topic));
        if (key !== undefined) store.trigger.synced({ key, value: message.value });
        break;
      }
      case "Error": {
        store.trigger.failed({ error: new Error(message.message) });
        break;
      }
    }
  }

  const fail = (ws: WebSocket, cause: unknown) => {
    if (socket === ws) store.trigger.closed({ error: toError(cause) });
  };

  function open() {
    try {
      const ws = new WebSocket(url);
      socket = ws;
      ws.addEventListener("open", () => {
        if (socket === ws) store.trigger.opened({ transport: ws });
      });
      ws.addEventListener("message", (event) => {
        if (socket === ws) handleMessage(event.data);
      });
      ws.addEventListener("error", () => fail(ws, new Error("WebSocket connection failed")));
      ws.addEventListener("close", () => fail(ws, new Error("WebSocket connection closed")));
    } catch (cause) {
      store.trigger.closed({ error: toError(cause) });
    }
  }

  function release() {
    const ws = socket;
    socket = undefined;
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
