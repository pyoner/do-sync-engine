import { createStoreLogic, type ExtractEvents, type Store } from "@xstate/store";
import { topicKey } from "@do-sync-engine/core";
import type {
  MutationRecord,
  OpParams,
  OpResult,
  QueryRecord,
  StringKey,
  SyncConnection,
  SyncTransport,
  Topics,
} from "@do-sync-engine/core";

type Status = "idle" | "connecting" | "ready" | "disconnected";
type Context<Q extends QueryRecord> = {
  status: Status;
  error: Error | null;
  topics: Record<string, OpResult<Q[StringKey<Q>]> | undefined>;
};
type SyncRequest<M extends MutationRecord> = {
  mutation: StringKey<M>;
  params: OpParams<M[StringKey<M>]>;
};
type Events<Q extends QueryRecord, M extends MutationRecord> = {
  connect: {};
  disconnect: {};
  opened: {};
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
  synced: { key: string; value: OpResult<Q[StringKey<Q>]> };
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
  transport,
}: {
  transport: SyncTransport<Q, M>;
}): SyncStore<Q, M> {
  let sessionId = 0;
  let activeSession = 0;
  let connection: SyncConnection<Q, M> | undefined;
  const keyToTopic = new Map<string, string>();
  const topicToKeys = new Map<string, Set<string>>();

  function bindKey(key: string, tk: string): void {
    const previousTopic = keyToTopic.get(key);
    if (previousTopic !== undefined && previousTopic !== tk) {
      const previousKeys = topicToKeys.get(previousTopic);
      previousKeys?.delete(key);
      if (previousKeys !== undefined && previousKeys.size === 0) {
        topicToKeys.delete(previousTopic);
      }
    }
    keyToTopic.set(key, tk);
    let keys = topicToKeys.get(tk);
    if (keys === undefined) {
      keys = new Set();
      topicToKeys.set(tk, keys);
    }
    keys.add(key);
  }

  function unbindTopic(tk: string): void {
    const keys = topicToKeys.get(tk);
    if (keys === undefined) return;
    topicToKeys.delete(tk);
    for (const key of keys) {
      if (keyToTopic.get(key) === tk) keyToTopic.delete(key);
    }
  }

  const logic = createStoreLogic<Context<Q>, Events<Q, M>, Emitted<Q>>({
    context: (): Context<Q> => ({ status: "idle", error: null, topics: {} }),
    on: {
      connect: (context, _event, enqueue) => {
        if (context.status !== "idle" && context.status !== "disconnected") return;
        enqueue.emit.connecting();
        enqueue.effect(open);
        return { ...context, status: "connecting", error: null };
      },
      disconnect: (context, _event, enqueue) => {
        if (context.status !== "connecting" && context.status !== "ready") return;
        enqueue.effect(release);
        enqueue.emit.disconnected();
        return { ...context, status: "disconnected", topics: {}, error: null };
      },
      opened: (context, _event, enqueue) => {
        if (context.status !== "connecting") return;
        enqueue.emit.opened();
        return { ...context, status: "ready" };
      },
      closed: (context, { error }, enqueue) => {
        if (context.status !== "connecting" && context.status !== "ready") return;
        enqueue.effect(release);
        enqueue.emit.closed({ error });
        return { ...context, status: "disconnected", topics: {}, error };
      },
      failed: (context, { error }, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.emit.failed({ error });
        return { ...context, error };
      },
      synced: (context, { key, value }, enqueue) => {
        if (context.status !== "ready") return;
        const result = value as OpResult<Q[StringKey<Q>]>;
        enqueue.emit.synced({ key, value: result });
        return { ...context, topics: { ...context.topics, [key]: result } };
      },
      subscribe: (context, { topic, key }, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.effect(() => {
          const current = connection;
          if (current === undefined) return;
          const id = activeSession;
          try {
            bindKey(key, topicKey(topic));
            current.subscribe(topic);
          } catch (cause) {
            if (activeSession === id) store.trigger.failed({ error: toError(cause) });
          }
        });
        return { ...context, error: null };
      },
      unsubscribe: (context, { topic, key }, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.effect(() => {
          const current = connection;
          if (current === undefined) return;
          const id = activeSession;
          try {
            unbindTopic(topicKey(topic));
            current.unsubscribe(topic);
          } catch (cause) {
            if (activeSession === id) store.trigger.failed({ error: toError(cause) });
          }
        });
        const { [key]: _removed, ...topics } = context.topics;
        return { ...context, topics };
      },
      sync: (context, { mutation, params }, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.effect(() => {
          const current = connection;
          if (current === undefined) return;
          const id = activeSession;
          try {
            current.sync(mutation, params);
          } catch (cause) {
            if (activeSession === id) store.trigger.failed({ error: toError(cause) });
          }
        });
      },
    },
  });
  const store = logic.createStore();

  function open() {
    const id = ++sessionId;
    activeSession = id;
    try {
      const conn = transport.connect({
        onOpen: () => {
          if (activeSession === id) store.trigger.opened();
        },
        onEvent: (event) => {
          if (activeSession !== id) return;
          let tk: string;
          try {
            tk = topicKey(event.topic);
          } catch (cause) {
            store.trigger.failed({ error: toError(cause) });
            return;
          }
          const keys = topicToKeys.get(tk);
          if (keys === undefined) return;
          for (const key of [...keys]) {
            if (activeSession !== id) return;
            store.trigger.synced({ key, value: event.value });
          }
        },
        onError: (error) => {
          if (activeSession === id) store.trigger.failed({ error });
        },
        onClose: (error) => {
          if (activeSession === id) store.trigger.closed({ error });
        },
      });
      if (activeSession !== id) {
        conn[Symbol.dispose]();
        return;
      }
      connection = conn;
    } catch (cause) {
      if (activeSession === id) store.trigger.closed({ error: toError(cause) });
    }
  }

  function release() {
    activeSession = 0;
    keyToTopic.clear();
    topicToKeys.clear();
    const current = connection;
    connection = undefined;
    current?.[Symbol.dispose]();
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
