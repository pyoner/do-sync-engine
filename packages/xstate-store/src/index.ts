import { createStoreLogic, type ExtractEvents, type Store } from "@xstate/store";
import { cloneTopic, topicKey } from "@do-sync-engine/core";
import type {
  MutationRecord,
  OpParams,
  OpResult,
  QueryRecord,
  StringKey,
  SyncConnection,
  SyncTransport,
  SyncTransportHandlers,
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
type Binding<Q extends QueryRecord> = { topic: Topics<Q>; key: string };
type Events<Q extends QueryRecord, M extends MutationRecord> = {
  // Commands. `store.can.*` evaluates these transitions without side effects.
  connect: {};
  disconnect: {};
  subscribe: Binding<Q>;
  unsubscribe: Binding<Q>;
  sync: SyncRequest<M>;
  // Publication of committed changes. Only the store module sends these events.
  ready: {};
  opened: {};
  closed: { error: Error };
  failed: { error: Error };
  delivered: { keys: readonly string[]; value: unknown };
  cleared: { key: string };
  disposed: {};
};
type Emitted<Q extends QueryRecord> = {
  connecting: {};
  disconnected: {};
  opened: {};
  closed: { error: Error };
  failed: { error: Error };
  synced: { key: string; value: OpResult<Q[StringKey<Q>]> };
};

type FullStore<Q extends QueryRecord, M extends MutationRecord> = Store<
  Context<Q>,
  Events<Q, M>,
  ExtractEvents<Emitted<Q>>
>;
type Command = "connect" | "disconnect" | "subscribe" | "unsubscribe" | "sync";

/**
 * Read-only view of the XState store of a `SyncStore`. It works with XState selectors such as
 * `useSelector`. Change the store only through the `SyncStore` methods.
 */
export type SyncStoreState<Q extends QueryRecord, M extends MutationRecord> = Pick<
  FullStore<Q, M>,
  "get" | "getSnapshot" | "getInitialSnapshot" | "subscribe" | "on" | "select" | "sessionId"
> & { readonly can: Pick<FullStore<Q, M>["can"], Command> };

export interface SyncStore<Q extends QueryRecord, M extends MutationRecord> {
  /** Opens a connection from `idle` or `disconnected` and restores the desired Topics. */
  connect: () => void;
  /** Closes the connection and clears the results. The desired Topics stay for the next `connect()`. */
  disconnect: () => void;
  /** Binds `key` (default `topic.name`) to `topic`. Works in every status until disposal. */
  subscribe: (topic: Topics<Q>, key?: string) => void;
  /** Removes `key` if it is bound to `topic`. Works in every status until disposal. */
  unsubscribe: (topic: Topics<Q>, key?: string) => void;
  /** Sends a Mutation when the status is `ready`. In other statuses, the call does nothing. */
  sync: <Name extends StringKey<M>, Params extends OpParams<M[Name]>>(
    mutation: Name,
    params: Params,
  ) => void;
  store: SyncStoreState<Q, M>;
  /** Ends the store permanently: clears the desired Topics and disables all commands. */
  [Symbol.dispose]: () => void;
}

/** One desired Topic and the keys bound to it. */
type Registration<Q extends QueryRecord> = {
  readonly topic: Topics<Q>;
  readonly keys: Set<string>;
};
type Callback = { readonly attempt: number; readonly run: () => void };

const toError = (cause: unknown): Error =>
  cause instanceof Error ? cause : new Error(String(cause), { cause });

function throwAll(errors: readonly unknown[]): void {
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, "One or more store listeners threw");
}

export function createSyncStore<Q extends QueryRecord, M extends MutationRecord>({
  transport,
}: {
  transport: SyncTransport<Q, M>;
}): SyncStore<Q, M> {
  let disposed = false;
  let attempts = 0;
  /** The connection attempt that owns transport callbacks. 0 means no attempt. */
  let attempt = 0;
  /** The current attempt reported `onClose`, which is still in the callback queue. */
  let closing = false;
  let connection: SyncConnection<Q, M> | undefined;
  /** Desired Topics by structural key. */
  const registrations = new Map<string, Registration<Q>>();
  /** Structural Topic key by store key. */
  const keyTopics = new Map<string, string>();
  /**
   * Structural keys of the Topics that `connection` registered, with the generation of each
   * registration. An Event belongs to the generation that was current when it arrived.
   */
  const sent = new Map<string, number>();
  let generations = 0;
  const queue: Callback[] = [];
  let holds = 0;
  let draining = false;

  const logic = createStoreLogic<Context<Q>, Events<Q, M>, Emitted<Q>>({
    context: (): Context<Q> => ({ status: "idle", error: null, topics: {} }),
    on: {
      connect: (context, _event, enqueue) => {
        if (disposed || (context.status !== "idle" && context.status !== "disconnected")) return;
        enqueue.emit.connecting();
        return { ...context, status: "connecting", error: null };
      },
      disconnect: (context, _event, enqueue) => {
        if (disposed || (context.status !== "connecting" && context.status !== "ready")) return;
        enqueue.emit.disconnected();
        return { status: "disconnected", error: null, topics: {} };
      },
      subscribe: (_context, { topic, key }, enqueue) => {
        if (disposed) return;
        enqueue.effect(() => held(() => applySubscribe(topic, key)));
      },
      unsubscribe: (_context, { topic, key }, enqueue) => {
        if (disposed) return;
        enqueue.effect(() => held(() => applyUnsubscribe(topic, key)));
      },
      sync: (context, { mutation, params }, enqueue) => {
        if (disposed || context.status !== "ready") return;
        enqueue.effect(() => held(() => applySync(mutation, params)));
      },
      ready: (context) => {
        if (context.status !== "connecting") return;
        return { ...context, status: "ready" };
      },
      opened: (context, _event, enqueue) => {
        if (context.status !== "ready") return;
        enqueue.emit.opened();
      },
      closed: (context, { error }, enqueue) => {
        if (context.status !== "connecting" && context.status !== "ready") return;
        enqueue.emit.closed({ error });
        return { status: "disconnected", error, topics: {} };
      },
      failed: (context, { error }, enqueue) => {
        if (disposed) return;
        enqueue.emit.failed({ error });
        return { ...context, error };
      },
      delivered: (context, { keys, value }, enqueue) => {
        if (disposed || context.status !== "ready" || keys.length === 0) return;
        const result = value as OpResult<Q[StringKey<Q>]>;
        const topics = { ...context.topics };
        for (const key of keys) {
          // Define an own property, so a key such as "__proto__" stays a plain result key.
          Object.defineProperty(topics, key, {
            value: result,
            enumerable: true,
            writable: true,
            configurable: true,
          });
          enqueue.emit.synced({ key, value: result });
        }
        return { ...context, topics };
      },
      cleared: (context, { key }) => {
        if (!Object.hasOwn(context.topics, key)) return;
        const { [key]: _removed, ...topics } = context.topics;
        return { ...context, topics };
      },
      disposed: (context, _event, enqueue) => {
        if (context.status === "connecting" || context.status === "ready") {
          enqueue.emit.disconnected();
        }
        return { status: "disconnected", error: null, topics: {} };
      },
    },
  });
  const store = logic.createStore();

  const isCurrent = (id: number) => !disposed && id !== 0 && attempt === id;
  const report = (cause: unknown) => store.trigger.failed({ error: toError(cause) });

  // Transport callbacks run in arrival order. While the store installs a connection or runs
  // a command, callbacks wait in the queue; re-entrant callbacks also wait. So a throw from
  // a transport operation is always the transport's own local rejection.
  function pump(): void {
    if (draining || holds > 0) return;
    draining = true;
    const errors: unknown[] = [];
    try {
      while (queue.length > 0) {
        const callback = queue.shift()!;
        if (!isCurrent(callback.attempt)) continue;
        try {
          callback.run();
        } catch (error) {
          // A throwing listener must not strand a queued close.
          errors.push(error);
        }
      }
    } finally {
      draining = false;
    }
    throwAll(errors);
  }

  function held(work: () => void): void {
    const errors: unknown[] = [];
    holds += 1;
    try {
      work();
    } catch (error) {
      errors.push(error);
    } finally {
      holds -= 1;
    }
    try {
      pump();
    } catch (error) {
      errors.push(error);
    }
    throwAll(errors);
  }

  function deliver(id: number, run: () => void): void {
    if (!isCurrent(id)) return;
    queue.push({ attempt: id, run });
    pump();
  }

  /** Releases the current attempt before anyone is told about it. */
  function detach(): SyncConnection<Q, M> | undefined {
    const current = connection;
    attempt = 0;
    closing = false;
    connection = undefined;
    sent.clear();
    queue.length = 0;
    return current;
  }

  function endSession(cause: unknown): void {
    const current = detach();
    if (current === undefined) return;
    current[Symbol.dispose]();
    store.trigger.closed({ error: toError(cause) });
  }

  function handlersFor(id: number): SyncTransportHandlers<Q> {
    return {
      onOpen: () => deliver(id, () => open(id)),
      onEvent: (event) => {
        if (!isCurrent(id)) return;
        let structural: string;
        try {
          structural = topicKey(event.topic);
        } catch (cause) {
          deliver(id, () => report(cause));
          return;
        }
        // Bind the Event to the registration that is current now. Before the restore sends a
        // desired Topic (callbacks inside connect()), only its registration identifies it.
        const generation = sent.get(structural);
        const desired = generation === undefined ? registrations.get(structural) : undefined;
        deliver(id, () => route(structural, generation, desired, event.value));
      },
      onError: (error) => deliver(id, () => report(error)),
      onClose: (error) => {
        if (isCurrent(id)) closing = true;
        deliver(id, () => {
          detach()?.[Symbol.dispose]();
          store.trigger.closed({ error });
        });
      },
    };
  }

  function dial(id: number): void {
    let current: SyncConnection<Q, M>;
    holds += 1;
    try {
      current = transport.connect(handlersFor(id));
    } catch (cause) {
      holds -= 1;
      if (isCurrent(id)) {
        // Discard the callbacks of the failed attempt.
        detach();
        store.trigger.closed({ error: toError(cause) });
      }
      pump();
      return;
    }
    holds -= 1;
    if (isCurrent(id)) connection = current;
    else current[Symbol.dispose]();
    pump();
  }

  // Restores each desired Topic once, then publishes `ready`. This runs inside the queue,
  // so inline Events and errors from the restore wait until `ready` is published.
  function open(id: number): void {
    const current = connection;
    if (closing || current === undefined) return;
    for (const [key, registration] of registrations) {
      if (!isCurrent(id) || closing) return;
      if (sent.has(key)) continue;
      // Set the generation first: the transport can deliver the first Event inline.
      const generation = ++generations;
      sent.set(key, generation);
      try {
        current.subscribe(registration.topic);
      } catch (cause) {
        // Local rejection: remove only this registration and continue with the others.
        // Report it after opening, in arrival order, so a listener cannot interrupt the restore.
        if (sent.get(key) === generation) sent.delete(key);
        registrations.delete(key);
        for (const bound of registration.keys) keyTopics.delete(bound);
        queue.push({ attempt: id, run: () => report(cause) });
      }
    }
    if (!isCurrent(id) || closing) return;
    // A throwing `ready` listener must not prevent `opened`.
    const errors: unknown[] = [];
    try {
      store.trigger.ready();
    } catch (error) {
      errors.push(error);
    }
    // A `ready` listener can cause an inline close; do not announce a dead session.
    if (isCurrent(id) && !closing) {
      try {
        store.trigger.opened();
      } catch (error) {
        errors.push(error);
      }
    }
    throwAll(errors);
  }

  function route(
    structural: string,
    generation: number | undefined,
    desired: Registration<Q> | undefined,
    value: unknown,
  ): void {
    const registration = registrations.get(structural);
    const current = sent.get(structural);
    if (registration === undefined || current === undefined) return;
    // Drop Events of a released registration, also when the same Topic is registered again.
    if (generation === undefined ? registration !== desired : current !== generation) return;
    store.trigger.delivered({ keys: [...registration.keys], value });
  }

  /**
   * Removes `key` from a registration and releases the Topic after its last key. This can
   * end the session, so callers check the attempt again before later work.
   */
  function release(key: string, structural: string): void {
    const registration = registrations.get(structural);
    if (registration === undefined) return;
    registration.keys.delete(key);
    if (registration.keys.size > 0) return;
    registrations.delete(structural);
    // `sent` only holds Topics of the current connection.
    if (!sent.delete(structural) || connection === undefined) return;
    try {
      connection.unsubscribe(registration.topic);
    } catch (cause) {
      // The Topic stays registered remotely, so this session cannot continue.
      endSession(cause);
    }
  }

  /** Shows the value of a populated sibling key, or clears a stale value. */
  function publish(key: string, registration: Registration<Q>): void {
    const { status, topics } = store.getSnapshot().context;
    if (status === "ready") {
      for (const sibling of registration.keys) {
        if (sibling !== key && Object.hasOwn(topics, sibling)) {
          store.trigger.delivered({ keys: [key], value: topics[sibling] });
          return;
        }
      }
    }
    if (Object.hasOwn(topics, key)) store.trigger.cleared({ key });
  }

  function bind(key: string, structural: string, topic: Topics<Q>): void {
    const id = attempt;
    const previous = keyTopics.get(key);
    let registration = registrations.get(structural);
    if (registration === undefined) {
      registration = { topic, keys: new Set() };
      registrations.set(structural, registration);
    }
    registration.keys.add(key);
    keyTopics.set(key, structural);
    if (previous !== undefined) release(key, previous);
    if (attempt === id && keyTopics.get(key) === structural) publish(key, registration);
  }

  function applySubscribe(topic: Topics<Q>, key: string): void {
    let structural: string;
    let stable: Topics<Q>;
    try {
      // Read the caller's object once. The identity and the stored Topic come from the same
      // copy, so later changes (or getters) cannot change the Topic.
      const copy = cloneTopic(topic);
      structural = topicKey(copy);
      if (keyTopics.get(key) === structural) return;
      stable = registrations.get(structural)?.topic ?? copy;
    } catch (cause) {
      report(cause);
      return;
    }

    const current = connection;
    if (
      current === undefined ||
      closing ||
      store.getSnapshot().context.status !== "ready" ||
      sent.has(structural)
    ) {
      // Offline, closing, or joining a Topic that the connection already registered.
      bind(key, structural, stable);
      return;
    }

    // Set the generation first: the transport can deliver the first Event inline.
    const generation = ++generations;
    sent.set(structural, generation);
    try {
      current.subscribe(stable);
    } catch (cause) {
      // Local rejection: keep the old binding, value and registration.
      if (sent.get(structural) === generation) sent.delete(structural);
      report(cause);
      return;
    }
    bind(key, structural, stable);
  }

  function applyUnsubscribe(topic: Topics<Q>, key: string): void {
    let structural: string;
    try {
      structural = topicKey(topic);
    } catch (cause) {
      report(cause);
      return;
    }
    if (keyTopics.get(key) !== structural) return;
    const id = attempt;
    keyTopics.delete(key);
    release(key, structural);
    // A closed listener can reconnect and bind `key` again; keep that new result.
    if (attempt !== id || keyTopics.has(key)) return;
    if (Object.hasOwn(store.getSnapshot().context.topics, key)) store.trigger.cleared({ key });
  }

  function applySync(mutation: StringKey<M>, params: OpParams<M[StringKey<M>]>): void {
    const current = connection;
    if (current === undefined || closing || store.getSnapshot().context.status !== "ready") {
      return;
    }
    try {
      current.sync(mutation, params);
    } catch (cause) {
      report(cause);
    }
  }

  function connect(): void {
    if (!store.can.connect()) return;
    // Reserve the attempt before listeners see `connecting`.
    const id = ++attempts;
    attempt = id;
    closing = false;
    // A throwing `connecting` listener must not leave the store connecting without a dial.
    const errors: unknown[] = [];
    try {
      store.trigger.connect();
    } catch (error) {
      errors.push(error);
    }
    if (isCurrent(id)) {
      try {
        dial(id);
      } catch (error) {
        errors.push(error);
      }
    }
    throwAll(errors);
  }

  function disconnect(): void {
    if (!store.can.disconnect()) return;
    detach()?.[Symbol.dispose]();
    store.trigger.disconnect();
  }

  function dispose(): void {
    if (disposed) return;
    disposed = true;
    const current = detach();
    registrations.clear();
    keyTopics.clear();
    current?.[Symbol.dispose]();
    store.trigger.disposed();
  }

  const { can } = store;
  const view: SyncStoreState<Q, M> = Object.freeze({
    get: store.get,
    getSnapshot: store.getSnapshot,
    getInitialSnapshot: store.getInitialSnapshot,
    subscribe: store.subscribe,
    on: store.on,
    select: store.select,
    sessionId: store.sessionId,
    can: Object.freeze({
      connect: can.connect,
      disconnect: can.disconnect,
      subscribe: can.subscribe,
      unsubscribe: can.unsubscribe,
      sync: can.sync,
    }),
  });

  return {
    connect,
    disconnect,
    subscribe: (topic: Topics<Q>, key: string = topic.name) =>
      store.trigger.subscribe({ topic, key }),
    unsubscribe: (topic: Topics<Q>, key: string = topic.name) =>
      store.trigger.unsubscribe({ topic, key }),
    sync: <Name extends StringKey<M>, Params extends OpParams<M[Name]>>(
      mutation: Name,
      params: Params,
    ) => store.trigger.sync({ mutation, params } as SyncRequest<M>),
    store: view,
    [Symbol.dispose]: dispose,
  };
}
