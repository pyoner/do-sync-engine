import { RpcStub, RpcTarget } from "capnweb";
import { topicKey } from "@do-sync-engine/core";
import type {
  Listener,
  ListenerEvent,
  MutationRecord,
  OpParams,
  OpResult,
  QueryRecord,
  StringKey,
  Subscription,
  SyncEngine,
  Topic,
} from "@do-sync-engine/core";

export type RpcListener<E extends ListenerEvent = ListenerEvent> = RpcStub<Listener<E>>;

export interface Service<
  Queries extends QueryRecord = QueryRecord,
  Mutations extends MutationRecord = MutationRecord,
> {
  subscribe<Name extends StringKey<Queries>>(
    topic: Topic<Name, OpParams<Queries[Name]>>,
    listener: RpcListener<
      ListenerEvent<Topic<Name, OpParams<Queries[Name]>>, OpResult<Queries[Name]>>
    >,
  ): void | Error;
  unsubscribe<Name extends StringKey<Queries>>(
    topic: Topic<Name, OpParams<Queries[Name]>>,
  ): void | Error;
  sync<Name extends StringKey<Mutations>>(
    mutation: Name,
    params: OpParams<Mutations[Name]>,
  ): void | Error;
}

type ActiveSubscription = {
  readonly subscription: Subscription;
  readonly listener: Disposable;
};

const toError = (cause: unknown): Error =>
  cause instanceof Error ? cause : new Error(String(cause), { cause });

export class SocketService<Q extends QueryRecord, M extends MutationRecord>
  extends RpcTarget
  implements Service<Q, M>
{
  readonly #engine: SyncEngine<Q, M>;
  readonly #active = new Map<string, ActiveSubscription>();
  #disposed = false;

  constructor(engine: SyncEngine<Q, M>) {
    super();
    this.#engine = engine;
  }

  subscribe<Name extends StringKey<Q>>(
    topic: Topic<Name, OpParams<Q[Name]>>,
    listener: RpcListener<ListenerEvent<Topic<Name, OpParams<Q[Name]>>, OpResult<Q[Name]>>>,
  ): void | Error {
    if (this.#disposed) return new Error("WebSocket RPC session is closed");

    const ownedListener = listener.dup();
    try {
      const key = topicKey(topic);
      const subscription = this.#engine.subscribe(topic, ownedListener);
      const previous = this.#active.get(key);
      this.#active.set(key, { subscription, listener: ownedListener });
      previous?.subscription();
      previous?.listener[Symbol.dispose]();
    } catch (error) {
      ownedListener[Symbol.dispose]();
      return toError(error);
    }
  }

  unsubscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>): void | Error {
    try {
      const key = topicKey(topic);
      const previous = this.#active.get(key);
      if (previous === undefined) return;
      this.#active.delete(key);
      previous.subscription();
      previous.listener[Symbol.dispose]();
    } catch (error) {
      return toError(error);
    }
  }

  sync<Name extends StringKey<M>>(mutation: Name, params: OpParams<M[Name]>): void | Error {
    try {
      this.#engine.sync(mutation, params);
    } catch (error) {
      return toError(error);
    }
  }

  [Symbol.dispose](): void {
    if (this.#disposed) return;
    this.#disposed = true;
    for (const { subscription, listener } of this.#active.values()) {
      subscription();
      listener[Symbol.dispose]();
    }
    this.#active.clear();
  }
}
