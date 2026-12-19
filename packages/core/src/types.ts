export type StringKey<T> = Extract<keyof T, string>;

export type BaseParams = readonly unknown[];

type Operation<Params extends BaseParams, Result> = {
  readonly tables: Iterable<string>;
  run(...params: Params): Result;
};

export type Query<Params extends BaseParams = BaseParams, Result = unknown> = Operation<
  Params,
  Result
>;

export type Mutation<Params extends BaseParams = BaseParams, Result = unknown> = Operation<
  Params,
  Result
>;

export type QueryRecord = Record<string, Query>;
export type MutationRecord = Record<string, Mutation>;

type ValidParams<Params> = [Params] extends [never]
  ? BaseParams
  : Params extends BaseParams
    ? Readonly<Params>
    : never;

export type OpParams<OperationDef> = OperationDef extends {
  run(...params: infer Params): unknown;
}
  ? ValidParams<Params>
  : never;

/** Excludes returned Error values because the operation seam throws them. */
export type OpResult<OperationDef> = OperationDef extends {
  run(...params: unknown[]): infer Result;
}
  ? Exclude<Result, Error>
  : never;

export type Topic<Name extends string = string, Params extends BaseParams = BaseParams> = {
  readonly name: Name;
  readonly params: Params;
};

export type Topics<Q extends QueryRecord> = {
  [Name in StringKey<Q>]: Topic<Name, OpParams<Q[Name]>>;
}[StringKey<Q>];

export type ListenerEvent<T extends Topic = Topic, V = unknown> = {
  readonly topic: T;
  readonly value: V;
};

export type Listener<E extends ListenerEvent = ListenerEvent> = (event: E) => void;

export interface Subscription extends Disposable {
  (): void;
  [Symbol.dispose](): void;
}

export type SyncEngineOptions<
  Queries extends QueryRecord = QueryRecord,
  Mutations extends MutationRecord = Record<never, never>,
> = {
  readonly queries: Queries;
  readonly mutations?: Mutations;
};

/**
 * Callbacks a transport reports to its client store.
 *
 * - A transport can call a handler inline, also before `connect()` returns.
 * - `onError` is a report that the transport cannot correlate with one operation.
 *   It is not an acknowledgement and does not identify a Topic or key.
 * - `onClose` is terminal. A transport calls it at most once per connection and
 *   calls no handler after it.
 */
export type SyncTransportHandlers<Q extends QueryRecord = QueryRecord> = {
  readonly onOpen: () => void;
  readonly onEvent: (event: ListenerEvent<Topics<Q>, OpResult<Q[StringKey<Q>]>>) => void;
  readonly onError: (error: Error) => void;
  readonly onClose: (error: Error) => void;
};

/**
 * One transport session. If `subscribe`, `unsubscribe` or `sync` throws, the transport
 * rejected the operation locally and sent nothing. After the session closes,
 * operations send nothing and do not throw.
 */
export interface SyncConnection<
  Q extends QueryRecord = QueryRecord,
  M extends MutationRecord = MutationRecord,
> extends Disposable {
  subscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>): void;
  unsubscribe<Name extends StringKey<Q>>(topic: Topic<Name, OpParams<Q[Name]>>): void;
  sync<Name extends StringKey<M>>(mutation: Name, params: OpParams<M[Name]>): void;
  [Symbol.dispose](): void;
}

export interface SyncTransport<
  Q extends QueryRecord = QueryRecord,
  M extends MutationRecord = MutationRecord,
> {
  connect(handlers: SyncTransportHandlers<Q>): SyncConnection<Q, M>;
}
