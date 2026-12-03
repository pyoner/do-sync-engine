import type {
  BaseParams,
  MutationRecord,
  OpParams,
  OpResult,
  QueryRecord,
  StringKey,
  Topic,
  Topics,
} from "@do-sync-engine/core";

export interface Codec {
  readonly encode: (message: unknown) => string;
  readonly decode: (raw: string) => unknown;
}

export const jsonCodec: Codec = {
  encode: (message) => JSON.stringify(message),
  decode: (raw) => JSON.parse(raw) as unknown,
};

export type SubscribeMessage<Q extends QueryRecord = QueryRecord> = {
  readonly _tag: "Subscribe";
  readonly id?: string;
  readonly topic: string extends StringKey<Q> ? Topic : Topics<Q>;
};

export type UnsubscribeMessage<Q extends QueryRecord = QueryRecord> = {
  readonly _tag: "Unsubscribe";
  readonly id?: string;
  readonly topic: string extends StringKey<Q> ? Topic : Topics<Q>;
};

export type SyncMessage<M extends MutationRecord = MutationRecord> =
  string extends StringKey<M>
    ? {
        readonly _tag: "Sync";
        readonly id?: string;
        readonly mutation: string;
        readonly params: BaseParams;
      }
    : {
        [Name in StringKey<M>]: {
          readonly _tag: "Sync";
          readonly id?: string;
          readonly mutation: Name;
          readonly params: OpParams<M[Name]>;
        };
      }[StringKey<M>];

export type ClientMessage<
  Q extends QueryRecord = QueryRecord,
  M extends MutationRecord = MutationRecord,
> = SubscribeMessage<Q> | UnsubscribeMessage<Q> | SyncMessage<M>;

export type UpdateMessage<Q extends QueryRecord = QueryRecord> =
  string extends StringKey<Q>
    ? {
        readonly _tag: "Update";
        readonly topic: Topic;
        readonly value: unknown;
      }
    : {
        [Name in StringKey<Q>]: {
          readonly _tag: "Update";
          readonly topic: Topic<Name, OpParams<Q[Name]>>;
          readonly value: OpResult<Q[Name]>;
        };
      }[StringKey<Q>];

export type AckMessage = {
  readonly _tag: "Ack";
  readonly id: string;
};

export type ErrorMessage = {
  readonly _tag: "Error";
  readonly id?: string;
  readonly tag: string;
  readonly message: string;
};

export type ServerMessage<Q extends QueryRecord = QueryRecord> =
  | UpdateMessage<Q>
  | AckMessage
  | ErrorMessage;
