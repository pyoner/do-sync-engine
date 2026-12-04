import { Array as Arr, Effect, Option, Record, Schema } from "effect";
import { UnknownMutationError, UnknownQueryError } from "@do-sync-engine/core";
import type {
  BaseParams,
  Mutation,
  MutationRecord,
  OpParams,
  OpResult,
  Query,
  QueryRecord,
  StringKey,
  Topic,
  Topics,
} from "@do-sync-engine/core";

type Any = any; // oxlint-disable-line

export class InvalidMessageError extends Schema.TaggedError<InvalidMessageError>()(
  "InvalidMessageError",
  {
    message: Schema.String,
  },
) {}

export type ParamsSchema<Params extends BaseParams = BaseParams> = Schema.Codec<Params, unknown>;
export type ResultSchema<Result = Any> = Schema.Codec<Result, unknown>;

export type QueryDefinition<Params extends BaseParams = BaseParams, Result = Any> = {
  readonly params?: ParamsSchema<Params>;
  readonly result: ResultSchema<Result>;
};

export type MutationDefinition<Params extends BaseParams = BaseParams> = {
  readonly params?: ParamsSchema<Params>;
};

export type QueryDefinitions = Record<string, QueryDefinition>;
export type MutationDefinitions = Record<string, MutationDefinition>;

type DefinitionParams<Def> = Def extends { readonly params: ParamsSchema<infer Params> }
  ? Readonly<Params>
  : readonly [];

type DefinitionResult<Def> = Def extends { readonly result: ResultSchema<infer Result> }
  ? Result
  : never;

export type QueriesFrom<Q extends QueryDefinitions, E = Any, R = never> = {
  readonly [Name in StringKey<Q>]: Query<
    DefinitionParams<Q[Name]>,
    DefinitionResult<Q[Name]>,
    E,
    R
  >;
};

export type MutationsFrom<M extends MutationDefinitions, Metadata = Any, E = Any, R = never> = {
  readonly [Name in StringKey<M>]: Mutation<DefinitionParams<M[Name]>, Metadata, E, R>;
};

export type ProtocolQueries<P extends AnyProtocol, E = Any, R = never> = QueriesFrom<
  P["queries"],
  E,
  R
>;

export type ProtocolMutations<
  P extends AnyProtocol,
  Metadata = Any,
  E = Any,
  R = never,
> = MutationsFrom<P["mutations"], Metadata, E, R>;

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

export type ProtocolError = InvalidMessageError | UnknownQueryError | UnknownMutationError;
export type ServerProtocolError = InvalidMessageError | UnknownQueryError;

export interface Protocol<
  Q extends QueryDefinitions = QueryDefinitions,
  M extends MutationDefinitions = MutationDefinitions,
> {
  readonly queries: Q;
  readonly mutations: M;
  encodeClientMessage(
    message: ClientMessage<QueriesFrom<Q>, MutationsFrom<M>>,
  ): Effect.Effect<string, ProtocolError>;
  decodeClientMessage(
    raw: string,
  ): Effect.Effect<ClientMessage<QueriesFrom<Q>, MutationsFrom<M>>, ProtocolError>;
  encodeServerMessage(
    message: ServerMessage<QueriesFrom<Q>>,
  ): Effect.Effect<string, ServerProtocolError>;
  decodeServerMessage(
    raw: string,
  ): Effect.Effect<ServerMessage<QueriesFrom<Q>>, ServerProtocolError>;
  encodeAttachment(
    topics: ReadonlyArray<Topics<QueriesFrom<Q>>>,
  ): Effect.Effect<Schema.Json, ServerProtocolError>;
  decodeAttachment(
    raw: unknown,
  ): Effect.Effect<ReadonlyArray<Topics<QueriesFrom<Q>>>, ServerProtocolError>;
}

export type AnyProtocol = Protocol<Any, Any>;

const EmptyParams = Schema.Tuple([]);
const JsonString = Schema.fromJsonString(Schema.Json);

const RawTopicSchema = Schema.Struct({
  name: Schema.String,
  params: Schema.Array(Schema.Unknown),
});

const RawClientMessageSchema = Schema.Union([
  Schema.TaggedStruct("Subscribe", {
    id: Schema.optional(Schema.String),
    topic: RawTopicSchema,
  }),
  Schema.TaggedStruct("Unsubscribe", {
    id: Schema.optional(Schema.String),
    topic: RawTopicSchema,
  }),
  Schema.TaggedStruct("Sync", {
    id: Schema.optional(Schema.String),
    mutation: Schema.String,
    params: Schema.Array(Schema.Unknown),
  }),
]);

const RawServerMessageSchema = Schema.Union([
  Schema.TaggedStruct("Update", {
    topic: RawTopicSchema,
    value: Schema.Unknown,
  }),
  Schema.TaggedStruct("Ack", {
    id: Schema.String,
  }),
  Schema.TaggedStruct("Error", {
    id: Schema.optional(Schema.String),
    tag: Schema.String,
    message: Schema.String,
  }),
]);

const RawAttachmentSchema = Schema.Struct({
  topics: Schema.Array(RawTopicSchema),
});

const decodeJsonString = Schema.decodeUnknownEffect(JsonString);
const encodeJsonString = Schema.encodeEffect(JsonString);
const decodeRawClientMessage = Schema.decodeUnknownEffect(RawClientMessageSchema);
const decodeRawServerMessage = Schema.decodeUnknownEffect(RawServerMessageSchema);
const decodeRawAttachment = Schema.decodeUnknownEffect(RawAttachmentSchema);

const toInvalidMessage = (error: Schema.SchemaError): InvalidMessageError =>
  new InvalidMessageError({ message: error.message });

const withOptionalId = <T extends Record<string, Schema.Json>>(
  base: T,
  id: string | undefined,
): Schema.Json => (id === undefined ? base : { ...base, id });

interface QueryCodec {
  readonly decodeParams: (input: unknown) => Effect.Effect<BaseParams, Schema.SchemaError>;
  readonly encodeParams: (input: BaseParams) => Effect.Effect<Schema.Json, Schema.SchemaError>;
  readonly decodeResult: (input: unknown) => Effect.Effect<unknown, Schema.SchemaError>;
  readonly encodeResult: (input: unknown) => Effect.Effect<Schema.Json, Schema.SchemaError>;
}

interface MutationCodec {
  readonly decodeParams: (input: unknown) => Effect.Effect<BaseParams, Schema.SchemaError>;
  readonly encodeParams: (input: BaseParams) => Effect.Effect<Schema.Json, Schema.SchemaError>;
}

export function createProtocol<
  const Q extends QueryDefinitions,
  const M extends MutationDefinitions,
>(definitions: { readonly queries: Q; readonly mutations: M }): Protocol<Q, M> {
  const queryCodecs: Record<string, QueryCodec> = Record.map(definitions.queries, (def) => {
    const params = Schema.toCodecJson(def.params ?? EmptyParams);
    const result = Schema.toCodecJson(def.result);
    return {
      decodeParams: Schema.decodeUnknownEffect(params),
      encodeParams: Schema.encodeEffect(params),
      decodeResult: Schema.decodeUnknownEffect(result),
      encodeResult: Schema.encodeEffect(result),
    };
  });

  const mutationCodecs: Record<string, MutationCodec> = Record.map(definitions.mutations, (def) => {
    const params = Schema.toCodecJson(def.params ?? EmptyParams);
    return {
      decodeParams: Schema.decodeUnknownEffect(params),
      encodeParams: Schema.encodeEffect(params),
    };
  });

  const lookupQuery = (name: string): Effect.Effect<QueryCodec, UnknownQueryError> =>
    Option.match(Record.get(queryCodecs, name), {
      onNone: () => Effect.fail(new UnknownQueryError({ query: name })),
      onSome: Effect.succeed,
    });

  const lookupMutation = (name: string): Effect.Effect<MutationCodec, UnknownMutationError> =>
    Option.match(Record.get(mutationCodecs, name), {
      onNone: () => Effect.fail(new UnknownMutationError({ mutation: name })),
      onSome: Effect.succeed,
    });

  const encodeTopic = Effect.fnUntraced(function* (topic: Topic) {
    const codec = yield* lookupQuery(topic.name);
    const params = yield* codec.encodeParams(topic.params).pipe(Effect.mapError(toInvalidMessage));
    return { name: topic.name, params };
  });

  const decodeTopic = Effect.fnUntraced(function* (topic: {
    readonly name: string;
    readonly params: readonly unknown[];
  }) {
    const codec = yield* lookupQuery(topic.name);
    const params = yield* codec.decodeParams(topic.params).pipe(Effect.mapError(toInvalidMessage));
    return { name: topic.name, params } as Topic;
  });

  const encodeClientMessage = Effect.fnUntraced(function* (
    message: ClientMessage<QueriesFrom<Q>, MutationsFrom<M>>,
  ) {
    let payload: Schema.Json;
    switch (message._tag) {
      case "Subscribe":
      case "Unsubscribe": {
        const topic = yield* encodeTopic(message.topic);
        payload = withOptionalId({ _tag: message._tag, topic }, message.id);
        break;
      }
      case "Sync": {
        const codec = yield* lookupMutation(message.mutation);
        const params = yield* codec
          .encodeParams(message.params)
          .pipe(Effect.mapError(toInvalidMessage));
        payload = withOptionalId({ _tag: "Sync", mutation: message.mutation, params }, message.id);
        break;
      }
    }
    return yield* encodeJsonString(payload).pipe(Effect.mapError(toInvalidMessage));
  });

  const decodeClientMessage = Effect.fnUntraced(function* (raw: string) {
    const json = yield* decodeJsonString(raw).pipe(Effect.mapError(toInvalidMessage));
    const message = yield* decodeRawClientMessage(json).pipe(Effect.mapError(toInvalidMessage));
    switch (message._tag) {
      case "Subscribe":
      case "Unsubscribe": {
        const topic = yield* decodeTopic(message.topic);
        const result =
          message.id === undefined
            ? { _tag: message._tag, topic }
            : { _tag: message._tag, id: message.id, topic };
        return result as ClientMessage<QueriesFrom<Q>, MutationsFrom<M>>;
      }
      case "Sync": {
        const codec = yield* lookupMutation(message.mutation);
        const params = yield* codec
          .decodeParams(message.params)
          .pipe(Effect.mapError(toInvalidMessage));
        const result =
          message.id === undefined
            ? { _tag: "Sync", mutation: message.mutation, params }
            : { _tag: "Sync", id: message.id, mutation: message.mutation, params };
        return result as ClientMessage<QueriesFrom<Q>, MutationsFrom<M>>;
      }
    }
  });

  const encodeServerMessage = Effect.fnUntraced(function* (message: ServerMessage<QueriesFrom<Q>>) {
    let payload: Schema.Json;
    switch (message._tag) {
      case "Update": {
        const codec = yield* lookupQuery(message.topic.name);
        const params = yield* codec
          .encodeParams(message.topic.params)
          .pipe(Effect.mapError(toInvalidMessage));
        const value = yield* codec
          .encodeResult(message.value)
          .pipe(Effect.mapError(toInvalidMessage));
        payload = { _tag: "Update", topic: { name: message.topic.name, params }, value };
        break;
      }
      case "Ack": {
        payload = { _tag: "Ack", id: message.id };
        break;
      }
      case "Error": {
        payload = withOptionalId(
          { _tag: "Error", tag: message.tag, message: message.message },
          message.id,
        );
        break;
      }
    }
    return yield* encodeJsonString(payload).pipe(Effect.mapError(toInvalidMessage));
  });

  const decodeServerMessage = Effect.fnUntraced(function* (raw: string) {
    const json = yield* decodeJsonString(raw).pipe(Effect.mapError(toInvalidMessage));
    const message = yield* decodeRawServerMessage(json).pipe(Effect.mapError(toInvalidMessage));
    switch (message._tag) {
      case "Update": {
        const codec = yield* lookupQuery(message.topic.name);
        const params = yield* codec
          .decodeParams(message.topic.params)
          .pipe(Effect.mapError(toInvalidMessage));
        const value = yield* codec
          .decodeResult(message.value)
          .pipe(Effect.mapError(toInvalidMessage));
        return {
          _tag: "Update",
          topic: { name: message.topic.name, params },
          value,
        } as ServerMessage<QueriesFrom<Q>>;
      }
      case "Ack":
      case "Error":
        return message as ServerMessage<QueriesFrom<Q>>;
    }
  });

  const encodeAttachment = Effect.fnUntraced(function* (
    topics: ReadonlyArray<Topics<QueriesFrom<Q>>>,
  ) {
    const encoded = yield* Effect.forEach(topics, encodeTopic);
    return { topics: encoded } as Schema.Json;
  });

  const decodeAttachment = Effect.fnUntraced(function* (raw: unknown) {
    const parsed = yield* decodeRawAttachment(raw).pipe(Effect.mapError(toInvalidMessage));
    const decoded = yield* Effect.forEach(parsed.topics, decodeTopic);
    return Arr.fromIterable(decoded) as unknown as ReadonlyArray<Topics<QueriesFrom<Q>>>;
  });

  return {
    queries: definitions.queries,
    mutations: definitions.mutations,
    encodeClientMessage,
    decodeClientMessage,
    encodeServerMessage,
    decodeServerMessage,
    encodeAttachment,
    decodeAttachment,
  };
}
