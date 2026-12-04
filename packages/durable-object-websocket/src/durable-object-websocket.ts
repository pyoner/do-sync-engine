import { DurableObject } from "cloudflare:workers";
import { Array as Arr, Cause, Effect, Exit, Option, Predicate, Schema } from "effect";
import type {
  Listener,
  ListenerEvent,
  MutationRecord,
  OpParams,
  OpResult,
  QueryRecord,
  StringKey,
  Topic,
} from "@do-sync-engine/core";
import {
  InvalidMessageError,
  type AnyProtocol,
  type ErrorMessage,
  type ProtocolMutations,
  type ProtocolQueries,
  type ServerMessage,
} from "./protocol";

const decodeRequestId = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ id: Schema.String })),
);

class AttachmentError extends Schema.TaggedError<AttachmentError>()("AttachmentError", {
  message: Schema.String,
  cause: Schema.Defect(),
}) {}

function toErrorMessage(cause: Cause.Cause<unknown>, id?: string): ErrorMessage {
  const error = Cause.squash(cause);
  const tag =
    Predicate.isObject(error) && "_tag" in error && Predicate.isString(error._tag)
      ? error._tag
      : Predicate.isError(error)
        ? error.name
        : "Error";
  const message = Predicate.isError(error) ? error.message : String(error);
  return id === undefined ? { _tag: "Error", tag, message } : { _tag: "Error", id, tag, message };
}

export interface TransportSyncEngine<
  Id,
  Queries extends QueryRecord = QueryRecord,
  Mutations extends MutationRecord = MutationRecord,
> {
  subscribe<Name extends StringKey<Queries>, Params extends OpParams<Queries[Name]>>(
    topic: Topic<Name, Params>,
    listener: Listener<ListenerEvent<Topic<Name, Params>, OpResult<Queries[Name]>>>,
    id: Id,
  ): Effect.Effect<Id, unknown>;
  restore<Name extends StringKey<Queries>, Params extends OpParams<Queries[Name]>>(
    topic: Topic<Name, Params>,
    listener: Listener<ListenerEvent<Topic<Name, Params>, OpResult<Queries[Name]>>>,
    id: Id,
  ): Effect.Effect<Id, unknown>;
  unsubscribe(id: Id): Effect.Effect<void>;
  unsubscribe<Name extends StringKey<Queries>, Params extends OpParams<Queries[Name]>>(
    topic: Topic<Name, Params>,
    id: Id,
  ): Effect.Effect<void>;
  sync<Name extends StringKey<Mutations>, Params extends OpParams<Mutations[Name]>>(
    mutation: Name,
    params: Params,
  ): Effect.Effect<void, unknown>;
  subscriptions(): Effect.Effect<
    ReadonlyArray<{ readonly id: Id; readonly topic: Topic; readonly listener: Listener<never> }>
  >;
  subscriptions<Name extends StringKey<Queries>, Params extends OpParams<Queries[Name]>>(
    topic: Topic<Name, Params>,
  ): Effect.Effect<
    ReadonlyArray<{
      readonly id: Id;
      readonly topic: Topic<Name, Params>;
      readonly listener: Listener<ListenerEvent<Topic<Name, Params>, OpResult<Queries[Name]>>>;
    }>
  >;
}

export abstract class DurableObjectWebSocket<
  Env,
  P extends AnyProtocol = AnyProtocol,
> extends DurableObject<Env> {
  readonly #protocol: P;
  readonly #engine: TransportSyncEngine<WebSocket, ProtocolQueries<P>, ProtocolMutations<P>>;

  protected constructor(
    ctx: DurableObjectState,
    env: Env,
    protocol: P,
    engine: Effect.Effect<TransportSyncEngine<WebSocket, ProtocolQueries<P>, ProtocolMutations<P>>>,
  ) {
    super(ctx, env);
    this.#protocol = protocol;
    this.#engine = Effect.runSync(engine);

    // Rehydrate subscriptions from hibernated sockets without running queries or closing sockets.
    for (const ws of ctx.getWebSockets()) {
      const topics = Effect.runSyncExit(
        this.#protocol.decodeAttachment(ws.deserializeAttachment()),
      );
      if (Exit.isFailure(topics)) continue;
      for (const topic of topics.value) {
        Effect.runSyncExit(this.#engine.restore(topic as never, this.#createListener(ws), ws));
      }
    }
  }

  fetch(request: Request): Response {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return new Response("This endpoint only accepts WebSocket requests.", { status: 400 });
    }
    const pair = new WebSocketPair();
    const server = pair[1];
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ topics: [] });
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  webSocketMessage(ws: WebSocket, raw: string | ArrayBuffer): void {
    let requestId: string | undefined;

    const exit = Effect.runSyncExit(
      Effect.gen({ self: this }, function* () {
        if (!Predicate.isString(raw)) {
          return yield* new InvalidMessageError({
            message: "Expected text WebSocket message",
          });
        }

        const message = yield* this.#protocol.decodeClientMessage(raw);
        requestId = message.id;

        switch (message._tag) {
          case "Subscribe": {
            const topic = message.topic as Topic;
            const previous = Arr.findFirst(
              yield* this.#engine.subscriptions(topic as never),
              ({ id }) => id === ws,
            );
            yield* this.#engine.subscribe(topic as never, this.#createListener(ws), ws);
            yield* this.#persistTopics(ws).pipe(
              Effect.onError(() =>
                Option.match(previous, {
                  onNone: () => this.#engine.unsubscribe(topic as never, ws),
                  onSome: ({ listener }) =>
                    this.#engine.restore(topic as never, listener, ws).pipe(Effect.ignore),
                }),
              ),
            );
            break;
          }
          case "Unsubscribe": {
            yield* this.#engine.unsubscribe(message.topic as never, ws);
            yield* this.#persistTopics(ws);
            break;
          }
          case "Sync": {
            yield* this.#engine.sync(message.mutation as never, message.params as never);
            break;
          }
        }

        if (message.id !== undefined) {
          this.#send(ws, { _tag: "Ack", id: message.id });
        }
      }),
    );

    if (Exit.isFailure(exit)) {
      if (requestId === undefined && Predicate.isString(raw)) {
        requestId = Option.map(decodeRequestId(raw), ({ id }) => id).pipe(Option.getOrUndefined);
      }
      this.#send(ws, toErrorMessage(exit.cause, requestId));
    }
  }

  webSocketClose(ws: WebSocket): void {
    Effect.runSync(this.#engine.unsubscribe(ws));
    ws.close();
  }

  webSocketError(ws: WebSocket): void {
    Effect.runSync(this.#engine.unsubscribe(ws));
  }

  #createListener(ws: WebSocket): Listener {
    return (event) => {
      this.#send(ws, { _tag: "Update", topic: event.topic, value: event.value });
    };
  }

  #persistTopics(ws: WebSocket): Effect.Effect<void, AttachmentError> {
    return Effect.gen({ self: this }, function* () {
      const subscriptions = yield* this.#engine.subscriptions();
      const topics = subscriptions.filter(({ id }) => id === ws).map(({ topic }) => topic);
      const attachment = yield* this.#protocol.encodeAttachment(topics as never).pipe(
        Effect.mapError(
          (cause) =>
            new AttachmentError({
              message: "Failed to persist WebSocket subscriptions",
              cause,
            }),
        ),
      );
      yield* Effect.try({
        try: () => ws.serializeAttachment(attachment),
        catch: (cause) =>
          new AttachmentError({
            message: "Failed to persist WebSocket subscriptions",
            cause,
          }),
      });
    });
  }

  #send(ws: WebSocket, message: ServerMessage): void {
    const encoded = Effect.runSyncExit(this.#protocol.encodeServerMessage(message as never));
    if (Exit.isFailure(encoded)) {
      if (message._tag !== "Error") {
        this.#send(ws, toErrorMessage(encoded.cause));
      }
      return;
    }
    try {
      ws.send(encoded.value);
    } catch {
      Effect.runSync(this.#engine.unsubscribe(ws));
    }
  }
}
