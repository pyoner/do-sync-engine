import { DurableObject } from "cloudflare:workers";
import { Array as Arr, Cause, Effect, Exit, Option, Predicate, Schema } from "effect";
import type {
  Listener,
  MutationRecord,
  QueryRecord,
  SyncEngine,
  Topic,
} from "@do-sync-engine/core";
import { jsonCodec, type Codec, type ErrorMessage, type ServerMessage } from "./protocol";

const TopicSchema = Schema.Struct({
  name: Schema.String,
  params: Schema.Array(Schema.Unknown),
});

const ClientMessageSchema = Schema.Union([
  Schema.TaggedStruct("Subscribe", {
    id: Schema.optional(Schema.String),
    topic: TopicSchema,
  }),
  Schema.TaggedStruct("Unsubscribe", {
    id: Schema.optional(Schema.String),
    topic: TopicSchema,
  }),
  Schema.TaggedStruct("Sync", {
    id: Schema.optional(Schema.String),
    mutation: Schema.String,
    params: Schema.Array(Schema.Unknown),
  }),
]);

const AttachmentSchema = Schema.Struct({
  topics: Schema.Array(TopicSchema),
});

const RequestIdSchema = Schema.Struct({
  id: Schema.String,
});

const decodeClientMessage = Schema.decodeUnknownEffect(ClientMessageSchema);
const decodeAttachment = Schema.decodeUnknownOption(AttachmentSchema);
const decodeRequestId = Schema.decodeUnknownOption(RequestIdSchema);

class InvalidMessageError extends Schema.TaggedError<InvalidMessageError>()("InvalidMessageError", {
  message: Schema.String,
}) {}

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

export interface DurableObjectWebSocketOptions {
  readonly codec?: Codec;
}

export abstract class DurableObjectWebSocket<
  Env,
  Q extends QueryRecord,
  M extends MutationRecord,
> extends DurableObject<Env> {
  readonly #engine: SyncEngine<WebSocket, Q, M>;
  readonly #codec: Codec;

  protected constructor(
    ctx: DurableObjectState,
    env: Env,
    engine: Effect.Effect<SyncEngine<WebSocket, Q, M>>,
    options?: DurableObjectWebSocketOptions,
  ) {
    super(ctx, env);
    this.#engine = Effect.runSync(engine);
    this.#codec = options?.codec ?? jsonCodec;

    // Rehydrate subscriptions from hibernated sockets without running queries or closing sockets.
    for (const ws of ctx.getWebSockets()) {
      const attachment = decodeAttachment(ws.deserializeAttachment());
      if (Option.isNone(attachment)) continue;
      for (const topic of attachment.value.topics) {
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

        const parsed = yield* Effect.try({
          try: () => this.#codec.decode(raw),
          catch: (cause) =>
            new InvalidMessageError({
              message: Predicate.isError(cause) ? cause.message : String(cause),
            }),
        });

        requestId = Option.map(decodeRequestId(parsed), ({ id }) => id).pipe(Option.getOrUndefined);

        const message = yield* decodeClientMessage(parsed).pipe(
          Effect.mapError((error) => new InvalidMessageError({ message: error.message })),
        );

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
      yield* Effect.try({
        try: () => ws.serializeAttachment({ topics }),
        catch: (cause) =>
          new AttachmentError({
            message: "Failed to persist WebSocket subscriptions",
            cause,
          }),
      });
    });
  }

  #send(ws: WebSocket, message: ServerMessage): void {
    const encoded = this.#codec.encode(message);
    try {
      ws.send(encoded);
    } catch {
      Effect.runSync(this.#engine.unsubscribe(ws));
    }
  }
}
