import { cloneTopic, cloneValue, fingerprint, topicKey } from "./canonical.ts";
import { UnknownQueryError } from "./errors.ts";
import {
  normalizeOperations,
  runMutation,
  runQuery,
  type NormalizedOperation,
} from "./operations.ts";
import type {
  Listener,
  ListenerEvent,
  MutationRecord,
  OpParams,
  OpResult,
  QueryRecord,
  StringKey,
  Subscription,
  SyncEngineOptions,
  Topic,
} from "./types.ts";

type SubscriptionEntry = {
  readonly listener: Listener;
  lastFingerprint: string;
  active: boolean;
};

type TopicBucket = {
  readonly key: string;
  readonly topic: Topic;
  readonly tables: ReadonlySet<string>;
  readonly entries: Set<SubscriptionEntry>;
};

export class SyncEngine<
  Queries extends QueryRecord = QueryRecord,
  Mutations extends MutationRecord = Record<never, never>,
> {
  readonly #queries: Map<string, NormalizedOperation>;
  readonly #mutations: Map<string, NormalizedOperation>;
  readonly #buckets = new Map<string, TopicBucket>();
  readonly #tableIndex = new Map<string, Set<TopicBucket>>();
  readonly #pendingTables = new Set<string>();
  #flushing = false;

  constructor(options: SyncEngineOptions<Queries, Mutations>) {
    this.#queries = normalizeOperations(options.queries);
    this.#mutations = normalizeOperations(options.mutations);
  }

  subscribe<Name extends StringKey<Queries>>(
    topic: Topic<Name, NoInfer<OpParams<Queries[Name]>>>,
    listener: Listener<
      ListenerEvent<Topic<Name, NoInfer<OpParams<Queries[Name]>>>, NoInfer<OpResult<Queries[Name]>>>
    >,
  ): Subscription {
    const queryOp = this.#queries.get(topic.name);
    if (queryOp === undefined) throw new UnknownQueryError(topic.name);

    const key = topicKey(topic);
    const clonedTopic = cloneTopic(topic);
    const value = runQuery(this.#queries, clonedTopic.name, cloneValue(clonedTopic.params));
    const initialFingerprint = fingerprint(value);

    const bucket = this.#getOrCreateBucket(key, clonedTopic, queryOp.tables);
    const entry: SubscriptionEntry = {
      listener: listener as Listener,
      lastFingerprint: initialFingerprint,
      active: true,
    };
    bucket.entries.add(entry);

    const unsubscribe = () => {
      if (!entry.active) return;
      entry.active = false;
      bucket.entries.delete(entry);
      if (bucket.entries.size === 0) {
        this.#removeBucket(bucket);
      }
    };

    try {
      void listener({
        topic: cloneTopic(bucket.topic) as Topic<Name, NoInfer<OpParams<Queries[Name]>>>,
        value: value as NoInfer<OpResult<Queries[Name]>>,
      });
    } catch (error) {
      unsubscribe();
      throw error;
    }

    return Object.assign(unsubscribe, { [Symbol.dispose]: unsubscribe });
  }

  sync<Name extends StringKey<Mutations>>(
    mutation: Name,
    params: NoInfer<OpParams<Mutations[Name]>>,
  ): OpResult<Mutations[Name]> {
    const { tables, result } = runMutation(this.#mutations, mutation, params);

    if (this.#flushing) {
      for (const table of tables) this.#pendingTables.add(table);
      return result as OpResult<Mutations[Name]>;
    }

    this.#flush(tables);
    return result as OpResult<Mutations[Name]>;
  }

  #getOrCreateBucket(key: string, topic: Topic, tables: ReadonlySet<string>): TopicBucket {
    const existing = this.#buckets.get(key);
    if (existing !== undefined) return existing;

    const bucket: TopicBucket = {
      key,
      topic,
      tables,
      entries: new Set(),
    };
    this.#buckets.set(key, bucket);
    for (const table of tables) {
      let tableBuckets = this.#tableIndex.get(table);
      if (tableBuckets === undefined) {
        tableBuckets = new Set();
        this.#tableIndex.set(table, tableBuckets);
      }
      tableBuckets.add(bucket);
    }
    return bucket;
  }

  #removeBucket(bucket: TopicBucket): void {
    this.#buckets.delete(bucket.key);
    for (const table of bucket.tables) {
      const tableBuckets = this.#tableIndex.get(table);
      if (tableBuckets === undefined) continue;
      tableBuckets.delete(bucket);
      if (tableBuckets.size === 0) {
        this.#tableIndex.delete(table);
      }
    }
  }

  #flush(initialTables: ReadonlySet<string>): void {
    this.#flushing = true;
    let batchTables: ReadonlySet<string> = initialTables;
    // Listener failures are reported after re-entrant Sync work drains, so a throwing
    // listener cannot hide later Events from healthy listeners.
    const listenerErrors: unknown[] = [];

    try {
      while (true) {
        const affected = new Set<TopicBucket>();
        for (const table of batchTables) {
          const tableBuckets = this.#tableIndex.get(table);
          if (tableBuckets === undefined) continue;
          for (const bucket of tableBuckets) {
            if (bucket.entries.size > 0) affected.add(bucket);
          }
        }

        // Atomic query phase: evaluate every affected topic once before notifying any listener.
        const deliveries: Array<{
          readonly bucket: TopicBucket;
          readonly value: unknown;
          readonly nextFingerprint: string;
        }> = [];
        try {
          for (const bucket of affected) {
            const value = runQuery(
              this.#queries,
              bucket.topic.name,
              cloneValue(bucket.topic.params),
            );
            deliveries.push({
              bucket,
              value,
              nextFingerprint: fingerprint(value),
            });
          }
        } catch (queryError) {
          if (listenerErrors.length === 0) throw queryError;
          throw new AggregateError(
            [...listenerErrors, queryError],
            "One or more listeners threw during sync, then a query failed",
          );
        }

        for (const { bucket, value, nextFingerprint } of deliveries) {
          const snapshot = [...bucket.entries];
          for (const entry of snapshot) {
            if (!entry.active || entry.lastFingerprint === nextFingerprint) continue;
            entry.lastFingerprint = nextFingerprint;
            try {
              void entry.listener({ topic: cloneTopic(bucket.topic), value });
            } catch (error) {
              listenerErrors.push(error);
            }
          }
        }

        if (this.#pendingTables.size === 0) break;
        batchTables = new Set(this.#pendingTables);
        this.#pendingTables.clear();
      }

      if (listenerErrors.length === 1) throw listenerErrors[0];
      if (listenerErrors.length > 1) {
        throw new AggregateError(listenerErrors, "One or more listeners threw during sync");
      }
    } finally {
      this.#flushing = false;
      this.#pendingTables.clear();
    }
  }
}
