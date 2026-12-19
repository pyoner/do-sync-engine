import { describe, expect, test } from "vite-plus/test";
import {
  cloneTopic,
  MutationExecutionError,
  QueryExecutionError,
  SyncEngine,
  topicKey,
  UnknownMutationError,
  UnknownQueryError,
} from "../src/index.ts";
import type { ListenerEvent, Mutation, Query, Topic } from "../src/index.ts";

describe("SyncEngine types and inference", () => {
  test("infers queries, mutations, params, and results with zero manual generics", () => {
    let count = 1;
    const engine = new SyncEngine({
      queries: {
        count: {
          tables: ["counts"],
          run: () => count,
        },
        addOffset: {
          tables: new Set(["counts"]),
          run: (offset: number) => count + offset,
        },
      },
      mutations: {
        set: {
          tables: ["counts"],
          run: (next: number) => {
            count = next;
            return { previous: 1, next };
          },
        },
        noop: {
          tables: [],
          run: () => "ok",
        },
      },
    });

    const seen: number[] = [];
    const unsub = engine.subscribe({ name: "addOffset", params: [10] }, ({ value }) => {
      seen.push(value);
    });
    const result = engine.sync("set", [5]);
    expect(result).toEqual({ previous: 1, next: 5 });
    expect(seen).toEqual([11, 15]);
    expect(engine.sync("noop", [])).toBe("ok");
    unsub();

    const readOnly = new SyncEngine({
      queries: {
        value: { tables: ["v"], run: () => 42 },
      },
    });
    const values: number[] = [];
    using _sub = readOnly.subscribe({ name: "value", params: [] }, ({ value }) => {
      values.push(value);
    });
    expect(values).toEqual([42]);

    if (false as boolean) {
      // @ts-expect-error — unknown query name
      engine.subscribe({ name: "missing", params: [] }, () => {});
      // @ts-expect-error — query param type mismatch
      engine.subscribe({ name: "addOffset", params: ["10"] }, () => {});
      // @ts-expect-error — listener receives ListenerEvent, not raw value
      engine.subscribe({ name: "count", params: [] }, (value: number) => value.toFixed());
      // @ts-expect-error — unknown mutation name
      engine.sync("missing", []);
      // @ts-expect-error — mutation param mismatch
      engine.sync("set", ["5"]);
      // @ts-expect-error — mutations omitted on read-only engine
      readOnly.sync("anything", []);
      const topic: Topic<"count", []> = { name: "count", params: [] };
      // @ts-expect-error — Topic properties are readonly
      topic.name = "count";
      // @ts-expect-error — Topic properties are readonly
      topic.params = [];
      const event: ListenerEvent<Topic<"count", []>, number> = { topic, value: 1 };
      // @ts-expect-error — ListenerEvent properties are readonly
      event.value = 2;
    }
  });
});

describe("construction snapshotting and own-property lookup", () => {
  test("snapshots queries, mutations, and tables iterables at construction", () => {
    const queryTables = ["items"];
    const mutationTables = ["items"];
    let value = 1;
    const queries: Record<string, Query<[], number>> = {
      items: {
        tables: queryTables,
        run: () => value,
      },
    };
    const mutations: Record<string, Mutation<[number], void>> = {
      set: {
        tables: mutationTables,
        run: (next: number) => {
          value = next;
        },
      },
    };

    const engine = new SyncEngine({ queries, mutations });
    queryTables.length = 0;
    mutationTables.length = 0;
    delete queries.items;
    delete mutations.set;

    const seen: number[] = [];
    using _sub = engine.subscribe({ name: "items", params: [] }, ({ value: v }) => seen.push(v));
    engine.sync("set", [2]);
    expect(seen).toEqual([1, 2]);
  });

  test("rejects prototype keys as unknown queries and mutations", () => {
    const engine = new SyncEngine({
      queries: { ok: { tables: [], run: () => 1 } },
      mutations: { noop: { tables: [], run: () => {} } },
    });

    expect(() =>
      engine.subscribe({ name: "toString" as never, params: [] as never }, () => {}),
    ).toThrow(UnknownQueryError);
    expect(() =>
      engine.subscribe({ name: "__proto__" as never, params: [] as never }, () => {}),
    ).toThrow(UnknownQueryError);
    expect(() => engine.sync("toString" as never, [] as never)).toThrow(UnknownMutationError);
    expect(() => engine.sync("__proto__" as never, [] as never)).toThrow(UnknownMutationError);
  });
});

describe("structural topic equality and topicKey", () => {
  test("produces equal keys regardless of plain object key order", () => {
    const a = topicKey({
      name: "search",
      params: [{ page: { current: 1, total: 2 }, search: "one" }],
    });
    const b = topicKey({
      name: "search",
      params: [{ search: "one", page: { total: 2, current: 1 } }],
    });
    const c = topicKey({
      name: "search",
      params: [{ page: { current: 2, total: 2 }, search: "one" }],
    });

    expect(a).toBe(b);
    expect(a).not.toBe(c);
  });

  test("distinguishes null vs undefined, absent keys vs explicit undefined, and types", () => {
    expect(topicKey({ name: "q", params: [null] })).not.toBe(
      topicKey({ name: "q", params: [undefined] }),
    );
    expect(topicKey({ name: "q", params: [{ a: undefined }] })).not.toBe(
      topicKey({ name: "q", params: [{}] }),
    );
    expect(topicKey({ name: "q", params: [1] })).not.toBe(topicKey({ name: "q", params: [1n] }));
    expect(topicKey({ name: "q", params: [1] })).not.toBe(topicKey({ name: "q", params: ["1"] }));
    expect(topicKey({ name: "q", params: [true] })).not.toBe(
      topicKey({ name: "q", params: ["true"] }),
    );
    expect(topicKey({ name: "a:1", params: ["b"] })).not.toBe(
      topicKey({ name: "a", params: ["1:b"] }),
    );
  });

  test("supports bigint, Date, Uint8Array slices, NaN, -0, Infinity, Map, and Set", () => {
    expect(topicKey({ name: "q", params: [42n] })).toBe(topicKey({ name: "q", params: [42n] }));
    expect(topicKey({ name: "q", params: [new Date(1000)] })).toBe(
      topicKey({ name: "q", params: [new Date(1000)] }),
    );
    expect(topicKey({ name: "q", params: [new Date(Number.NaN)] })).toBe(
      topicKey({ name: "q", params: [new Date(Number.NaN)] }),
    );
    expect(topicKey({ name: "q", params: [new Date(1000)] })).not.toBe(
      topicKey({ name: "q", params: [new Date(2000)] }),
    );

    const backing = new Uint8Array([99, 1, 2, 3, 88]);
    const slice = backing.subarray(1, 4);
    expect(topicKey({ name: "q", params: [slice] })).toBe(
      topicKey({ name: "q", params: [new Uint8Array([1, 2, 3])] }),
    );
    expect(topicKey({ name: "q", params: [slice] })).not.toBe(
      topicKey({ name: "q", params: [new Uint8Array([99, 1, 2, 3, 88])] }),
    );

    expect(topicKey({ name: "q", params: [Number.NaN] })).toBe(
      topicKey({ name: "q", params: [Number.NaN] }),
    );
    expect(topicKey({ name: "q", params: [-0] })).toBe(topicKey({ name: "q", params: [0] }));
    expect(topicKey({ name: "q", params: [Number.POSITIVE_INFINITY] })).not.toBe(
      topicKey({ name: "q", params: [Number.NEGATIVE_INFINITY] }),
    );

    expect(topicKey({ name: "q", params: [new Set([2, 1])] })).toBe(
      topicKey({ name: "q", params: [new Set([1, 2])] }),
    );
    expect(
      topicKey({
        name: "q",
        params: [
          new Map([
            ["b", 2],
            ["a", 1],
          ]),
        ],
      }),
    ).toBe(
      topicKey({
        name: "q",
        params: [
          new Map([
            ["a", 1],
            ["b", 2],
          ]),
        ],
      }),
    );

    const shared = { x: 1 };
    expect(topicKey({ name: "q", params: [shared, shared] })).toBe(
      topicKey({ name: "q", params: [{ x: 1 }, { x: 1 }] }),
    );
  });

  test("throws TypeError on circular references, functions, and symbols", () => {
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;

    expect(() => topicKey({ name: "q", params: [cyclic] })).toThrow(TypeError);
    expect(() => topicKey({ name: "q", params: [() => {}] })).toThrow(TypeError);
    expect(() => topicKey({ name: "q", params: [Symbol("x")] })).toThrow(TypeError);
  });
});

describe("cloneTopic", () => {
  test("keeps an own __proto__ param key as data, so the copy keeps the same topicKey", () => {
    const param = JSON.parse('{"__proto__": {"x": 1}, "y": 2}') as Record<string, unknown>;
    const topic = { name: "t", params: [param] };
    const copy = cloneTopic(topic);
    const copied = copy.params[0] as Record<string, unknown>;

    expect(Object.hasOwn(copied, "__proto__")).toBe(true);
    expect(Object.getPrototypeOf(copied)).toBe(Object.prototype);
    expect(topicKey(copy)).toBe(topicKey(topic));
  });

  test("copies plain Proxy params with one read and bounds typed-array views", () => {
    let reads = 0;
    const target = { page: 1 };
    const proxy = new Proxy(target, {
      get(object, key, receiver) {
        if (key === "page") reads += 1;
        return Reflect.get(object, key, receiver);
      },
    });
    const view = new Uint8Array(1024).subarray(10, 14);
    const copy = cloneTopic({ name: "t", params: [proxy, view] });

    expect(reads).toBe(1);
    expect(copy.params[0]).toEqual({ page: 1 });
    expect((copy.params[1] as Uint8Array).buffer.byteLength).toBe(4);
    expect(topicKey(copy)).toBe(topicKey({ name: "t", params: [{ page: 1 }, view] }));
  });
});

describe("param mutation safety", () => {
  test("clones nested objects, arrays, Dates, and Uint8Arrays on subscribe and delivery", () => {
    let version = 0;
    const receivedParams: Array<{
      nested: { tag: string };
      list: number[];
      at: number;
      bytes: number[];
    }> = [];
    const engine = new SyncEngine({
      queries: {
        inspect: {
          tables: ["t"],
          run: (input: {
            nested: { tag: string };
            list: number[];
            at: Date;
            bytes: Uint8Array;
          }) => {
            receivedParams.push({
              nested: { tag: input.nested.tag },
              list: [...input.list],
              at: input.at.getTime(),
              bytes: [...input.bytes],
            });
            return version;
          },
        },
      },
      mutations: {
        bump: {
          tables: ["t"],
          run: () => {
            version += 1;
          },
        },
      },
    });

    const backing = new Uint8Array([9, 1, 2, 8]);
    const input = {
      nested: { tag: "orig" },
      list: [1, 2],
      at: new Date(1000),
      bytes: backing.subarray(1, 3),
    };
    const eventTags: string[] = [];
    using _sub = engine.subscribe({ name: "inspect", params: [input] }, (event) => {
      eventTags.push(event.topic.params[0].nested.tag);
      event.topic.params[0].nested.tag = "mutated-by-listener";
    });

    input.nested.tag = "mutated-by-caller";
    input.list.push(3);
    input.at.setTime(9999);
    input.bytes[0] = 77;

    engine.sync("bump", []);

    expect(receivedParams).toEqual([
      { nested: { tag: "orig" }, list: [1, 2], at: 1000, bytes: [1, 2] },
      { nested: { tag: "orig" }, list: [1, 2], at: 1000, bytes: [1, 2] },
    ]);
    expect(eventTags).toEqual(["orig", "orig"]);
  });
});

describe("deduplication, coalescing, and table indexing", () => {
  test("delivers initial snapshot, skips unchanged updates, and deduplicates per subscription", () => {
    let rows = ["a"];
    let other = ["x"];
    const engine = new SyncEngine({
      queries: {
        rows: { tables: ["rows"], run: () => [...rows] },
        other: { tables: ["other"], run: () => [...other] },
      },
      mutations: {
        setRows: {
          tables: ["rows"],
          run: (next: string[]) => {
            rows = next;
          },
        },
        setOther: {
          tables: ["other"],
          run: (next: string[]) => {
            other = next;
          },
        },
      },
    });

    const first: string[][] = [];
    const shared: string[] = [];
    const sharedListener = ({ topic, value }: ListenerEvent<Topic, string[]>) => {
      shared.push(`${topic.name}:${value.join(",")}`);
    };

    using _unsubFirst = engine.subscribe({ name: "rows", params: [] }, ({ value }) => {
      first.push(value);
    });
    engine.sync("setRows", [["a"]]);
    expect(first).toEqual([["a"]]);

    using _unsubSharedRows = engine.subscribe({ name: "rows", params: [] }, sharedListener);
    using _unsubSharedOther = engine.subscribe({ name: "other", params: [] }, sharedListener);
    expect(shared).toEqual(["rows:a", "other:x"]);

    // Updating `rows` to same value does not re-send to sharedListener even after `other` delivered.
    engine.sync("setRows", [["a"]]);
    engine.sync("setOther", [["x"]]);
    expect(shared).toEqual(["rows:a", "other:x"]);

    engine.sync("setRows", [["b"]]);
    engine.sync("setOther", [["x"]]);
    expect(first).toEqual([["a"], ["b"]]);
    expect(shared).toEqual(["rows:a", "other:x", "rows:b"]);
  });

  test("handles cyclic query results without crashing deduplication", () => {
    let version = 1;
    const engine = new SyncEngine({
      queries: {
        cyclic: {
          tables: ["c"],
          run: () => {
            const node: { version: number; self?: unknown } = { version };
            node.self = node;
            return node;
          },
        },
      },
      mutations: {
        set: {
          tables: ["c"],
          run: (next: number) => {
            version = next;
          },
        },
      },
    });

    const versions: number[] = [];
    using _sub = engine.subscribe({ name: "cyclic", params: [] }, ({ value }) => {
      versions.push(value.version);
    });
    engine.sync("set", [1]);
    engine.sync("set", [2]);
    expect(versions).toEqual([1, 2]);
  });

  test("coalesces equivalent topics to one query run per sync and skips unrelated tables", () => {
    let offset = 0;
    let queryRuns = 0;
    let otherRuns = 0;
    const engine = new SyncEngine({
      queries: {
        numbers: {
          tables: ["numbers"],
          run: (filter: { a: number; b: number }) => {
            queryRuns += 1;
            return filter.a + filter.b + offset;
          },
        },
        other: {
          tables: ["other"],
          run: () => {
            otherRuns += 1;
            return 0;
          },
        },
      },
      mutations: {
        bump: {
          tables: ["numbers"],
          run: () => {
            offset += 1;
          },
        },
      },
    });

    const first: number[] = [];
    const second: number[] = [];
    const unsub1 = engine.subscribe({ name: "numbers", params: [{ a: 1, b: 2 }] }, ({ value }) => {
      first.push(value);
    });
    const unsub2 = engine.subscribe({ name: "numbers", params: [{ b: 2, a: 1 }] }, ({ value }) => {
      second.push(value);
    });
    const unsubOther = engine.subscribe({ name: "other", params: [] }, () => {});

    expect(queryRuns).toBe(2); // initial snapshot per subscribe
    expect(otherRuns).toBe(1);

    engine.sync("bump", []);
    expect(queryRuns).toBe(3); // single shared evaluation for both equivalent topics
    expect(otherRuns).toBe(1);
    expect(first).toEqual([3, 4]);
    expect(second).toEqual([3, 4]);

    unsub1();
    unsub1(); // idempotent
    engine.sync("bump", []);
    expect(queryRuns).toBe(4);
    expect(first).toEqual([3, 4]);
    expect(second).toEqual([3, 4, 5]);

    unsub2();
    engine.sync("bump", []);
    expect(queryRuns).toBe(4); // evicted topic does not execute
    unsubOther();
  });
});

describe("execution ordering, lifecycle, and error seam", () => {
  test("runs mutation, query, and listener synchronously without awaiting async listeners", async () => {
    const order: string[] = [];
    let version = 0;
    let asyncDone = false;
    const engine = new SyncEngine({
      queries: {
        version: {
          tables: ["v"],
          run: () => {
            order.push("query");
            return version;
          },
        },
      },
      mutations: {
        inc: {
          tables: ["v"],
          run: () => {
            order.push("mutation");
            version += 1;
          },
        },
      },
    });

    using _syncSub = engine.subscribe({ name: "version", params: [] }, () => {
      order.push("listener");
    });
    using _asyncSub = engine.subscribe({ name: "version", params: [] }, async () => {
      await Promise.resolve();
      asyncDone = true;
    });
    asyncDone = false;

    engine.sync("inc", []);
    expect(order).toEqual(["query", "listener", "query", "mutation", "query", "listener"]);
    expect(asyncDone).toBe(false);

    await Promise.resolve();
    expect(asyncDone).toBe(true);
  });

  test("honors sibling unsubscription during delivery", () => {
    let n = 0;
    const engine = new SyncEngine({
      queries: { value: { tables: ["v"], run: () => n } },
      mutations: {
        inc: {
          tables: ["v"],
          run: () => {
            n += 1;
          },
        },
      },
    });

    const secondEvents: number[] = [];
    let unsubSecond = () => {};
    using _first = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      if (value === 1) unsubSecond();
    });
    unsubSecond = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      secondEvents.push(value);
    });

    engine.sync("inc", []);
    expect(secondEvents).toEqual([0]);
  });

  test("throws QueryExecutionError and MutationExecutionError for thrown, returned Error, and thenable", () => {
    const returnedQueryErr = new Error("query returned");
    const returnedMutationErr = new Error("mutation returned");
    const thrownQueryErr = new Error("query threw");
    const thrownMutationErr = new Error("mutation threw");
    let queryRuns = 0;
    const engine = new SyncEngine({
      queries: {
        ok: {
          tables: ["t"],
          run: () => {
            queryRuns += 1;
            return queryRuns;
          },
        },
        returnsError: { tables: ["t"], run: () => returnedQueryErr },
        throwsError: {
          tables: ["t"],
          run: () => {
            throw thrownQueryErr;
          },
        },
        asyncQuery: { tables: ["t"], run: async () => 1 },
      },
      mutations: {
        returnsError: { tables: ["t"], run: () => returnedMutationErr },
        throwsError: {
          tables: ["t"],
          run: () => {
            throw thrownMutationErr;
          },
        },
        asyncMutation: { tables: ["t"], run: async () => 1 },
      },
    });

    const seen: number[] = [];
    using _ok = engine.subscribe({ name: "ok", params: [] }, ({ value }) => seen.push(value));
    expect(queryRuns).toBe(1);

    for (const [name, expectedCause] of [
      ["returnsError", returnedQueryErr],
      ["throwsError", thrownQueryErr],
    ] as const) {
      try {
        engine.subscribe({ name, params: [] }, () => {});
        expect.unreachable(`expected QueryExecutionError for ${name}`);
      } catch (error) {
        expect(error).toBeInstanceOf(QueryExecutionError);
        expect((error as QueryExecutionError).query).toBe(name);
        expect((error as Error).cause).toBe(expectedCause);
      }
    }

    try {
      engine.subscribe({ name: "asyncQuery", params: [] }, () => {});
      expect.unreachable("expected QueryExecutionError for asyncQuery");
    } catch (error) {
      expect(error).toBeInstanceOf(QueryExecutionError);
      expect((error as Error).cause).toBeInstanceOf(TypeError);
    }

    for (const [name, expectedCause] of [
      ["returnsError", returnedMutationErr],
      ["throwsError", thrownMutationErr],
    ] as const) {
      try {
        engine.sync(name, []);
        expect.unreachable(`expected MutationExecutionError for ${name}`);
      } catch (error) {
        expect(error).toBeInstanceOf(MutationExecutionError);
        expect((error as MutationExecutionError).mutation).toBe(name);
        expect((error as Error).cause).toBe(expectedCause);
      }
    }

    try {
      void engine.sync("asyncMutation", []);
      expect.unreachable("expected MutationExecutionError for asyncMutation");
    } catch (error) {
      expect(error).toBeInstanceOf(MutationExecutionError);
      expect((error as Error).cause).toBeInstanceOf(TypeError);
    }

    // No mutation failure triggered any query evaluation or listener delivery.
    expect(queryRuns).toBe(1);
    expect(seen).toEqual([1]);
  });

  test("keeps query phase atomic when a topic fails during sync", () => {
    let failSecond = false;
    let value = 0;
    const engine = new SyncEngine({
      queries: {
        first: { tables: ["t"], run: () => value },
        second: {
          tables: ["t"],
          run: () => {
            if (failSecond) throw new Error("boom");
            return value;
          },
        },
      },
      mutations: {
        inc: {
          tables: ["t"],
          run: () => {
            value += 1;
          },
        },
      },
    });

    const firstEvents: number[] = [];
    using _a = engine.subscribe({ name: "first", params: [] }, ({ value: v }) =>
      firstEvents.push(v),
    );
    using _b = engine.subscribe({ name: "second", params: [] }, () => {});

    failSecond = true;
    expect(() => engine.sync("inc", [])).toThrow(QueryExecutionError);
    expect(firstEvents).toEqual([0]);
  });

  test("rolls back failed initial listener and isolates sibling listener throws during sync", () => {
    let n = 0;
    let queryRuns = 0;
    let throwCount = 0;
    const engine = new SyncEngine({
      queries: {
        value: {
          tables: ["v"],
          run: () => {
            queryRuns += 1;
            return n;
          },
        },
      },
      mutations: {
        inc: {
          tables: ["v"],
          run: () => {
            n += 1;
          },
        },
      },
    });

    const initialError = new Error("initial fail");
    expect(() =>
      engine.subscribe({ name: "value", params: [] }, () => {
        throw initialError;
      }),
    ).toThrow(initialError);

    const runsAfterRollback = queryRuns;
    engine.sync("inc", []);
    expect(queryRuns).toBe(runsAfterRollback);

    const delivered: number[] = [];
    const singleErr = new Error("single fail");
    const secondErr = new Error("second fail");
    using _bad1 = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      if (value > 1 && throwCount >= 1) throw singleErr;
    });
    using _bad2 = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      if (value > 1 && throwCount >= 2) throw secondErr;
    });
    using _good = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      delivered.push(value);
    });

    throwCount = 1;
    expect(() => engine.sync("inc", [])).toThrow(singleErr);
    expect(delivered).toEqual([1, 2]);

    throwCount = 2;
    try {
      engine.sync("inc", []);
      expect.unreachable("expected AggregateError");
    } catch (error) {
      expect(error).toBeInstanceOf(AggregateError);
      expect((error as AggregateError).errors).toEqual([singleErr, secondErr]);
    }
    expect(delivered).toEqual([1, 2, 3]);
  });

  test("drains re-entrant sync calls in monotonic order", () => {
    let n = 0;
    const engine = new SyncEngine({
      queries: { value: { tables: ["v"], run: () => n } },
      mutations: {
        set: {
          tables: ["v"],
          run: (next: number) => {
            n = next;
          },
        },
      },
    });

    const observerA: number[] = [];
    const observerB: number[] = [];
    using _a = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      observerA.push(value);
      if (value === 1) engine.sync("set", [2]);
    });
    using _b = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      observerB.push(value);
    });

    engine.sync("set", [1]);
    expect(observerA).toEqual([0, 1, 2]);
    expect(observerB).toEqual([0, 1, 2]);
  });

  function createSetEngine(failQueryAt?: number) {
    let n = 0;
    return new SyncEngine({
      queries: {
        value: { tables: ["v"], run: () => n },
        guarded: {
          tables: ["v"],
          run: () => {
            if (n === failQueryAt) throw new Error(`query failed at ${n}`);
            return n;
          },
        },
      },
      mutations: {
        set: {
          tables: ["v"],
          run: (next: number) => {
            n = next;
          },
        },
      },
    });
  }

  test("drains re-entrant sync before reporting a listener failure", () => {
    const engine = createSetEngine();
    const listenerError = new Error("listener failed at 1");
    const healthy: number[] = [];

    using _writer = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      if (value === 1) engine.sync("set", [2]);
    });
    using _thrower = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      if (value === 1) throw listenerError;
    });
    using _healthy = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      healthy.push(value);
    });

    expect(() => engine.sync("set", [1])).toThrow(listenerError);
    expect(healthy).toEqual([0, 1, 2]);

    engine.sync("set", [3]);
    expect(healthy).toEqual([0, 1, 2, 3]);
  });

  test("aggregates listener failures from all batches in delivery order", () => {
    const engine = createSetEngine();
    const first = new Error("first batch");
    const second = new Error("second batch");

    using _writer = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      if (value === 1) engine.sync("set", [2]);
    });
    using _thrower = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      if (value === 1) throw first;
      if (value === 2) throw second;
    });

    try {
      engine.sync("set", [1]);
      expect.unreachable("expected AggregateError");
    } catch (error) {
      expect(error).toBeInstanceOf(AggregateError);
      expect((error as AggregateError).errors).toEqual([first, second]);
    }
  });

  test("rethrows a follow-up query failure unchanged when no listener failed", () => {
    const engine = createSetEngine(2);
    const guarded: number[] = [];

    using _writer = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      if (value === 1) engine.sync("set", [2]);
    });
    using _guarded = engine.subscribe({ name: "guarded", params: [] }, ({ value }) => {
      guarded.push(value);
    });

    expect(() => engine.sync("set", [1])).toThrow(QueryExecutionError);
    expect(guarded).toEqual([0, 1]);
  });

  test("reports listener failures before a follow-up query failure and delivers no partial batch", () => {
    const engine = createSetEngine(2);
    const listenerError = new Error("listener failed at 1");
    const healthy: number[] = [];

    using _writer = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      if (value === 1) engine.sync("set", [2]);
    });
    using _thrower = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      if (value === 1) throw listenerError;
    });
    using _healthy = engine.subscribe({ name: "value", params: [] }, ({ value }) => {
      healthy.push(value);
    });
    using _guarded = engine.subscribe({ name: "guarded", params: [] }, () => {});

    try {
      engine.sync("set", [1]);
      expect.unreachable("expected AggregateError");
    } catch (error) {
      expect(error).toBeInstanceOf(AggregateError);
      const [first, last] = (error as AggregateError).errors;
      expect(first).toBe(listenerError);
      expect(last).toBeInstanceOf(QueryExecutionError);
    }
    // Batch two failed in its query phase, so no listener received value 2.
    expect(healthy).toEqual([0, 1]);
  });
});
