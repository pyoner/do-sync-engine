import {
  MutationExecutionError,
  QueryExecutionError,
  UnknownMutationError,
  UnknownQueryError,
} from "./errors.ts";

export type NormalizedOperation = {
  readonly tables: ReadonlySet<string>;
  readonly target: object;
  readonly run: (...params: unknown[]) => unknown;
};

type RawOperationRecord = Record<
  string,
  {
    readonly tables: Iterable<string>;
    run(...params: never[]): unknown;
  }
>;

export function normalizeOperations(
  record: RawOperationRecord | undefined,
): Map<string, NormalizedOperation> {
  const normalized = new Map<string, NormalizedOperation>();
  if (record === undefined) return normalized;

  for (const name of Object.keys(record)) {
    const definition = record[name];
    if (definition === undefined) continue;
    normalized.set(name, {
      tables: new Set(definition.tables),
      target: definition,
      run: definition.run as (...params: unknown[]) => unknown,
    });
  }
  return normalized;
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return (
    (typeof value === "object" || typeof value === "function") &&
    value !== null &&
    typeof (value as { then?: unknown }).then === "function"
  );
}

function suppressUnhandledRejection(thenable: PromiseLike<unknown>): void {
  void thenable.then(undefined, () => {});
}

export function runQuery(
  queries: ReadonlyMap<string, NormalizedOperation>,
  name: string,
  params: readonly unknown[],
): unknown {
  const op = queries.get(name);
  if (op === undefined) throw new UnknownQueryError(name);

  let result: unknown;
  try {
    result = Reflect.apply(op.run, op.target, params);
  } catch (cause) {
    throw new QueryExecutionError(name, { cause });
  }

  if (result instanceof Error) {
    throw new QueryExecutionError(name, { cause: result });
  }
  if (isThenable(result)) {
    suppressUnhandledRejection(result);
    throw new QueryExecutionError(name, {
      cause: new TypeError("Query.run must be synchronous"),
    });
  }
  return result;
}

export function runMutation(
  mutations: ReadonlyMap<string, NormalizedOperation>,
  name: string,
  params: readonly unknown[],
): { readonly tables: ReadonlySet<string>; readonly result: unknown } {
  const op = mutations.get(name);
  if (op === undefined) throw new UnknownMutationError(name);

  let result: unknown;
  try {
    result = Reflect.apply(op.run, op.target, params);
  } catch (cause) {
    throw new MutationExecutionError(name, { cause });
  }

  if (result instanceof Error) {
    throw new MutationExecutionError(name, { cause: result });
  }
  if (isThenable(result)) {
    suppressUnhandledRejection(result);
    throw new MutationExecutionError(name, {
      cause: new TypeError("Mutation.run must be synchronous"),
    });
  }
  return { tables: op.tables, result };
}
