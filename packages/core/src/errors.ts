export class UnknownQueryError extends Error {
  override readonly name = "UnknownQueryError";
  readonly query: string;

  constructor(query: string) {
    super(`Unknown query: ${query}`);
    this.query = query;
  }
}

export class UnknownMutationError extends Error {
  override readonly name = "UnknownMutationError";
  readonly mutation: string;

  constructor(mutation: string) {
    super(`Unknown mutation: ${mutation}`);
    this.mutation = mutation;
  }
}

export class QueryExecutionError extends Error {
  override readonly name = "QueryExecutionError";
  readonly query: string;

  constructor(query: string, options?: ErrorOptions) {
    super(`Query execution failed: ${query}`, options);
    this.query = query;
  }
}

export class MutationExecutionError extends Error {
  override readonly name = "MutationExecutionError";
  readonly mutation: string;

  constructor(mutation: string, options?: ErrorOptions) {
    super(`Mutation execution failed: ${mutation}`, options);
    this.mutation = mutation;
  }
}
