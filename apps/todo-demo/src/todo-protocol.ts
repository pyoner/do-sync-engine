import { Schema } from "effect";
import {
  createProtocol,
  type ProtocolMutations,
  type ProtocolQueries,
} from "@do-sync-engine/durable-object-websocket/protocol";

export const TODO_WS_PATH = "/api/todos";

export const TodoSummarySchema = Schema.Struct({
  id: Schema.Number,
  title: Schema.String,
  completed: Schema.Number,
});

export const TodoSchema = Schema.Struct({
  ...TodoSummarySchema.fields,
  created_at: Schema.Number,
});

export type Todo = typeof TodoSchema.Type;
export type TodoSummary = typeof TodoSummarySchema.Type;

export const todoProtocol = createProtocol({
  queries: {
    allTodos: { result: Schema.Array(TodoSchema) },
    incompleteTodos: { result: Schema.Array(TodoSummarySchema) },
    completedTodos: { result: Schema.Array(TodoSummarySchema) },
  },
  mutations: {
    addTodo: { params: Schema.Tuple([Schema.String]) },
    toggleTodo: { params: Schema.Tuple([Schema.Number]) },
    deleteTodo: { params: Schema.Tuple([Schema.Number]) },
    clearCompleted: {},
  },
});

export type TodoQueries = ProtocolQueries<typeof todoProtocol>;
export type TodoMutations = ProtocolMutations<typeof todoProtocol>;
