import { SyncEngine } from "@do-sync-engine/core";
import { DurableObjectWebSocket } from "@do-sync-engine/durable-object-websocket";
import { createAdapter } from "@do-sync-engine/sql-regex-adapter";
import type { Todo, TodoMutations, TodoQueries, TodoSummary } from "../todo-protocol";

const SCHEMA = `
  CREATE TABLE IF NOT EXISTS todos (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL,
    completed INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL DEFAULT (unixepoch())
  )
`;

export class TodoStore extends DurableObjectWebSocket<Env, TodoQueries, TodoMutations> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env, () => {
      ctx.storage.sql.exec(SCHEMA);
      const sql = createAdapter(ctx.storage.sql);
      return new SyncEngine({
        queries: {
          allTodos: sql.query<[], Todo>(
            "SELECT id, title, completed, created_at FROM todos ORDER BY id",
          ),
          incompleteTodos: sql.query<[], TodoSummary>(
            "SELECT id, title, completed FROM todos WHERE completed = 0 ORDER BY id",
          ),
          completedTodos: sql.query<[], TodoSummary>(
            "SELECT id, title, completed FROM todos WHERE completed = 1 ORDER BY id",
          ),
        },
        mutations: {
          addTodo: sql.mutation<[string]>("INSERT INTO todos (title) VALUES (?)"),
          toggleTodo: sql.mutation<[number]>(
            "UPDATE todos SET completed = NOT completed WHERE id = ?",
          ),
          deleteTodo: sql.mutation<[number]>("DELETE FROM todos WHERE id = ?"),
          clearCompleted: sql.mutation<[]>("DELETE FROM todos WHERE completed = 1"),
        },
      });
    });
  }
}
