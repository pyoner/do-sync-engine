import { makeSyncEngine } from "@do-sync-engine/core";
import { Effect } from "effect";
import { DurableObjectWebSocket } from "@do-sync-engine/durable-object-websocket";
import { todoProtocol, type TodoMutations, type TodoQueries } from "../todo-protocol";
import { DurableObjectSqlStorage } from "./storage";

const SCHEMA = `
  CREATE TABLE IF NOT EXISTS todos (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL,
    completed INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL DEFAULT (unixepoch())
  )
`;

function createQueries(storage: DurableObjectSqlStorage): TodoQueries {
  const allTodosSql = "SELECT id, title, completed, created_at FROM todos ORDER BY id";
  const incompleteTodosSql =
    "SELECT id, title, completed FROM todos WHERE completed = 0 ORDER BY id";
  const completedTodosSql =
    "SELECT id, title, completed FROM todos WHERE completed = 1 ORDER BY id";

  return {
    allTodos: {
      tables: storage.tables(allTodosSql),
      run: () =>
        Effect.sync(() =>
          storage.query(allTodosSql).map((row) => ({
            id: Number(row.id),
            title: String(row.title),
            completed: Number(row.completed),
            created_at: Number(row.created_at),
          })),
        ),
    },
    incompleteTodos: {
      tables: storage.tables(incompleteTodosSql),
      run: () =>
        Effect.sync(() =>
          storage.query(incompleteTodosSql).map((row) => ({
            id: Number(row.id),
            title: String(row.title),
            completed: Number(row.completed),
          })),
        ),
    },
    completedTodos: {
      tables: storage.tables(completedTodosSql),
      run: () =>
        Effect.sync(() =>
          storage.query(completedTodosSql).map((row) => ({
            id: Number(row.id),
            title: String(row.title),
            completed: Number(row.completed),
          })),
        ),
    },
  };
}

function createMutations(storage: DurableObjectSqlStorage): TodoMutations {
  const addTodoSql = "INSERT INTO todos (title) VALUES (?)";
  const toggleTodoSql = "UPDATE todos SET completed = NOT completed WHERE id = ?";
  const deleteTodoSql = "DELETE FROM todos WHERE id = ?";
  const clearCompletedSql = "DELETE FROM todos WHERE completed = 1";
  return {
    addTodo: {
      tables: storage.tables(addTodoSql),
      run: (title) => Effect.sync(() => storage.execute(addTodoSql, title)),
    },
    toggleTodo: {
      tables: storage.tables(toggleTodoSql),
      run: (id) => Effect.sync(() => storage.execute(toggleTodoSql, id)),
    },
    deleteTodo: {
      tables: storage.tables(deleteTodoSql),
      run: (id) => Effect.sync(() => storage.execute(deleteTodoSql, id)),
    },
    clearCompleted: {
      tables: storage.tables(clearCompletedSql),
      run: () => Effect.sync(() => storage.execute(clearCompletedSql)),
    },
  };
}

export class TodoStore extends DurableObjectWebSocket<Env, typeof todoProtocol> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(
      ctx,
      env,
      todoProtocol,
      Effect.suspend(() => {
        ctx.storage.sql.exec(SCHEMA);
        const storage = new DurableObjectSqlStorage(ctx.storage.sql);
        return makeSyncEngine<WebSocket, TodoQueries, TodoMutations>({
          queries: createQueries(storage),
          mutations: createMutations(storage),
        });
      }),
    );
  }
}
