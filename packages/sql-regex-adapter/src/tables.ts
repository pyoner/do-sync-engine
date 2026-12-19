export type SqlOperationKind = "select" | "insert" | "update" | "delete";

export class SqlAdapterError extends Error {
  override readonly name = "SqlAdapterError";

  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
  }
}

const identifier = '[A-Za-z_$][\\w$]*|"[^"]+"|`[^`]+`|\\[[^\\]]+\\]';
const tableRef = `((?:${identifier})(?:\\s*\\.\\s*(?:${identifier}))*)`;

const statementPatterns: Record<SqlOperationKind, RegExp[]> = {
  select: [new RegExp(`\\bfrom\\s+${tableRef}`, "gi"), new RegExp(`\\bjoin\\s+${tableRef}`, "gi")],
  insert: [new RegExp(`\\binsert\\s+into\\s+${tableRef}`, "i")],
  update: [new RegExp(`\\bupdate\\s+${tableRef}`, "i")],
  delete: [new RegExp(`\\bdelete\\s+from\\s+${tableRef}`, "i")],
};

function withoutSqlNoise(sql: string): string {
  return sql.replace(/--[^\r\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'/g, (match) =>
    match.replace(/[^\r\n]/g, " "),
  );
}

function classifySql(sanitized: string): SqlOperationKind | undefined {
  let depth = 0;
  let quote = "";
  for (let index = 0; index < sanitized.length; index += 1) {
    const char = sanitized[index];
    if (quote) {
      if (char === quote && sanitized[index - 1] !== "\\") quote = "";
      continue;
    }
    if (char === '"' || char === "`") {
      quote = char;
      continue;
    }
    if (char === "(") {
      depth += 1;
      continue;
    }
    if (char === ")") {
      depth -= 1;
      continue;
    }
    if (depth === 0 && /[A-Za-z]/.test(char)) {
      const match = sanitized.slice(index).match(/^(select|update|insert|delete)\b/i);
      if (match) return match[1].toLowerCase() as SqlOperationKind;
    }
  }
}

function readTableNames(sanitized: string, patterns: RegExp[]): string[] {
  const names: string[] = [];
  const ctes = new Set(
    [...sanitized.matchAll(/(?:\bwith|,)\s*(?:recursive\s+)?([A-Za-z_$][\w$]*)\s+as\s*\(/gi)].map(
      (match) => match[1]?.toLowerCase(),
    ),
  );
  for (const pattern of patterns) {
    pattern.lastIndex = 0;
    let match = pattern.exec(sanitized);
    while (match) {
      const name = match[1]
        ?.split(".")
        .map((part) => part.trim().replace(/^(?:["`[])(.*?)["`\]]$/, "$1"))
        .join(".");
      if (name && !ctes.has(name.toLowerCase()) && !names.includes(name)) names.push(name);
      if (!pattern.global) break;
      match = pattern.exec(sanitized);
    }
  }
  return names;
}

export function parseSql(sql: string): {
  readonly kind: SqlOperationKind;
  readonly tables: ReadonlySet<string>;
} {
  if (typeof sql !== "string" || sql.trim() === "") {
    throw new SqlAdapterError("SQL adapter requires a SQL string");
  }
  const sanitized = withoutSqlNoise(sql);
  const kind = classifySql(sanitized);
  if (kind === undefined) {
    throw new SqlAdapterError("SQL adapter could not read SQL table metadata");
  }
  const names = readTableNames(sanitized, statementPatterns[kind]);
  if (names.length === 0) {
    throw new SqlAdapterError("SQL adapter could not read SQL table metadata");
  }
  return { kind, tables: new Set(names) };
}

export function extractTables(sql: string): ReadonlySet<string> {
  return parseSql(sql).tables;
}
