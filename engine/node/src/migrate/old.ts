// Reading a project's data as the Elixir server left it: 0.12.0's, or the
// unreleased shape that followed it, which renamed columns and added some.
// Only ever read, so a failed migration leaves it as it was.

import { existsSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync, type SQLOutputValue } from "node:sqlite";

export type Row = Record<string, SQLOutputValue>;

export class OldDb {
  private readonly db: DatabaseSync;
  private readonly columnCache = new Map<string, Set<string>>();
  private readonly statements = new Map<string, ReturnType<DatabaseSync["prepare"]>>();

  constructor(readonly path: string) {
    this.db = new DatabaseSync(path, { readOnly: true });
  }

  private prepare(sql: string) {
    let statement = this.statements.get(sql);
    if (!statement) {
      statement = this.db.prepare(sql);
      this.statements.set(sql, statement);
    }
    return statement;
  }

  all<T = Row>(sql: string, ...params: (number | string | null)[]): T[] {
    return this.prepare(sql).all(...params) as T[];
  }

  get<T = Row>(sql: string, ...params: (number | string | null)[]): T | undefined {
    return this.prepare(sql).get(...params) as T | undefined;
  }

  columns(table: string): Set<string> {
    let found = this.columnCache.get(table);
    if (!found) {
      const rows = this.all<{ name: string }>(`SELECT name FROM pragma_table_info('${table}')`);
      found = new Set(rows.map((r) => r.name));
      this.columnCache.set(table, found);
    }
    return found;
  }

  has(table: string): boolean {
    return this.columns(table).size > 0;
  }

  // The column by whichever name this database has it under, or a stand-in
  // for one it doesn't have, as an expression for a SELECT.
  column(table: string, names: string[], fallback = "NULL"): string {
    const name = names.find((n) => this.columns(table).has(n));
    return name ?? fallback;
  }

  close(): void {
    this.statements.clear();
    this.db.close();
  }
}

// What's in a project's directory from before: its epochs, oldest first, with
// the active one last, and the stores beside them.
export interface OldProject {
  epochs: string[];
  admin: string | null;
  logs: string[];
  metrics: string[];
}

function epochFiles(dir: string, name: string): string[] {
  const rotated = join(dir, name);
  const files = existsSync(rotated)
    ? readdirSync(rotated)
        .filter((f) => f.endsWith(".sqlite"))
        // Named for when they were rotated, so by name is by age.
        .sort()
        .map((f) => join(rotated, f))
    : [];
  const active = join(dir, `${name}.sqlite`);
  return existsSync(active) ? [...files, active] : files;
}

export function findOld(dir: string): OldProject | null {
  if (!existsSync(join(dir, "orchestration.sqlite"))) return null;
  const admin = join(dir, "admin.sqlite");
  return {
    epochs: epochFiles(dir, "orchestration"),
    admin: existsSync(admin) ? admin : null,
    logs: epochFiles(dir, "logs"),
    metrics: epochFiles(dir, "metrics"),
  };
}

export const hex = (value: unknown): string | null =>
  value instanceof Uint8Array ? Buffer.from(value).toString("hex") : null;
