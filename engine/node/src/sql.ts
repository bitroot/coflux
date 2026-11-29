import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import type { Sql, SqlValue } from "@coflux/core";

// Limits kept to what the strictest SQLite hosts allow, so that what works here
// works anywhere. No project has any use for going over them.
const MAX_PARAMS = 100;
const MAX_STATEMENT_BYTES = 100 * 1024;
const MAX_LIKE_PATTERN_BYTES = 50;
const REFUSED = /^\s*(BEGIN|COMMIT|ROLLBACK|END|SAVEPOINT|RELEASE)\b/i;

export class NodeSql implements Sql {
  private readonly db: DatabaseSync;
  private readonly statements = new Map<string, ReturnType<DatabaseSync["prepare"]>>();
  private depth = 0;

  constructor(path: string) {
    this.db = new DatabaseSync(path, { limits: { likePatternLength: MAX_LIKE_PATTERN_BYTES } });
    this.db.exec("PRAGMA journal_mode = WAL");
    this.db.exec("PRAGMA foreign_keys = ON");
    this.db.exec("PRAGMA synchronous = NORMAL");
  }

  private prepare(sql: string, params: SqlValue[]) {
    if (REFUSED.test(sql)) {
      throw new Error("use Sql.transaction instead of transaction statements");
    }
    if (/^\s*ATTACH\b/i.test(sql)) throw new Error("not authorized: ATTACH");
    if (params.length > MAX_PARAMS) throw new Error("too many SQL variables");
    if (sql.length > MAX_STATEMENT_BYTES) throw new Error("statement too long");
    let statement = this.statements.get(sql);
    if (!statement) {
      statement = this.db.prepare(sql);
      this.statements.set(sql, statement);
    }
    return statement;
  }

  all<T>(sql: string, ...params: SqlValue[]): T[] {
    const rows = this.prepare(sql, params).all(...(params as SQLInputValue[]));
    return rows as T[];
  }

  get<T>(sql: string, ...params: SqlValue[]): T | undefined {
    return this.prepare(sql, params).get(...(params as SQLInputValue[])) as T | undefined;
  }

  run(sql: string, ...params: SqlValue[]): void {
    this.prepare(sql, params).run(...(params as SQLInputValue[]));
  }

  script(sql: string): void {
    this.db.exec(sql);
  }

  transaction<T>(fn: () => T): T {
    const depth = this.depth++;
    const name = `t${depth}`;
    this.db.exec(depth === 0 ? "BEGIN IMMEDIATE" : `SAVEPOINT ${name}`);
    try {
      const result = fn();
      this.db.exec(depth === 0 ? "COMMIT" : `RELEASE ${name}`);
      return result;
    } catch (error) {
      this.db.exec(depth === 0 ? "ROLLBACK" : `ROLLBACK TO ${name}; RELEASE ${name}`);
      throw error;
    } finally {
      this.depth--;
    }
  }

  // What's in use: SQLite keeps pages it frees for reuse rather than shrinking.
  size(): number {
    const { size } = this.get<{ size: number }>(
      `SELECT (page_count - freelist_count) * page_size AS size
       FROM pragma_page_count(), pragma_freelist_count(), pragma_page_size()`,
    )!;
    return size;
  }

  rowsWritten(): null {
    return null;
  }

  close(): void {
    this.statements.clear();
    this.db.close();
  }
}
