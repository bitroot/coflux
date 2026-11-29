import type { Sql } from "../host.ts";

// Migrations ship as code, so a host needs no filesystem to read them from.
// They run whenever an engine starts, so each project's database is brought up
// to date the first time it's opened after an upgrade.
export function migrate(sql: Sql, migrations: readonly string[]): void {
  sql.script(
    "CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL) STRICT",
  );
  const row = sql.get<{ version: number }>(
    "SELECT version FROM schema_version",
  );
  const current = row?.version ?? 0;
  if (current > migrations.length) {
    throw new Error(
      `database is at version ${current}, newer than this engine (${migrations.length})`,
    );
  }
  if (current === migrations.length) return;

  sql.transaction(() => {
    for (const migration of migrations.slice(current)) sql.script(migration);
    sql.run("DELETE FROM schema_version");
    sql.run("INSERT INTO schema_version (version) VALUES (?)", migrations.length);
  });
}
