// Logs and metrics, from their epochs. The tables are as they were, apart from a
// template's hash, which the engine keeps as hex. What retention would delete
// straight away isn't copied.

import { sha256 } from "@coflux/core";
import { SqliteStore } from "@coflux/data";
import type { NodeSql } from "../sql.ts";
import { OldDb } from "./old.ts";

const BATCH = 5000;

export function migrateTelemetry(
  sql: NodeSql,
  logs: string[],
  metrics: string[],
  cutoff: number,
  now: number,
): { messages: number; points: number } {
  new SqliteStore(sql);
  let messages = 0;
  let points = 0;
  const templates = new Map<string, number>();
  for (const path of logs) {
    const db = new OldDb(path);
    try {
      const ids = new Map<number, number>();
      sql.transaction(() => {
        for (const { id, template } of db.all<{ id: number; template: string }>(
          "SELECT id, template FROM templates",
        )) {
          const hash = sha256(template);
          let engineId = templates.get(hash);
          if (engineId === undefined) {
            engineId = sql.get<{ id: number }>(
              `INSERT INTO templates (hash, template, used_at) VALUES (?, ?, ?)
               ON CONFLICT (hash) DO UPDATE SET used_at = excluded.used_at RETURNING id`,
              hash,
              template,
              now,
            )!.id;
            templates.set(hash, engineId);
          }
          ids.set(id, engineId);
        }
      });
      for (let after = 0; ; ) {
        const rows = db.all<{
          id: number;
          run_id: string;
          execution_id: string;
          workspace_id: string;
          timestamp: number;
          level: number;
          template_id: number | null;
          values_json: string | null;
          created_at: number;
        }>(
          "SELECT * FROM messages WHERE id > ? AND created_at >= ? ORDER BY id LIMIT ?",
          after,
          cutoff,
          BATCH,
        );
        if (rows.length === 0) break;
        sql.transaction(() => {
          for (const row of rows) {
            sql.run(
              `INSERT INTO messages (run_id, execution_id, workspace_id, timestamp, level,
                 template_id, values_json, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
              row.run_id,
              row.execution_id,
              row.workspace_id,
              row.timestamp,
              row.level,
              row.template_id === null ? null : (ids.get(row.template_id) ?? null),
              row.values_json,
              row.created_at,
            );
          }
        });
        messages += rows.length;
        after = rows.at(-1)!.id;
      }
    } finally {
      db.close();
    }
  }
  for (const path of metrics) {
    const db = new OldDb(path);
    try {
      for (let after = 0; ; ) {
        const rows = db.all<{
          id: number;
          run_id: string;
          execution_id: string;
          workspace_id: string;
          key: string;
          value: number;
          at: number;
          created_at: number;
        }>(
          "SELECT * FROM metrics WHERE id > ? AND created_at >= ? ORDER BY id LIMIT ?",
          after,
          cutoff,
          BATCH,
        );
        if (rows.length === 0) break;
        sql.transaction(() => {
          for (const row of rows) {
            sql.run(
              `INSERT INTO metrics (run_id, execution_id, workspace_id, key, value, at, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)`,
              row.run_id,
              row.execution_id,
              row.workspace_id,
              row.key,
              row.value,
              row.at,
              row.created_at,
            );
          }
        });
        points += rows.length;
        after = rows.at(-1)!.id;
      }
    } finally {
      db.close();
    }
  }
  return { messages, points };
}
