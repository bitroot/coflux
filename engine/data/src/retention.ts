// Logs and metrics are kept for a fixed time after they arrive, then deleted,
// oldest first. Rows are appended in arrival order, so the oldest are at the
// start of the rowid, and deleting walks it in batches rather than needing an
// index on `created_at`. Each batch is its own transaction, so that retention
// never holds up writes for long.

import type { Sql } from "@coflux/core";
import { DAY_MS } from "./logs.ts";

const BATCH = 1000;

// Deletes a batch of the oldest rows that arrived before `cutoff`. A row that
// arrived out of order (if the clock went back) only delays the ones after it.
function deleteBatch(sql: Sql, table: "messages" | "metrics", cutoff: number): number {
  return sql.transaction(
    () =>
      sql.all(
        `DELETE FROM ${table}
         WHERE id IN (SELECT id FROM ${table} ORDER BY id LIMIT ${BATCH}) AND created_at < ?
         RETURNING id`,
        cutoff,
      ).length,
  );
}

// A template whose `used_at` is a day older than the cutoff has no messages
// left, since `used_at` is refreshed whenever it's a day old.
function deleteTemplates(sql: Sql, cutoff: number): number {
  return sql.transaction(
    () =>
      sql.all(
        `DELETE FROM templates
         WHERE id IN (SELECT id FROM templates WHERE used_at < ? LIMIT ${BATCH})
         RETURNING id`,
        cutoff - DAY_MS,
      ).length,
  );
}

// Deletes up to `limit` batches of what's past `maxAgeMs`, and returns whether
// there's more to do.
export function retain(sql: Sql, now: number, maxAgeMs: number, limit: number): boolean {
  const cutoff = now - maxAgeMs;
  let batches = 0;
  for (const table of ["messages", "metrics"] as const) {
    while (deleteBatch(sql, table, cutoff) > 0) {
      if (++batches >= limit) return true;
    }
  }
  // Only once the messages have gone, so that none are left without theirs.
  while (deleteTemplates(sql, cutoff) > 0) {
    if (++batches >= limit) return true;
  }
  return false;
}
