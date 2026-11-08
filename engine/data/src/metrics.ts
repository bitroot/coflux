// Metric points: what workers send, how they're stored, and how they're read.

import type { Sql, SqlValue } from "@coflux/core";
import { FLOAT, type Json, type JsonObject, formatCursor, parseCursor } from "./http.ts";

export interface MetricEntry {
  executionId: string;
  workspaceId: string;
  key: string;
  value: number;
  at: number;
}

export interface MetricInput extends MetricEntry {
  runId: string;
}

// By execution if one's given, otherwise by run.
export interface MetricQuery {
  run: string | null;
  execution: string | null;
  workspaces: readonly string[] | null;
  keys: readonly string[] | null;
  after: string | undefined;
  limit: number;
  // The newest point to include, by id, for a stream's history.
  through?: number | null;
}

const isString = (value: Json | undefined): value is string => typeof value === "string";
const isNumber = (value: Json | undefined): value is number =>
  typeof value === "number" && Number.isFinite(value);

export function parseEntries(entries: Json | undefined): MetricInput[] | [string, string] {
  if (entries === undefined || entries === null) return ["entries", "required"];
  if (!Array.isArray(entries)) return ["entries", "must be an array"];
  const inputs: MetricInput[] = [];
  for (const entry of entries) {
    if (typeof entry !== "object" || entry === null || Array.isArray(entry)) {
      return ["entries", "invalid entry structure"];
    }
    const { runId, executionId, workspaceId, key, value, at } = entry;
    if (
      !isString(runId) ||
      !isString(executionId) ||
      !isString(workspaceId) ||
      !isString(key) ||
      !isNumber(value) ||
      !isNumber(at)
    ) {
      return ["entries", "invalid entry structure"];
    }
    inputs.push({ runId, executionId, workspaceId, key, value, at });
  }
  return inputs;
}

export function insertMetrics(sql: Sql, inputs: MetricInput[], now: number): void {
  sql.transaction(() => {
    for (const input of inputs) {
      sql.run(
        `INSERT INTO metrics (run_id, execution_id, workspace_id, key, value, at, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        input.runId,
        input.executionId,
        input.workspaceId,
        input.key,
        input.value,
        input.at,
        now,
      );
    }
  });
}

export function queryMetrics(
  sql: Sql,
  query: MetricQuery,
): { entries: MetricEntry[]; cursor: string | null } {
  const none = { entries: [], cursor: null };
  if (query.workspaces?.length === 0) return none;
  const conditions: string[] = [];
  const params: SqlValue[] = [];
  if (query.execution !== null) {
    conditions.push("execution_id = ?");
    params.push(query.execution);
  } else if (query.run !== null) {
    conditions.push("run_id = ?");
    params.push(query.run);
  } else {
    return none;
  }
  if (query.workspaces !== null) {
    conditions.push("workspace_id IN (SELECT value FROM json_each(?))");
    params.push(JSON.stringify(query.workspaces));
  }
  if (query.keys !== null && query.keys.length > 0) {
    conditions.push("key IN (SELECT value FROM json_each(?))");
    params.push(JSON.stringify(query.keys));
  }
  const after = parseCursor(query.after, FLOAT);
  if (after) {
    conditions.push("(at, id) > (?, ?)");
    params.push(after.position, after.id);
  }
  if (query.through != null) {
    conditions.push("id <= ?");
    params.push(query.through);
  }
  const rows = sql.all<{
    id: number;
    execution_id: string;
    workspace_id: string;
    key: string;
    value: number;
    at: number;
  }>(
    `SELECT id, execution_id, workspace_id, key, value, at
     FROM metrics
     WHERE ${conditions.join(" AND ")}
     ORDER BY at, id
     LIMIT ?`,
    ...params,
    query.limit,
  );
  const last = rows.at(-1);
  return {
    entries: rows.map((row) => ({
      executionId: row.execution_id,
      workspaceId: row.workspace_id,
      key: row.key,
      value: row.value,
      at: row.at,
    })),
    cursor: last ? formatCursor(last.at, last.id) : null,
  };
}

export const metricJson = (entry: MetricEntry): JsonObject => ({
  executionId: entry.executionId,
  workspaceId: entry.workspaceId,
  key: entry.key,
  value: entry.value,
  at: entry.at,
});
