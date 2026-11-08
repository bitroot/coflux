// Log messages: what workers send, how they're stored, and how they're read.

import { type Sql, type SqlValue, sha256 } from "@coflux/core";
import { INTEGER, type Json, type JsonObject, formatCursor, parseCursor } from "./http.ts";

export interface LogEntry {
  executionId: string;
  workspaceId: string;
  timestamp: number;
  level: number;
  template: string | null;
  values: JsonObject;
}

export interface LogInput extends LogEntry {
  runId: string;
}

export interface LogQuery {
  run: string;
  execution: string | null;
  workspaces: readonly string[] | null;
  after: string | undefined;
  limit: number;
  // The newest message to include, by id, for a stream's history.
  through?: number | null;
}

export const DAY_MS = 24 * 60 * 60 * 1000;

const isObject = (value: Json | undefined): value is JsonObject =>
  typeof value === "object" && value !== null && !Array.isArray(value);
const isString = (value: Json | undefined): value is string => typeof value === "string";
const isInteger = (value: Json | undefined): value is number => Number.isInteger(value);

// Values are checked for shape and stored as they came, as before.
function validReference(ref: Json): boolean {
  if (!isObject(ref)) return false;
  switch (ref["type"]) {
    case "execution":
      return isString(ref["executionId"]);
    case "asset":
      return (
        (isString(ref["assetId"]) || isInteger(ref["assetId"])) &&
        (isString(ref["name"]) || ref["name"] === null) &&
        isInteger(ref["totalCount"]) &&
        isInteger(ref["totalSize"])
      );
    case "fragment":
      return (
        isString(ref["format"]) &&
        isString(ref["blobKey"]) &&
        isInteger(ref["size"]) &&
        isObject(ref["metadata"])
      );
    case "input":
      return isString(ref["inputId"]);
    default:
      return false;
  }
}

function validValue(value: Json): boolean {
  if (!isObject(value)) return false;
  const references = value["references"];
  if (!Array.isArray(references) || !references.every(validReference)) return false;
  if (value["type"] === "raw") return true;
  return value["type"] === "blob" && isString(value["key"]) && isInteger(value["size"]);
}

// The messages of a POST, or what's wrong with them, as `[field, reason]`.
export function parseMessages(messages: Json | undefined): LogInput[] | [string, string] {
  if (messages === undefined || messages === null) return ["messages", "required"];
  if (!Array.isArray(messages)) return ["messages", "must be an array"];
  const inputs: LogInput[] = [];
  for (const message of messages) {
    if (!isObject(message)) return ["messages", "invalid entry structure"];
    const values = "values" in message ? message["values"] : {};
    if (!isObject(values) || !Object.values(values).every(validValue)) {
      return ["values", "invalid structure"];
    }
    const { runId, executionId, workspaceId, timestamp, level } = message;
    const template = message["template"] ?? null;
    if (
      !isString(runId) ||
      !isString(executionId) ||
      !isString(workspaceId) ||
      !isInteger(timestamp) ||
      !isInteger(level) ||
      !(template === null || isString(template))
    ) {
      return ["messages", "invalid entry structure"];
    }
    inputs.push({ runId, executionId, workspaceId, timestamp, level, template, values });
  }
  return inputs;
}

// A template's id, adding it if it's new. `used_at` only moves once it's a day
// old, so a template that's used constantly isn't written constantly.
function templateId(sql: Sql, template: string, now: number): number {
  const hash = sha256(template);
  const found = sql.get<{ id: number; used_at: number }>(
    "SELECT id, used_at FROM templates WHERE hash = ?",
    hash,
  );
  if (!found) {
    return sql.get<{ id: number }>(
      "INSERT INTO templates (hash, template, used_at) VALUES (?, ?, ?) RETURNING id",
      hash,
      template,
      now,
    )!.id;
  }
  if (found.used_at < now - DAY_MS) {
    sql.run("UPDATE templates SET used_at = ? WHERE id = ?", now, found.id);
  }
  return found.id;
}

export function insertLogs(sql: Sql, inputs: LogInput[], now: number): void {
  sql.transaction(() => {
    const templates = new Map<string, number>();
    for (const input of inputs) {
      let id: number | null = null;
      if (input.template !== null) {
        id = templates.get(input.template) ?? templateId(sql, input.template, now);
        templates.set(input.template, id);
      }
      const values = Object.keys(input.values).length > 0 ? JSON.stringify(input.values) : null;
      sql.run(
        `INSERT INTO messages
           (run_id, execution_id, workspace_id, timestamp, level, template_id, values_json, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        input.runId,
        input.executionId,
        input.workspaceId,
        input.timestamp,
        input.level,
        id,
        values,
        now,
      );
    }
  });
}

export function queryLogs(
  sql: Sql,
  query: LogQuery,
): { entries: LogEntry[]; cursor: string | null } {
  if (query.workspaces?.length === 0) return { entries: [], cursor: null };
  const conditions = ["m.run_id = ?"];
  const params: SqlValue[] = [query.run];
  if (query.execution !== null) {
    conditions.push("m.execution_id = ?");
    params.push(query.execution);
  }
  if (query.workspaces !== null) {
    // One parameter however many workspaces there are.
    conditions.push("m.workspace_id IN (SELECT value FROM json_each(?))");
    params.push(JSON.stringify(query.workspaces));
  }
  const after = parseCursor(query.after, INTEGER);
  if (after) {
    conditions.push("(m.timestamp, m.id) > (?, ?)");
    params.push(after.position, after.id);
  }
  if (query.through != null) {
    conditions.push("m.id <= ?");
    params.push(query.through);
  }
  const rows = sql.all<{
    id: number;
    execution_id: string;
    workspace_id: string;
    timestamp: number;
    level: number;
    template: string | null;
    values_json: string | null;
  }>(
    `SELECT m.id, m.execution_id, m.workspace_id, m.timestamp, m.level, t.template, m.values_json
     FROM messages m
     LEFT JOIN templates t ON t.id = m.template_id
     WHERE ${conditions.join(" AND ")}
     ORDER BY m.timestamp, m.id
     LIMIT ?`,
    ...params,
    query.limit,
  );
  const last = rows.at(-1);
  return {
    entries: rows.map((row) => ({
      executionId: row.execution_id,
      workspaceId: row.workspace_id,
      timestamp: row.timestamp,
      level: row.level,
      template: row.template,
      values: row.values_json ? (JSON.parse(row.values_json) as JsonObject) : {},
    })),
    cursor: last ? formatCursor(last.timestamp, last.id) : null,
  };
}

export const logJson = (entry: LogEntry): JsonObject => ({
  executionId: entry.executionId,
  workspaceId: entry.workspaceId,
  timestamp: entry.timestamp,
  level: entry.level,
  template: entry.template,
  values: entry.values,
});
