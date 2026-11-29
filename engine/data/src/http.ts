// What's shared by the log and metric endpoints: requests, replies, and which
// workspaces a request may see.

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export type JsonObject = { [key: string]: Json };

export interface TelemetryRequest {
  method: string;
  query: { [name: string]: string | undefined };
  headers: { [name: string]: string | undefined };
  body: string;
}

// What the engine lets a token reach: the workspaces, by external id, whose
// logs and metrics it may write and read. The data plane doesn't know about
// tokens or workspace names, only this.
export interface Grant {
  workspaces: "*" | readonly string[];
  // When the token stops working, in milliseconds, and the service token it
  // is, by external id, if it's one. A tail opened with it is closed once it's
  // expired, or been revoked.
  expiresAt?: number | null;
  token?: string | null;
}

export interface Response {
  type: "response";
  status: number;
  headers: { [name: string]: string };
  body: string;
}

export interface LogSubscription {
  feed: "logs";
  run: string;
  execution: string | null;
  workspaces: readonly string[] | null;
}

export interface MetricSubscription {
  feed: "metrics";
  run: string;
  execution: string | null;
  workspaces: readonly string[] | null;
  keys: readonly string[] | null;
}

export type Subscription = LogSubscription | MetricSubscription;

// A tail of a run, over a socket the host holds: its history, a page at a time
// as the client asks for each, and whatever the subscription delivers from when
// it was opened. This is all there is to keep for one, and it's plain data, so
// a host can keep it wherever it keeps the socket.
export interface Tail {
  type: "tail";
  subscription: Subscription;
  // The newest entry its history includes, as the store's `newest` gave it
  // when the tail was opened. What's stored after that is delivered instead.
  through: number;
  // Where the next page of history starts, and whether there is one.
  cursor: string | null;
  more: boolean;
  // From the grant it was opened with. The host closes a tail that's expired
  // rather than send to it, and all those of a token that's revoked.
  expiresAt: number | null;
  token: string | null;
}

// What a tail's socket is sent: a page of history, saying whether there's
// another to ask for, or what's arrived since it was opened. The two can
// interleave, as nothing that arrives is held back.
export const historyFrame = (entries: Json[], more: boolean) => JSON.stringify([0, entries, more]);
export const liveFrame = (entries: Json[]) => JSON.stringify([1, entries]);

// What its client sends to ask for the next page of history, so that no more
// is sent than it's ready for.
export const NEXT = "next";

export function json(status: number, value: Json): Response {
  return {
    type: "response",
    status,
    headers: { "content-type": "application/json" },
    body: JSON.stringify(value),
  };
}

export function failure(status: number, error: string, details?: JsonObject): Response {
  return json(status, details ? { error, details } : { error });
}

export const invalid = (field: string, reason: string) =>
  failure(400, "invalid_request", { field, reason });

// A comma-separated list, with empty or missing meaning none.
export function list(value: string | undefined): string[] {
  return value ? value.split(",") : [];
}

export function parseBody(body: string): JsonObject | null | "invalid_json" {
  let value: Json;
  try {
    value = JSON.parse(body) as Json;
  } catch {
    return "invalid_json";
  }
  return typeof value === "object" && value !== null && !Array.isArray(value) ? value : null;
}

// The workspaces a query is limited to, or null for no limit: the ones asked
// for, less any the grant doesn't cover. Empty means nothing can match.
export function visible(grant: Grant, requested: readonly string[]): readonly string[] | null {
  if (grant.workspaces === "*") return requested.length > 0 ? requested : null;
  if (requested.length === 0) return grant.workspaces;
  const granted = new Set(grant.workspaces);
  return requested.filter((id) => granted.has(id));
}

export function writable(grant: Grant, workspace: string): boolean {
  return grant.workspaces === "*" || grant.workspaces.includes(workspace);
}

// Cursors are `<partition>:<position>:<id>`, as the previous server gave them
// out. There are no partitions now, so the first part is empty, and ignored if
// a client sends one back. The old two-part form is accepted too.
export function parseCursor(
  cursor: string | undefined,
  pattern: RegExp,
): { position: number; id: number } | null {
  if (cursor === undefined) return null;
  const parts = cursor.split(":");
  const [position, id] = parts.length === 3 ? parts.slice(1) : parts.length === 2 ? parts : [];
  if (position === undefined || id === undefined) return null;
  if (!pattern.test(position) || !/^[+-]?\d+$/.test(id)) return null;
  return { position: Number(position), id: Number(id) };
}

export const formatCursor = (position: number, id: number) => `:${position}:${id}`;

export const INTEGER = /^[+-]?\d+$/;
export const FLOAT = /^[+-]?\d+(\.\d+)?([eE][+-]?\d+)?$/;
