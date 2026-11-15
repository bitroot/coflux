// Where logs and metrics are kept. `TelemetryService` handles requests, grants
// and tails, and leaves storage to a `TelemetryStore`, so a host can keep
// entries however suits it. `SqliteStore` keeps a row per entry.

import { type Sql, migrate } from "@coflux/core";
import { type LogEntry, type LogInput, type LogQuery, insertLogs, queryLogs } from "./logs.ts";
import {
  type MetricEntry,
  type MetricInput,
  type MetricQuery,
  insertMetrics,
  queryMetrics,
} from "./metrics.ts";
import { retain } from "./retention.ts";
import { migrations } from "./schema.ts";

export interface Page<T> {
  entries: T[];
  // Where the next page starts, as `after`, or null if this one is empty.
  cursor: string | null;
}

// What's wrong with entries that can't be stored, as `[field, reason]`.
export type Refusal = [string, string];

export interface TelemetryStore {
  // Stores a request's entries, which have been checked, and returns them in
  // the order a read gives them back in. All of them are stored, or none.
  insertLogs(inputs: LogInput[], now: number): LogInput[] | Refusal;
  insertMetrics(inputs: MetricInput[], now: number): MetricInput[] | Refusal;
  // A page of what's stored, in the store's order. With `through`, nothing
  // stored after the position `newest` gave.
  queryLogs(query: LogQuery): Page<LogEntry>;
  queryMetrics(query: MetricQuery): Page<MetricEntry>;
  // The position of the newest entry, which a tail's history stops at.
  newest(feed: "logs" | "metrics"): number;
  // Deletes up to `limit` steps' worth of what arrived more than `maxAgeMs`
  // ago, oldest first, and returns whether there's more to do.
  retain(now: number, maxAgeMs: number, limit: number): boolean;
}

export class SqliteStore implements TelemetryStore {
  constructor(private readonly sql: Sql) {
    migrate(sql, migrations);
  }

  insertLogs(inputs: LogInput[], now: number): LogInput[] {
    insertLogs(this.sql, inputs, now);
    return inputs;
  }

  insertMetrics(inputs: MetricInput[], now: number): MetricInput[] {
    insertMetrics(this.sql, inputs, now);
    return inputs;
  }

  queryLogs(query: LogQuery): Page<LogEntry> {
    return queryLogs(this.sql, query);
  }

  queryMetrics(query: MetricQuery): Page<MetricEntry> {
    return queryMetrics(this.sql, query);
  }

  newest(feed: "logs" | "metrics"): number {
    const table = feed === "logs" ? "messages" : "metrics";
    return this.sql.get<{ id: number | null }>(`SELECT MAX(id) AS id FROM ${table}`)?.id ?? 0;
  }

  retain(now: number, maxAgeMs: number, limit: number): boolean {
    return retain(this.sql, now, maxAgeMs, limit);
  }
}
