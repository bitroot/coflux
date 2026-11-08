// The log and metric endpoints, over a database of their own.
//
// - POST /logs, POST /metrics: a worker writes a batch.
// - GET /logs?run=..., GET /metrics?run=...: a page of what's stored, as JSON,
//   or with `Accept: text/event-stream`, everything stored and then whatever
//   arrives, as server-sent events.
//
// Authentication is the caller's business: it passes the grant the engine gave
// the request's token, and that limits which workspaces' entries are written
// and read.

import { type Sql, migrate } from "@coflux/core";
import {
  type DataRequest,
  type Grant,
  type Json,
  type Reply,
  STREAM_HEADERS,
  failure,
  frame,
  invalid,
  json,
  list,
  parseBody,
  visible,
  wantsStream,
  writable,
} from "./http.ts";
import type { Published, Publisher } from "./live.ts";
import { type LogInput, insertLogs, logJson, parseMessages, queryLogs } from "./logs.ts";
import { type MetricInput, insertMetrics, metricJson, parseEntries, queryMetrics } from "./metrics.ts";
import { retain } from "./retention.ts";
import { migrations } from "./schema.ts";

export interface DataConfig {
  // How long entries are kept after they arrive. Null keeps them forever.
  retentionMs: number | null;
}

const PAGE = 1000;
// How often writes check for anything past retention, and how much one check
// deletes before leaving the rest for the next.
const RETAIN_INTERVAL_MS = 60 * 60 * 1000;
const RETAIN_BATCHES = 20;

export class DataService {
  private retainAt = 0;

  constructor(
    private readonly sql: Sql,
    private readonly publisher: Publisher,
    private readonly now: () => number,
    private readonly config: DataConfig,
  ) {
    migrate(sql, migrations);
  }

  handle(feed: "logs" | "metrics", request: DataRequest, grant: Grant): Reply {
    if (request.method === "POST") return this.write(feed, request, grant);
    if (request.method === "GET") {
      return feed === "logs" ? this.readLogs(request, grant) : this.readMetrics(request, grant);
    }
    return failure(405, "method_not_allowed");
  }

  // Deletes what's past retention. Writes do this as they go, a little at a
  // time; forcing it finishes the job, which is what rotating logs does now.
  retain(force = false): void {
    const { retentionMs } = this.config;
    const now = this.now();
    if (retentionMs === null || (!force && now < this.retainAt)) return;
    const more = retain(this.sql, now, retentionMs, force ? Number.POSITIVE_INFINITY : RETAIN_BATCHES);
    this.retainAt = more ? now : now + RETAIN_INTERVAL_MS;
  }

  private write(feed: "logs" | "metrics", request: DataRequest, grant: Grant): Reply {
    const body = parseBody(request.body);
    if (body === "invalid_json") return failure(400, "invalid_json");
    const field = feed === "logs" ? "messages" : "entries";
    if (body === null) return invalid(field, "required");
    const inputs: LogInput[] | MetricInput[] | [string, string] =
      feed === "logs" ? parseMessages(body[field]) : parseEntries(body[field]);
    if (isError(inputs)) return invalid(inputs[0], inputs[1]);
    // A worker's token is for its own workspace.
    if (!inputs.every((input) => writable(grant, input.workspaceId))) {
      return failure(403, "forbidden");
    }
    const now = this.now();
    if (feed === "logs") insertLogs(this.sql, inputs as LogInput[], now);
    else insertMetrics(this.sql, inputs as MetricInput[], now);
    for (const published of byRun(feed, inputs)) this.publisher.publish(published);
    this.retain();
    return json(200, { ok: true });
  }

  private readLogs(request: DataRequest, grant: Grant): Reply {
    const { query } = request;
    const run = query["run"];
    if (run === undefined) return failure(400, "run_required");
    // `from` let the previous store skip whole partitions. With one indexed
    // table there's nothing to skip, so it's accepted and has no effect.
    const filter = {
      run,
      execution: query["execution"] ?? null,
      workspaces: visible(grant, list(query["workspaces"])),
    };
    if (!wantsStream(request)) {
      const { entries, cursor } = queryLogs(this.sql, {
        ...filter,
        after: query["after"],
        limit: PAGE,
      });
      return json(200, { logs: entries.map(logJson), cursor });
    }
    const through = newest(this.sql, "messages");
    const frames = pages((after) => {
      const page = queryLogs(this.sql, { ...filter, after, limit: PAGE, through });
      return { entries: page.entries.map(logJson), cursor: page.cursor };
    });
    return { type: "stream", headers: STREAM_HEADERS, frames, subscription: { feed: "logs", ...filter } };
  }

  private readMetrics(request: DataRequest, grant: Grant): Reply {
    const { query } = request;
    const run = query["run"] ?? null;
    const execution = query["execution"] ?? null;
    if (run === null && execution === null) return failure(400, "run_or_execution_required");
    const keys = list(query["keys"]);
    const filter = {
      execution,
      workspaces: visible(grant, list(query["workspaces"])),
      keys: keys.length > 0 ? keys : null,
    };
    // A stream is of a run, so one for an execution alone is answered once.
    if (!wantsStream(request) || run === null) {
      const { entries, cursor } = queryMetrics(this.sql, {
        ...filter,
        run,
        after: query["after"],
        limit: PAGE,
      });
      return json(200, { metrics: entries.map(metricJson), cursor });
    }
    const through = newest(this.sql, "metrics");
    const frames = pages((after) => {
      const page = queryMetrics(this.sql, { ...filter, run, after, limit: PAGE, through });
      return { entries: page.entries.map(metricJson), cursor: page.cursor };
    });
    return {
      type: "stream",
      headers: STREAM_HEADERS,
      frames,
      subscription: { feed: "metrics", run, ...filter },
    };
  }
}

const isError = (value: unknown[]): value is [string, string] => typeof value[0] === "string";

// The newest row there is, which a stream's history stops at: anything after
// it reaches the stream through its subscription instead.
const newest = (sql: Sql, table: "messages" | "metrics") =>
  sql.get<{ id: number | null }>(`SELECT MAX(id) AS id FROM ${table}`)?.id ?? 0;

// A stream starts with everything there is, a frame per page, and always at
// least one frame, which is how a client knows it's caught up. Each page is
// read as it's asked for, so a run's whole history is never held at once.
function* pages(
  page: (after: string | undefined) => { entries: Json[]; cursor: string | null },
): Generator<string> {
  let after: string | undefined;
  for (let first = true; ; first = false) {
    const { entries, cursor } = page(after);
    if (entries.length > 0 || first) yield frame(entries);
    if (entries.length < PAGE || cursor === null) return;
    after = cursor;
  }
}

function byRun(feed: "logs" | "metrics", inputs: LogInput[] | MetricInput[]): Published[] {
  const runs = new Map<string, (LogInput | MetricInput)[]>();
  for (const input of inputs) {
    const entries = runs.get(input.runId);
    if (entries) entries.push(input);
    else runs.set(input.runId, [input]);
  }
  return [...runs].map(
    ([run, entries]) => ({ feed, run, entries }) as Published,
  );
}
