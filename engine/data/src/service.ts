// The log and metric endpoints, over a store of their own.
//
// - POST /logs, POST /metrics: a worker writes a batch.
// - GET /logs?run=..., GET /metrics?run=...: a page of what's stored, as JSON.
// - The same, as a WebSocket: a tail, which is everything stored and then
//   whatever arrives. The host holds the socket, and asks here for the tail and
//   each page of it.
//
// Authentication is the caller's business: it passes the grant the engine gave
// the request's token, and that limits which workspaces' entries are written
// and read.

import {
  type Grant,
  type Json,
  type Response,
  type Subscription,
  type Tail,
  type TelemetryRequest,
  failure,
  historyFrame,
  invalid,
  json,
  list,
  parseBody,
  visible,
  writable,
} from "./http.ts";
import type { Published, Publisher } from "./live.ts";
import { type LogInput, logJson, parseMessages } from "./logs.ts";
import { type MetricInput, metricJson, parseEntries } from "./metrics.ts";
import type { TelemetryStore } from "./store.ts";

export interface TelemetryConfig {
  // How long entries are kept after they arrive. Null keeps them forever.
  retentionMs: number | null;
}

const PAGE = 1000;
// How often writes check for anything past retention, and how much one check
// deletes before leaving the rest for the next.
const RETAIN_INTERVAL_MS = 60 * 60 * 1000;
const RETAIN_BATCHES = 20;

export class TelemetryService {
  private retainAt = 0;

  constructor(
    private readonly store: TelemetryStore,
    private readonly publisher: Publisher,
    private readonly now: () => number,
    private readonly config: TelemetryConfig,
  ) {}

  handle(feed: "logs" | "metrics", request: TelemetryRequest, grant: Grant): Response {
    if (request.method === "POST") return this.write(feed, request, grant);
    if (request.method === "GET") {
      return feed === "logs" ? this.readLogs(request, grant) : this.readMetrics(request, grant);
    }
    return failure(405, "method_not_allowed");
  }

  // A tail of the run the request names, or the response refusing it. Its
  // history stops at what's stored now, and what's stored after that is the
  // subscription's to deliver, so the host subscribes before anything else can
  // be written.
  open(feed: "logs" | "metrics", request: TelemetryRequest, grant: Grant): Tail | Response {
    const { query } = request;
    const run = query["run"];
    if (run === undefined) return failure(400, "run_required");
    const filter = {
      run,
      execution: query["execution"] ?? null,
      workspaces: visible(grant, list(query["workspaces"])),
    };
    const subscription: Subscription =
      feed === "logs" ? { feed, ...filter } : { feed, ...filter, keys: keysOf(query["keys"]) };
    return {
      type: "tail",
      subscription,
      through: this.store.newest(feed),
      cursor: null,
      more: true,
      expiresAt: grant.expiresAt ?? null,
      token: grant.token ?? null,
    };
  }

  // Whether the token a tail was opened with has stopped working. Nothing
  // watches for it: it's looked at when there's something to send.
  expired(tail: Tail): boolean {
    return tail.expiresAt !== null && tail.expiresAt <= this.now();
  }

  // The next page of a tail's history, as a frame, and the tail as it is once
  // that's sent. Null if it's had it all. Each page is read as it's asked for,
  // so a run's whole history is never held at once, and there's always a first,
  // which is how a client knows there's nothing stored.
  page(tail: Tail): { frame: string; tail: Tail } | null {
    if (!tail.more) return null;
    const { subscription, through } = tail;
    const range = { after: tail.cursor ?? undefined, limit: PAGE, through };
    let entries: Json[];
    let cursor: string | null;
    if (subscription.feed === "logs") {
      const page = this.store.queryLogs({ ...subscription, ...range });
      entries = page.entries.map(logJson);
      cursor = page.cursor;
    } else {
      const page = this.store.queryMetrics({ ...subscription, ...range });
      entries = page.entries.map(metricJson);
      cursor = page.cursor;
    }
    const more = entries.length === PAGE && cursor !== null;
    return {
      frame: historyFrame(entries, more),
      tail: { ...tail, cursor: cursor ?? tail.cursor, more },
    };
  }

  // Deletes what's past retention. Writes do this as they go, a little at a
  // time; forcing it finishes the job, which is what rotating logs does now.
  retain(force = false): void {
    const { retentionMs } = this.config;
    const now = this.now();
    if (retentionMs === null || (!force && now < this.retainAt)) return;
    const more = this.store.retain(now, retentionMs, force ? Number.POSITIVE_INFINITY : RETAIN_BATCHES);
    this.retainAt = more ? now : now + RETAIN_INTERVAL_MS;
  }

  private write(feed: "logs" | "metrics", request: TelemetryRequest, grant: Grant): Response {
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
    const stored =
      feed === "logs"
        ? this.store.insertLogs(inputs as LogInput[], now)
        : this.store.insertMetrics(inputs as MetricInput[], now);
    if (isError(stored)) return invalid(stored[0], stored[1]);
    for (const published of byRun(feed, stored)) this.publisher.publish(published);
    this.retain();
    return json(200, { ok: true });
  }

  private readLogs(request: TelemetryRequest, grant: Grant): Response {
    const { query } = request;
    const run = query["run"];
    if (run === undefined) return failure(400, "run_required");
    // `from` let the previous store skip whole partitions. With one indexed
    // table there's nothing to skip, so it's accepted and has no effect.
    const { entries, cursor } = this.store.queryLogs({
      run,
      execution: query["execution"] ?? null,
      workspaces: visible(grant, list(query["workspaces"])),
      after: query["after"],
      limit: PAGE,
    });
    return json(200, { logs: entries.map(logJson), cursor });
  }

  private readMetrics(request: TelemetryRequest, grant: Grant): Response {
    const { query } = request;
    const run = query["run"] ?? null;
    const execution = query["execution"] ?? null;
    if (run === null && execution === null) return failure(400, "run_or_execution_required");
    const { entries, cursor } = this.store.queryMetrics({
      run,
      execution,
      workspaces: visible(grant, list(query["workspaces"])),
      keys: keysOf(query["keys"]),
      after: query["after"],
      limit: PAGE,
    });
    return json(200, { metrics: entries.map(metricJson), cursor });
  }
}

const isError = (value: unknown[]): value is [string, string] => typeof value[0] === "string";

// The metric keys asked for, or null for all of them.
function keysOf(value: string | undefined): string[] | null {
  const keys = list(value);
  return keys.length > 0 ? keys : null;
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
