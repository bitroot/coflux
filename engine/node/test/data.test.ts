// The data plane's logic: logs, metrics, live delivery and retention, on a fake
// clock; and rotating logs, which only the host does.

import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "node:test";
import {
  type Grant,
  Hub,
  type Response,
  type Subscription,
  SqliteStore,
  type Tail,
  type TelemetryRequest,
  TelemetryService,
} from "@coflux/data";
import { NodeSql } from "../src/sql.ts";
import { TOKEN, send, server } from "./host.ts";

const DAY = 24 * 60 * 60 * 1000;
const ALL: Grant = { workspaces: "*" };

class Data {
  readonly sql = new NodeSql(":memory:");
  readonly hub = new Hub();
  now = 1_000_000_000;
  readonly service: TelemetryService;

  constructor(retentionMs: number | null = 30 * DAY) {
    this.service = new TelemetryService(new SqliteStore(this.sql), this.hub, () => this.now, { retentionMs });
  }

  request(
    feed: "logs" | "metrics",
    method: string,
    query: TelemetryRequest["query"],
    body: unknown = undefined,
    grant: Grant = ALL,
  ): Response {
    return this.service.handle(
      feed,
      {
        method,
        query,
        headers: {},
        body: body === undefined ? "" : typeof body === "string" ? body : JSON.stringify(body),
      },
      grant,
    );
  }

  open(feed: "logs" | "metrics", query: TelemetryRequest["query"], grant: Grant = ALL): Tail | Response {
    return this.service.open(feed, { method: "GET", query, headers: {}, body: "" }, grant);
  }

  tail(feed: "logs" | "metrics", query: TelemetryRequest["query"], grant: Grant = ALL): Tail {
    const opened = this.open(feed, query, grant);
    if (opened.type !== "tail") throw new Error(opened.body);
    return opened;
  }

  // The next page of a tail's history: its entries, whether it said there's
  // more, and the tail to ask for the next with.
  page(tail: Tail): { entries: any[]; more: boolean; tail: Tail } {
    const next = this.service.page(tail);
    assert.ok(next, "the tail has had all of its history");
    const [kind, entries, more] = JSON.parse(next.frame);
    assert.equal(kind, 0);
    return { entries, more, tail: next.tail };
  }

  // The rest of a tail's history, a page at a time.
  history(tail: Tail): any[][] {
    const pages = [];
    for (let more = true; more; ) {
      const page = this.page(tail);
      pages.push(page.entries);
      ({ more, tail } = page);
    }
    assert.equal(this.service.page(tail), null);
    return pages;
  }

  log(messages: unknown[], grant: Grant = ALL) {
    return parsed(this.request("logs", "POST", {}, { messages }, grant));
  }

  logs(query: TelemetryRequest["query"], grant: Grant = ALL) {
    return parsed(this.request("logs", "GET", query, undefined, grant));
  }

  count(table: string): number {
    return this.sql.get<{ n: number }>(`SELECT count(*) AS n FROM ${table}`)!.n;
  }
}

function parsed(reply: Response): { status: number; body: any } {
  return { status: reply.status, body: JSON.parse(reply.body) };
}

const message = (template: string, o: Record<string, unknown> = {}) => ({
  runId: "R1",
  executionId: "R1:1:1",
  workspaceId: "W1",
  timestamp: 100,
  level: 2,
  template,
  ...o,
});

// What a subscription delivered, as each frame's entries.
const delivered = (texts: string[]) =>
  texts.map((text) => {
    const [kind, entries] = JSON.parse(text);
    assert.equal(kind, 1);
    return entries;
  });

test("logs are stored and read back in order, a page at a time", () => {
  const data = new Data();
  const value = { type: "raw", data: { id: 42 }, references: [] };
  assert.deepEqual(data.log([message("b", { timestamp: 200 }), message("a")]).body, { ok: true });
  assert.equal(data.log([message("c", { timestamp: 200, values: { v: value } })]).status, 200);

  const { body } = data.logs({ run: "R1" });
  assert.deepEqual(
    body.logs.map((l: any) => l.template),
    ["a", "b", "c"],
    "by timestamp, then arrival",
  );
  assert.deepEqual(body.logs[0], {
    executionId: "R1:1:1",
    workspaceId: "W1",
    timestamp: 100,
    level: 2,
    template: "a",
    values: {},
  });
  assert.deepEqual(body.logs[2].values, { v: value });

  const first = body.logs.length;
  assert.equal(first, 3);
  const after = data.logs({ run: "R1", after: body.cursor }).body;
  assert.deepEqual(after, { logs: [], cursor: null });
  const middle = data.logs({ run: "R1", after: ":100:2" }).body;
  assert.deepEqual(middle.logs.map((l: any) => l.template), ["b", "c"]);
  assert.deepEqual(
    data.logs({ run: "R1", after: "100:2" }).body.logs.length,
    2,
    "the old cursor form is accepted",
  );
  assert.equal(data.logs({ run: "R2" }).body.logs.length, 0);
  // There are no partitions for `from` to skip, so it's accepted and changes nothing.
  assert.deepEqual(data.logs({ run: "R1", from: String(Number.MAX_SAFE_INTEGER) }).body, body);
  assert.equal(data.count("templates"), 3);
  data.log([message("a"), message("a")]);
  assert.equal(data.count("templates"), 3, "a template is stored once");
});

test("logs can be filtered by execution and workspace", () => {
  const data = new Data();
  data.log([
    message("one"),
    message("two", { executionId: "R1:2:1" }),
    message("three", { workspaceId: "W2", executionId: "R1:3:1" }),
  ]);
  const templates = (query: TelemetryRequest["query"], grant?: Grant) =>
    data.logs(query, grant).body.logs.map((l: any) => l.template);
  assert.deepEqual(templates({ run: "R1", execution: "R1:2:1" }), ["two"]);
  assert.deepEqual(templates({ run: "R1", workspaces: "W2" }), ["three"]);
  assert.deepEqual(templates({ run: "R1", workspaces: "W1,W2" }), ["one", "two", "three"]);
});

test("a reader only sees the workspaces its grant covers", () => {
  const data = new Data();
  data.log([message("mine"), message("theirs", { workspaceId: "W2" })]);
  const limited: Grant = { workspaces: ["W1"] };
  const templates = (query: TelemetryRequest["query"]) =>
    data.logs(query, limited).body.logs.map((l: any) => l.template);
  assert.deepEqual(templates({ run: "R1" }), ["mine"]);
  assert.deepEqual(templates({ run: "R1", workspaces: "W2" }), []);
  assert.deepEqual(templates({ run: "R1", workspaces: "W1,W2" }), ["mine"]);
  assert.deepEqual(data.logs({ run: "R1" }, { workspaces: [] }).body, { logs: [], cursor: null });

  const tail = data.tail("logs", { run: "R1", workspaces: "W2" }, limited);
  assert.deepEqual(data.history(tail), [[]]);
  assert.deepEqual(tail.subscription.workspaces, []);
});

test("a writer can only write to the workspaces its grant covers", () => {
  const data = new Data();
  const session: Grant = { workspaces: ["W1"] };
  assert.equal(data.log([message("ok")], session).status, 200);
  const refused = data.log([message("ok"), message("no", { workspaceId: "W2" })], session);
  assert.deepEqual(refused, { status: 403, body: { error: "forbidden" } });
  assert.equal(data.count("messages"), 1, "nothing of a refused batch is written");
});

test("a batch that isn't valid is refused, as before", () => {
  const data = new Data();
  const post = (body: unknown) => parsed(data.request("logs", "POST", {}, body));
  assert.deepEqual(post("{"), { status: 400, body: { error: "invalid_json" } });
  assert.deepEqual(post({}).body, {
    error: "invalid_request",
    details: { field: "messages", reason: "required" },
  });
  assert.deepEqual(post({ messages: {} }).body.details, {
    field: "messages",
    reason: "must be an array",
  });
  assert.deepEqual(post({ messages: [message("x", { values: { v: { type: "raw" } } })] }).body, {
    error: "invalid_request",
    details: { field: "values", reason: "invalid structure" },
  });
  assert.equal(post({ messages: [message("x", { values: null })] }).status, 400);
  assert.equal(post({ messages: [message("x", { timestamp: "now" })] }).status, 400);
  const blob = {
    type: "blob",
    key: "k",
    size: 3,
    references: [
      { type: "execution", executionId: "R1:1:1" },
      { type: "asset", assetId: "A1", name: null, totalCount: 1, totalSize: 2 },
      { type: "fragment", format: "f", blobKey: "b", size: 1, metadata: {} },
      { type: "input", inputId: "I1" },
    ],
  };
  assert.equal(post({ messages: [message("x", { values: { v: blob } })] }).status, 200);
  const unknown = { ...blob, references: [{ type: "other", id: "x" }] };
  assert.equal(post({ messages: [message("x", { values: { v: unknown } })] }).status, 400);
  assert.equal(post({ messages: [message("x", { template: null })] }).status, 200);
  assert.deepEqual(parsed(data.request("logs", "GET", {})).body, { error: "run_required" });
  assert.equal(parsed(data.request("logs", "DELETE", {})).status, 405);
});

test("a tail of logs has what's stored, and is delivered what arrives", () => {
  const data = new Data();
  data.log([message("before")]);
  const tail = data.tail("logs", { run: "R1", execution: "R1:1:1" });
  assert.deepEqual(data.history(tail).map((f) => f.map((l: any) => l.template)), [["before"]]);

  const received: string[] = [];
  const unsubscribe = data.hub.subscribe(tail.subscription, (text) => received.push(text));
  data.log([message("after"), message("elsewhere", { executionId: "R1:2:1" })]);
  data.log([message("other run", { runId: "R2" })]);
  data.log([message("not this execution", { executionId: "R1:2:1" })]);
  assert.deepEqual(delivered(received), [
    [
      {
        executionId: "R1:1:1",
        workspaceId: "W1",
        timestamp: 100,
        level: 2,
        template: "after",
        values: {},
      },
    ],
  ]);
  unsubscribe();
  data.log([message("gone")]);
  assert.equal(received.length, 1);
  assert.equal(data.hub.size, 0);
});

test("an empty tail still has a page of history, and a long one has every page", () => {
  const data = new Data();
  const empty = data.service.page(data.tail("logs", { run: "R1" }));
  assert.equal(empty?.frame, "[0,[],false]");
  assert.equal(data.service.page(empty!.tail), null, "and then no more");

  data.log(Array.from({ length: 2500 }, (_, i) => message(`m${i}`, { timestamp: i })));
  const pages = data.history(data.tail("logs", { run: "R1" }));
  assert.deepEqual(pages.map((p) => p.length), [1000, 1000, 500]);
  assert.equal(pages[2]!.at(-1).template, "m2499");
  assert.equal(data.logs({ run: "R1" }).body.logs.length, 1000, "JSON is a page");

  // A last page that's full can't say there's nothing after it.
  data.log(Array.from({ length: 1000 }, (_, i) => message(`n${i}`, { runId: "R2" })));
  assert.deepEqual(data.history(data.tail("logs", { run: "R2" })).map((p) => p.length), [1000, 0]);
});

test("a tail's history is read a page at a time, up to what was stored when it was opened", () => {
  const data = new Data();
  data.log(Array.from({ length: 1500 }, (_, i) => message(`m${i}`, { timestamp: i })));
  const first = data.page(data.tail("logs", { run: "R1" }));
  assert.equal(first.entries.length, 1000);
  assert.equal(first.more, true);
  // Arriving meanwhile, which the subscription delivers instead, wherever its
  // timestamp would have put it.
  data.log([message("late", { timestamp: 2000 }), message("early", { timestamp: 0 })]);
  assert.deepEqual(data.history(first.tail).map((p) => p.length), [500]);

  // Nothing past the first page has been read before it's asked for.
  const lazy = data.page(data.tail("logs", { run: "R1" }));
  assert.equal(lazy.entries.at(-1).template, "m998");
  data.sql.run("DELETE FROM messages WHERE timestamp >= 999");
  assert.deepEqual(data.history(lazy.tail), [[]]);
});

test("a tail has expired once the token it was opened with has", () => {
  const data = new Data();
  const lasting = data.tail("logs", { run: "R1" });
  assert.deepEqual([lasting.expiresAt, lasting.token], [null, null]);
  const grant: Grant = { workspaces: "*", expiresAt: data.now + 1000, token: "T1" };
  const tail = data.tail("logs", { run: "R1" }, grant);
  assert.equal(tail.token, "T1");
  assert.equal(data.service.expired(tail), false);
  data.now += 1000;
  assert.equal(data.service.expired(tail), true);
  assert.equal(data.service.expired(data.page(tail).tail), true, "and stays so as it's paged");
  assert.equal(data.service.expired(lasting), false);
});

test("metrics are stored and read by run or execution, by key, and live", () => {
  const data = new Data();
  const metric = (key: string, value: number, at: number, o: Record<string, unknown> = {}) => ({
    runId: "R1",
    executionId: "R1:1:1",
    workspaceId: "W1",
    key,
    value,
    at,
    ...o,
  });
  const post = (entries: unknown[], grant: Grant = ALL) =>
    parsed(data.request("metrics", "POST", {}, { entries }, grant));
  const get = (query: TelemetryRequest["query"], grant: Grant = ALL) =>
    parsed(data.request("metrics", "GET", query, undefined, grant)).body;

  assert.deepEqual(
    post([metric("loss", 0.5, 2.5), metric("loss", 0.9, 1), metric("acc", 0.1, 1.5, { executionId: "R1:2:1" })]),
    { status: 200, body: { ok: true } },
  );
  const all = get({ run: "R1" });
  assert.deepEqual(all.metrics.map((m: any) => m.at), [1, 1.5, 2.5]);
  assert.deepEqual(all.metrics[0], {
    executionId: "R1:1:1",
    workspaceId: "W1",
    key: "loss",
    value: 0.9,
    at: 1,
  });
  assert.equal(all.cursor, ":2.5:1");
  assert.deepEqual(get({ run: "R1", after: ":1:2" }).metrics.map((m: any) => m.at), [1.5, 2.5]);
  assert.deepEqual(get({ execution: "R1:2:1" }).metrics.map((m: any) => m.key), ["acc"]);
  assert.deepEqual(get({ run: "R1", keys: "acc,other" }).metrics.length, 1);
  assert.deepEqual(get({ run: "R1" }, { workspaces: ["W2"] }).metrics, []);
  assert.deepEqual(get({}), { error: "run_or_execution_required" });
  for (const entry of [metric("loss", Number.NaN, 1), null, [metric("loss", 1, 1)]]) {
    assert.deepEqual(post([entry]).body.details, { field: "entries", reason: "invalid entry structure" });
  }
  assert.equal(post([metric("x", 1, 1, { workspaceId: "W2" })], { workspaces: ["W1"] }).status, 403);

  const tail = data.tail("metrics", { run: "R1", keys: "loss" });
  assert.deepEqual(data.history(tail)[0]!.map((m: any) => m.value), [0.9, 0.5]);
  const received: string[] = [];
  data.hub.subscribe(tail.subscription, (text) => received.push(text));
  post([metric("loss", 0.2, 3), metric("acc", 0.3, 3)]);
  assert.deepEqual(delivered(received).map((f) => f.map((m: any) => m.key)), [["loss"]]);

  const refused = data.open("metrics", { execution: "R1:1:1" });
  assert.equal(refused.type, "response", "a tail needs a run");
});

test("retention deletes what's past its age, a batch at a time, and rotating finishes it", () => {
  const data = new Data(10 * DAY);
  const metric = { runId: "R1", executionId: "E", workspaceId: "W1", key: "k", value: 1, at: 1 };
  data.log(Array.from({ length: 2500 }, (_, i) => message(`old${i % 2}`)));
  data.request("metrics", "POST", {}, { entries: [metric] });
  data.now += 5 * DAY;
  data.log([message("old0"), message("recent")]);

  data.now += 6 * DAY;
  data.log([message("new")]);
  assert.equal(data.count("messages"), 3, "the first batch went as the next write arrived");
  assert.equal(data.count("metrics"), 0);
  assert.deepEqual(
    data.logs({ run: "R1" }).body.logs.map((l: any) => l.template),
    ["old0", "recent", "new"],
  );
  assert.equal(data.count("templates"), 4, "templates in use are kept");

  data.now += 11 * DAY;
  data.service.retain(true);
  assert.equal(data.count("messages"), 0);
  assert.equal(data.count("templates"), 1, "one used within a day of the cutoff is kept");
  data.now += 2 * DAY;
  data.service.retain(true);
  assert.equal(data.count("templates"), 0);
});

test("retention is limited per write, and the rest is left for later writes", () => {
  const data = new Data(DAY);
  // Enough for more than one write's worth of batches.
  for (let i = 0; i < 25; i++) data.log(Array.from({ length: 1000 }, () => message("x")));
  data.now += 2 * DAY;
  data.log([message("y")]);
  assert.equal(data.count("messages"), 5001, "twenty batches, then it stopped");
  data.log([message("y")]);
  assert.equal(data.count("messages"), 2, "and carried on with the next write");
});

test("no retention keeps everything", () => {
  const data = new Data(null);
  data.log([message("x")]);
  data.now += 1000 * DAY;
  data.service.retain(true);
  assert.equal(data.count("messages"), 1);
});

test("rotating logs applies retention there and then, and what's kept stays in order with what follows", async () => {
  const { port, dataDir, stop } = await server({}, { telemetry: { retentionMs: DAY } });
  try {
    const headers = { host: "p1.localhost", authorization: `Bearer ${TOKEN}`, "content-type": "application/json" };
    const post = (path: string, body: unknown) =>
      send(port, path, { method: "POST", headers, body: Buffer.from(JSON.stringify(body)) });
    const log = (templates: string[], timestamp: number) =>
      post("/logs", { messages: templates.map((template, i) => message(template, { timestamp: timestamp + i })) });
    const templates = async () =>
      JSON.parse((await send(port, "/logs?run=R1", { headers })).body).logs.map((l: any) => l.template);

    assert.equal((await log(["old", "kept0", "kept1"], 10)).status, 200);
    // Retention goes by when an entry arrived, which only the store knows.
    const sql = new NodeSql(join(dataDir, "projects", "p1", "telemetry.sqlite"));
    sql.run("UPDATE messages SET created_at = ? WHERE timestamp = 10", Date.now() - 2 * DAY);
    sql.close();
    // A write only looks for what's past retention now and then, and it's just
    // looked.
    assert.equal((await log(["kept2"], 20)).status, 200);
    assert.deepEqual(await templates(), ["old", "kept0", "kept1", "kept2"]);

    assert.equal((await post("/api/rotate_logs", {})).status, 204);
    assert.deepEqual(await templates(), ["kept0", "kept1", "kept2"]);
    assert.equal((await log(["after"], 30)).status, 200);
    assert.deepEqual(await templates(), ["kept0", "kept1", "kept2", "after"]);
  } finally {
    stop();
  }
});

test("the hub delivers to each run's subscribers only", () => {
  const hub = new Hub();
  const received: string[] = [];
  const subscription: Subscription = { feed: "logs", run: "R1", execution: null, workspaces: ["W1"] };
  hub.subscribe(subscription, (text) => received.push(text));
  const entry = { executionId: "E", workspaceId: "W1", timestamp: 1, level: 0, template: "t", values: {} };
  hub.publish({ feed: "logs", run: "R2", entries: [entry] });
  hub.publish({ feed: "metrics", run: "R1", entries: [] });
  hub.publish({ feed: "logs", run: "R1", entries: [{ ...entry, workspaceId: "W2" }] });
  assert.equal(received.length, 0);
  hub.publish({ feed: "logs", run: "R1", entries: [entry] });
  assert.equal(received.length, 1);
});
