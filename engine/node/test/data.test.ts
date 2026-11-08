// The data plane's logic: logs, metrics, live delivery, retention and blob
// ranges, on a fake clock.

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import {
  type BlobStore,
  type DataRequest,
  DataService,
  type Grant,
  Hub,
  type Reply,
  type Subscription,
  SqliteStore,
  parseRange,
  serveBlob,
} from "@coflux/data";
import { NodeSql } from "../src/sql.ts";

const DAY = 24 * 60 * 60 * 1000;
const ALL: Grant = { workspaces: "*" };

class Data {
  readonly sql = new NodeSql(":memory:");
  readonly hub = new Hub();
  now = 1_000_000_000;
  readonly service: DataService;

  constructor(retentionMs: number | null = 30 * DAY) {
    this.service = new DataService(new SqliteStore(this.sql), this.hub, () => this.now, { retentionMs });
  }

  request(
    feed: "logs" | "metrics",
    method: string,
    query: DataRequest["query"],
    body: unknown = undefined,
    grant: Grant = ALL,
    stream = false,
  ): Reply {
    return this.service.handle(
      feed,
      {
        method,
        query,
        headers: stream ? { accept: "text/event-stream" } : {},
        body: body === undefined ? "" : typeof body === "string" ? body : JSON.stringify(body),
      },
      grant,
    );
  }

  log(messages: unknown[], grant: Grant = ALL) {
    return parsed(this.request("logs", "POST", {}, { messages }, grant));
  }

  logs(query: DataRequest["query"], grant: Grant = ALL) {
    return parsed(this.request("logs", "GET", query, undefined, grant));
  }

  count(table: string): number {
    return this.sql.get<{ n: number }>(`SELECT count(*) AS n FROM ${table}`)!.n;
  }
}

function parsed(reply: Reply): { status: number; body: any } {
  assert.equal(reply.type, "response");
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

const frames = (texts: Iterable<string>) =>
  [...texts].map((text) => {
    assert.match(text, /^data: .*\n\n$/s);
    return JSON.parse(text.slice("data: ".length));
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
  const templates = (query: DataRequest["query"], grant?: Grant) =>
    data.logs(query, grant).body.logs.map((l: any) => l.template);
  assert.deepEqual(templates({ run: "R1", execution: "R1:2:1" }), ["two"]);
  assert.deepEqual(templates({ run: "R1", workspaces: "W2" }), ["three"]);
  assert.deepEqual(templates({ run: "R1", workspaces: "W1,W2" }), ["one", "two", "three"]);
});

test("a reader only sees the workspaces its grant covers", () => {
  const data = new Data();
  data.log([message("mine"), message("theirs", { workspaceId: "W2" })]);
  const limited: Grant = { workspaces: ["W1"] };
  const templates = (query: DataRequest["query"]) =>
    data.logs(query, limited).body.logs.map((l: any) => l.template);
  assert.deepEqual(templates({ run: "R1" }), ["mine"]);
  assert.deepEqual(templates({ run: "R1", workspaces: "W2" }), []);
  assert.deepEqual(templates({ run: "R1", workspaces: "W1,W2" }), ["mine"]);
  assert.deepEqual(data.logs({ run: "R1" }, { workspaces: [] }).body, { logs: [], cursor: null });

  const reply = data.request("logs", "GET", { run: "R1", workspaces: "W2" }, undefined, limited, true);
  assert.equal(reply.type, "stream");
  assert.deepEqual(frames(reply.frames), [[]]);
  assert.deepEqual(reply.subscription.workspaces, []);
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
  assert.equal(post({ messages: [message("x", { template: null })] }).status, 200);
  assert.deepEqual(parsed(data.request("logs", "GET", {})).body, { error: "run_required" });
  assert.equal(parsed(data.request("logs", "DELETE", {})).status, 405);
});

test("a log stream starts with what's stored, then delivers what arrives", () => {
  const data = new Data();
  data.log([message("before")]);
  const reply = data.request("logs", "GET", { run: "R1", execution: "R1:1:1" }, undefined, ALL, true);
  assert.equal(reply.type, "stream");
  assert.equal(reply.headers["content-type"], "text/event-stream");
  assert.deepEqual(frames(reply.frames).map((f) => f.map((l: any) => l.template)), [["before"]]);

  const received: string[] = [];
  const unsubscribe = data.hub.subscribe(reply.subscription, (text) => received.push(text));
  data.log([message("after"), message("elsewhere", { executionId: "R1:2:1" })]);
  data.log([message("other run", { runId: "R2" })]);
  data.log([message("not this execution", { executionId: "R1:2:1" })]);
  assert.deepEqual(frames(received), [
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

test("an empty stream still starts with a frame, and a long one with every page", () => {
  const data = new Data();
  const empty = data.request("logs", "GET", { run: "R1" }, undefined, ALL, true);
  assert.equal(empty.type, "stream");
  assert.deepEqual([...empty.frames], ["data: []\n\n"]);

  data.log(Array.from({ length: 2500 }, (_, i) => message(`m${i}`, { timestamp: i })));
  const full = data.request("logs", "GET", { run: "R1" }, undefined, ALL, true);
  assert.equal(full.type, "stream");
  const pages = frames(full.frames);
  assert.deepEqual(pages.map((p) => p.length), [1000, 1000, 500]);
  assert.equal(pages[2]!.at(-1).template, "m2499");
  assert.equal(data.logs({ run: "R1" }).body.logs.length, 1000, "JSON is a page");
});

test("a stream's history is read a page at a time, up to what was stored when it was asked for", () => {
  const data = new Data();
  data.log(Array.from({ length: 1500 }, (_, i) => message(`m${i}`, { timestamp: i })));
  const reply = data.request("logs", "GET", { run: "R1" }, undefined, ALL, true);
  assert.equal(reply.type, "stream");
  const iterator = reply.frames[Symbol.iterator]();
  assert.equal(frames([iterator.next().value!])[0].length, 1000);
  // Arriving meanwhile, which the subscription delivers instead.
  data.log([message("late", { timestamp: 2000 })]);
  const rest = [];
  for (let next = iterator.next(); !next.done; next = iterator.next()) rest.push(next.value);
  assert.deepEqual(frames(rest).map((p) => p.length), [500]);

  // Nothing past the first page has been read before it's asked for.
  const lazy = data.request("logs", "GET", { run: "R1" }, undefined, ALL, true);
  assert.equal(lazy.type, "stream");
  const pages = lazy.frames[Symbol.iterator]();
  pages.next();
  data.sql.run("DELETE FROM messages WHERE timestamp >= 1000");
  assert.equal(pages.next().done, true);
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
  const get = (query: DataRequest["query"], grant: Grant = ALL) =>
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
  assert.deepEqual(post([metric("loss", Number.NaN, 1)]).body.details, {
    field: "entries",
    reason: "invalid entry structure",
  });
  assert.equal(post([metric("x", 1, 1, { workspaceId: "W2" })], { workspaces: ["W1"] }).status, 403);

  const stream = data.request("metrics", "GET", { run: "R1", keys: "loss" }, undefined, ALL, true);
  assert.equal(stream.type, "stream");
  assert.deepEqual(frames(stream.frames)[0].map((m: any) => m.value), [0.9, 0.5]);
  const received: string[] = [];
  data.hub.subscribe(stream.subscription, (text) => received.push(text));
  post([metric("loss", 0.2, 3), metric("acc", 0.3, 3)]);
  assert.deepEqual(frames(received).map((f) => f.map((m: any) => m.key)), [["loss"]]);

  const once = data.request("metrics", "GET", { execution: "R1:1:1" }, undefined, ALL, true);
  assert.equal(once.type, "response", "a stream needs a run");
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

test("byte ranges are parsed as before", () => {
  const range = (header: string | undefined, size = 1000) => parseRange(header, size);
  assert.deepEqual(range(undefined), { type: "none" });
  assert.deepEqual(range("bytes=0-9"), { type: "range", first: 0, last: 9 });
  assert.deepEqual(range("bytes=990-"), { type: "range", first: 990, last: 999 });
  assert.deepEqual(range("bytes=-10"), { type: "range", first: 990, last: 999 });
  assert.deepEqual(range("bytes=-5000"), { type: "range", first: 0, last: 999 });
  assert.deepEqual(range("bytes=990-5000"), { type: "range", first: 990, last: 999 });
  assert.deepEqual(range("bytes=1000-"), { type: "unsatisfiable" });
  assert.deepEqual(range("bytes=-0"), { type: "unsatisfiable" });
  assert.deepEqual(range("bytes=0-", 0), { type: "unsatisfiable" });
  for (const header of ["bytes=5-2", "items=0-1", "bytes=0-1,5-6", "bytes=abc", "bytes=-"]) {
    assert.deepEqual(range(header), { type: "none" }, header);
  }
});

class MemoryBlobs implements BlobStore<Uint8Array> {
  readonly blobs = new Map<string, Uint8Array>();
  async head(key: string) {
    const blob = this.blobs.get(key);
    return blob ? { size: blob.length } : null;
  }
  async get(key: string, range?: { offset: number; length: number }) {
    const blob = this.blobs.get(key);
    if (!blob) return null;
    return range ? blob.subarray(range.offset, range.offset + range.length) : blob;
  }
  async put(key: string, body: Uint8Array) {
    if (createHash("sha256").update(body).digest("hex") !== key) return false;
    this.blobs.set(key, body);
    return true;
  }
}

test("blobs are served whole, by range, or refused, as before", async () => {
  const store = new MemoryBlobs();
  const body = new TextEncoder().encode("hello, blobs");
  const key = createHash("sha256").update(body).digest("hex");
  const serve = (method: string, k: string, range?: string, b = body) =>
    serveBlob(store, { method, key: k, range, body: () => b });

  assert.deepEqual(await serve("PUT", "abc"), {
    status: 400,
    headers: { "content-type": "application/json" },
    body: '{"error":"invalid_key"}',
  });
  assert.equal((await serve("PUT", "0".repeat(64))).body, '{"error":"hash_mismatch"}');
  assert.deepEqual(await serve("PUT", key), { status: 204, headers: {} });
  assert.equal(store.blobs.size, 1);

  const whole = await serve("GET", key);
  assert.equal(whole.status, 200);
  assert.equal(whole.body, body);
  assert.deepEqual(whole.headers, { "accept-ranges": "bytes", "content-length": "12" });
  const head = await serve("HEAD", key);
  assert.deepEqual(head, { status: 200, headers: whole.headers });
  const part = await serve("GET", key, "bytes=-5");
  assert.equal(part.status, 206);
  assert.equal(new TextDecoder().decode(part.body as Uint8Array), "blobs");
  assert.deepEqual(part.headers, {
    "accept-ranges": "bytes",
    "content-length": "5",
    "content-range": "bytes 7-11/12",
  });
  assert.deepEqual(await serve("GET", key, "bytes=12-"), {
    status: 416,
    headers: { "content-range": "bytes */12" },
    body: "",
  });
  assert.deepEqual(await serve("GET", "z".repeat(64)), { status: 404, headers: {}, body: "Not found" });
  assert.deepEqual(await serve("HEAD", "0".repeat(64)), { status: 404, headers: {} });
  assert.equal((await serve("DELETE", key)).status, 405);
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
