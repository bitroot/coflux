// Blobs: content-addressed bytes, served whole or by range. Ranges and the
// replies to each method, over a store in memory; and the store on disk, as the
// host serves it.

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync, mkdtempSync, readdirSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PassThrough } from "node:stream";
import { test } from "node:test";
import { corsHeaders } from "@coflux/core";
import { type BlobStore, parseRange, serveBlob } from "@coflux/data";
import { FsBlobStore } from "../src/data.ts";
import { TOKEN, send, server } from "./host.ts";

const hash = (body: Buffer | Uint8Array) => createHash("sha256").update(body).digest("hex");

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


// A host, and requests for blobs in its project.
async function blobHost(rest: Parameters<typeof server>[1] = {}) {
  const host = await server({}, rest);
  const headers = { host: "p1.localhost", authorization: `Bearer ${TOKEN}` };
  const request = (method: string, key: string, extra: Record<string, string> = {}, body?: Buffer | Buffer[]) =>
    send(host.port, `/blobs/${key}`, { method, headers: { ...headers, ...extra }, body });
  const put = async (body: Buffer) => {
    const key = hash(body);
    assert.equal((await request("PUT", key, {}, body)).status, 204);
    return key;
  };
  return { ...host, request, put };
}

test("a blob is served whole, by range or not at all, from where it's kept on disk", async () => {
  const { dataDir, stop, request, put } = await blobHost();
  try {
    const body = Buffer.from(Array.from({ length: 1000 }, (_, i) => i % 256));
    const key = await put(body);
    // As the previous server laid them out, so that a data directory carries over.
    assert.deepEqual(readFileSync(join(dataDir, "blobs", key.slice(0, 2), key.slice(2, 4), key.slice(4))), body);

    const whole = await request("GET", key);
    assert.equal(whole.status, 200);
    assert.deepEqual(whole.bytes, body);
    assert.equal(whole.headers["accept-ranges"], "bytes");
    assert.equal(whole.headers["content-length"], "1000");
    const head = await request("HEAD", key);
    assert.deepEqual([head.status, head.headers["content-length"], head.headers["accept-ranges"]], [200, "1000", "bytes"]);
    assert.equal(head.bytes.length, 0);

    const ranges: [string, number, number][] = [
      ["bytes=0-9", 0, 9],
      ["bytes=990-", 990, 999],
      ["bytes=-10", 990, 999],
      ["bytes=990-5000", 990, 999],
    ];
    for (const [range, first, last] of ranges) {
      const part = await request("GET", key, { range });
      assert.equal(part.status, 206, range);
      assert.deepEqual(part.bytes, body.subarray(first, last + 1), range);
      assert.equal(part.headers["content-range"], `bytes ${first}-${last}/1000`, range);
      assert.equal(part.headers["content-length"], String(last - first + 1), range);
    }
    const beyond = await request("GET", key, { range: "bytes=1000-" });
    assert.deepEqual([beyond.status, beyond.headers["content-range"], beyond.bytes.length], [416, "bytes */1000", 0]);
    // What isn't a range it serves is ignored, rather than refused.
    for (const range of ["bytes=5-2", "items=0-1", "bytes=0-1,5-6", "bytes=abc"]) {
      const ignored = await request("GET", key, { range });
      assert.equal(ignored.status, 200, range);
      assert.deepEqual(ignored.bytes, body, range);
      assert.equal(ignored.headers["content-range"], undefined, range);
    }
  } finally {
    stop();
  }
});

test("an empty blob is served as nothing, and no range of it can be", async () => {
  const { stop, request, put } = await blobHost();
  try {
    const key = await put(Buffer.alloc(0));
    const whole = await request("GET", key);
    assert.deepEqual([whole.status, whole.headers["content-length"], whole.bytes.length], [200, "0", 0]);
    const part = await request("GET", key, { range: "bytes=0-" });
    assert.deepEqual([part.status, part.headers["content-range"]], [416, "bytes */0"]);
  } finally {
    stop();
  }
});

test("a key that isn't a hash is refused by every method, and nothing is made on disk for it", async () => {
  const { dataDir, stop, request } = await blobHost();
  try {
    // A path that tries to climb out reaches the store still encoded, as a key
    // like any other.
    for (const key of ["....%2F..%2F..%2F..%2Fetc%2Fpasswd", "abc", "z".repeat(64)]) {
      assert.equal((await request("GET", key)).status, 404, key);
      assert.equal((await request("HEAD", key)).status, 404, key);
      const put = await request("PUT", key, {}, Buffer.from("x"));
      assert.deepEqual([put.status, JSON.parse(put.body)], [400, { error: "invalid_key" }], key);
    }
    assert.deepEqual(readdirSync(dataDir).sort(), ["engine.lock", "projects"]);
  } finally {
    stop();
  }
});

test("a blob is streamed to the store, so it can be larger than any request body", async () => {
  const { stop, request } = await blobHost();
  try {
    const chunk = Buffer.alloc(1024 * 1024, 0x61);
    const parts = Array.from({ length: 17 }, () => chunk);
    const key = hash(Buffer.concat(parts));
    assert.equal((await request("PUT", key, {}, parts)).status, 204);
    assert.equal((await request("HEAD", key)).headers["content-length"], String(17 * 1024 * 1024));
  } finally {
    stop();
  }
});

test("blobs are only for a request with a token the project accepts", async () => {
  const { stop, request, put } = await blobHost();
  try {
    const key = await put(Buffer.from("kept"));
    for (const authorization of ["", "Bearer wrong"]) {
      assert.equal((await request("GET", key, { authorization })).status, 401);
      assert.equal((await request("PUT", hash(Buffer.from("new")), { authorization }, Buffer.from("new"))).status, 401);
    }
    assert.equal((await request("HEAD", hash(Buffer.from("new")))).status, 404, "nothing refused was stored");
  } finally {
    stop();
  }
});

test("a preflight is answered for any path, allowing ranges, and an origin only if it's one allowed", async () => {
  const { stop, request } = await blobHost({ allowOrigins: ["https://studio.test", "http://localhost:*"] });
  try {
    const preflight = await request("OPTIONS", "0".repeat(64), { authorization: "", origin: "https://studio.test" });
    assert.equal(preflight.status, 204);
    assert.equal(preflight.headers["access-control-allow-origin"], "https://studio.test");
    assert.ok(String(preflight.headers["access-control-allow-headers"]).split(",").includes("range"));
    assert.deepEqual(String(preflight.headers["access-control-expose-headers"]).split(","), [
      "content-length",
      "content-range",
      "accept-ranges",
    ]);
    const other = await request("OPTIONS", "0".repeat(64), { origin: "https://elsewhere.test" });
    assert.equal(other.headers["access-control-allow-origin"], undefined);
  } finally {
    stop();
  }

  // A pattern's star stands for something, not nothing.
  const allowed = (origin: string) => corsHeaders(origin, ["http://localhost:*", "https://*.example.com"])["access-control-allow-origin"];
  assert.equal(allowed("http://localhost:7000"), "http://localhost:7000");
  assert.equal(allowed("https://a.example.com"), "https://a.example.com");
  assert.equal(allowed("http://localhost:"), undefined);
  assert.equal(allowed("https://example.com"), undefined);
  assert.equal(allowed("https://a.example.com.evil"), undefined);
  assert.equal(corsHeaders(undefined, ["*"])["access-control-allow-origin"], undefined);
});

// Until the store has started reading what it's sent.
async function reading(stream: PassThrough) {
  while (stream.readableFlowing !== true || stream.readableLength > 0) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

test("a blob being written isn't there until all of it is, and one that fails or doesn't match leaves nothing", async () => {
  const dir = mkdtempSync(join(tmpdir(), "coflux-blobs-"));
  const store = new FsBlobStore(join(dir, "blobs"), join(dir, "tmp"));
  const body = Buffer.from("all or nothing");
  const key = hash(body);

  const upload = new PassThrough();
  const putting = store.put(key, upload);
  upload.write(body.subarray(0, 4));
  await reading(upload);
  assert.equal(await store.head(key), null);
  assert.equal(await store.get(key), null);
  upload.end(body.subarray(4));
  assert.equal(await putting, true);
  assert.deepEqual(await store.head(key), { size: body.length });
  const chunks: Buffer[] = [];
  for await (const chunk of (await store.get(key, { offset: 3, length: 3 }))!) chunks.push(chunk as Buffer);
  assert.equal(Buffer.concat(chunks).toString(), " or");

  const mismatched = new PassThrough();
  const refusing = store.put("0".repeat(64), mismatched);
  mismatched.end(body);
  assert.equal(await refusing, false);
  assert.equal(await store.head("0".repeat(64)), null);

  const broken = new PassThrough();
  const failing = store.put(hash(Buffer.from("never")), broken);
  broken.write("nev");
  await reading(broken);
  broken.destroy(new Error("disconnected"));
  await assert.rejects(failing);
  assert.equal(await store.head(hash(Buffer.from("never"))), null);
  assert.deepEqual(readdirSync(join(dir, "tmp")), [], "nothing is left aside");
  assert.equal(existsSync(join(dir, "blobs", "00")), false);
});
