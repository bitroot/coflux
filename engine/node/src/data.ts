// The data plane on Node: logs and metrics in a SQLite database per project,
// blobs on the filesystem, and server-sent events held as open responses.

import { createHash, randomUUID } from "node:crypto";
import { createWriteStream, mkdirSync } from "node:fs";
import { mkdir, open, rename, rm, stat } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import { dirname, join } from "node:path";
import type { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import {
  type BlobStore,
  type DataConfig,
  type DataRequest,
  DataService,
  type Grant,
  Hub,
  type Reply,
  SqliteStore,
  serveBlob,
} from "@coflux/data";
import { NodeSql } from "./sql.ts";

// Laid out as the previous server did, `<aa>/<bb>/<rest>`, so that a data
// directory carries over.
export class FsBlobStore implements BlobStore<Readable> {
  constructor(private readonly dir: string, private readonly temporary: string) {}

  private path(key: string): string {
    return join(this.dir, key.slice(0, 2), key.slice(2, 4), key.slice(4));
  }

  async head(key: string): Promise<{ size: number } | null> {
    try {
      const info = await stat(this.path(key));
      return info.isFile() ? { size: info.size } : null;
    } catch {
      return null;
    }
  }

  async get(key: string, range?: { offset: number; length: number }): Promise<Readable | null> {
    let handle;
    try {
      handle = await open(this.path(key));
    } catch {
      return null;
    }
    return handle.createReadStream(
      range ? { start: range.offset, end: range.offset + range.length - 1 } : {},
    );
  }

  // Written aside and renamed into place, so a reader sees all of it or none.
  async put(key: string, body: Readable): Promise<boolean> {
    await mkdir(this.temporary, { recursive: true });
    const temporary = join(this.temporary, `blob-${randomUUID()}`);
    try {
      const hash = createHash("sha256");
      body.on("data", (chunk: Buffer) => hash.update(chunk));
      await pipeline(body, createWriteStream(temporary));
      if (hash.digest("hex") !== key) return false;
      const path = this.path(key);
      await mkdir(dirname(path), { recursive: true });
      await rename(temporary, path);
      return true;
    } finally {
      await rm(temporary, { force: true });
    }
  }
}

// How much a stream may have waiting to be sent before it's dropped.
const STREAM_BUFFER_BYTES = 8 * 1024 * 1024;

// Once a response can take more, or has closed.
function drained(response: ServerResponse): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      response.off("drain", done);
      response.off("close", done);
      resolve();
    };
    response.on("drain", done);
    response.on("close", done);
  });
}

// A project's logs and metrics, and the responses streaming them.
export class ProjectData {
  readonly hub = new Hub();
  readonly service: DataService;
  private readonly sql: NodeSql;
  private readonly streams = new Set<ServerResponse>();

  constructor(path: string, config: DataConfig) {
    mkdirSync(dirname(path), { recursive: true });
    this.sql = new NodeSql(path);
    this.service = new DataService(new SqliteStore(this.sql), this.hub, () => Date.now(), config);
  }

  respond(reply: Reply, response: ServerResponse): void {
    if (reply.type === "response") {
      response.writeHead(reply.status, reply.headers).end(reply.body);
      return;
    }
    response.writeHead(200, reply.headers);
    // What arrives while the history is being sent waits behind it. Subscribed
    // straight away, as the history stops at what was there when it was asked
    // for.
    let held: string[] | null = [];
    let heldBytes = 0;
    const unsubscribe = this.hub.subscribe(reply.subscription, (frame) => {
      // A client that can't keep up isn't kept waiting on for ever.
      if (heldBytes + response.writableLength > STREAM_BUFFER_BYTES) {
        response.destroy();
      } else if (held) {
        held.push(frame);
        heldBytes += frame.length;
      } else {
        response.write(frame);
      }
    });
    this.streams.add(response);
    response.on("close", () => {
      unsubscribe();
      this.streams.delete(response);
    });
    void (async () => {
      // A page at a time, each read once the last has gone.
      for (const frame of reply.frames) {
        if (response.destroyed) return;
        if (!response.write(frame)) await drained(response);
      }
      for (const frame of held) response.write(frame);
      held = null;
      heldBytes = 0;
    })().catch((error: unknown) => {
      console.error(error);
      response.destroy();
    });
  }

  handle(
    feed: "logs" | "metrics",
    request: DataRequest,
    grant: Grant,
    response: ServerResponse,
  ): void {
    this.respond(this.service.handle(feed, request, grant), response);
  }

  stop(): void {
    for (const response of this.streams) response.end();
    this.sql.close();
  }
}

export async function blobs(
  store: FsBlobStore,
  key: string,
  request: IncomingMessage,
  response: ServerResponse,
): Promise<void> {
  const reply = await serveBlob(store, {
    method: request.method ?? "GET",
    key,
    range: request.headers.range,
    body: () => request,
  });
  response.writeHead(reply.status, reply.headers);
  if (reply.body === undefined || typeof reply.body === "string" || request.method === "HEAD") {
    response.end(typeof reply.body === "string" ? reply.body : undefined);
  } else {
    await pipeline(reply.body, response);
  }
}
