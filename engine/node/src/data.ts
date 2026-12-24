// The data plane on Node: logs and metrics in a SQLite database per project,
// blobs on the filesystem, and tails held as open sockets.

import { createHash, randomUUID } from "node:crypto";
import { createWriteStream, mkdirSync } from "node:fs";
import { mkdir, open, rename, rm, stat } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import { dirname, join } from "node:path";
import type { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import {
  type BlobStore,
  type Grant,
  Hub,
  NEXT,
  SqliteStore,
  type Tail,
  type TelemetryConfig,
  type TelemetryRequest,
  TelemetryService,
  serveBlob,
} from "@coflux/data";
import type { WebSocket } from "ws";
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

// How much a tail may have waiting to be sent before it's dropped.
const TAIL_SEND_LIMIT = 8 * 1024 * 1024;

// A project's logs and metrics, and the sockets tailing them.
export class ProjectTelemetry {
  readonly hub = new Hub();
  readonly service: TelemetryService;
  private readonly sql: NodeSql;
  // Each with the service token it was opened with, if it was, and what ends
  // it.
  private readonly tails = new Map<
    WebSocket,
    { token: string | null; end: (reason: string) => void }
  >();

  constructor(path: string, config: TelemetryConfig) {
    mkdirSync(dirname(path), { recursive: true });
    this.sql = new NodeSql(path);
    this.service = new TelemetryService(new SqliteStore(this.sql), this.hub, () => Date.now(), config);
  }

  handle(
    feed: "logs" | "metrics",
    request: TelemetryRequest,
    grant: Grant,
    response: ServerResponse,
  ): void {
    const reply = this.service.handle(feed, request, grant);
    response.writeHead(reply.status, reply.headers).end(reply.body);
  }

  // Holds a tail's socket: the first page of its history goes straight away,
  // and each one after as it's asked for. Subscribed in the same turn as the
  // tail was opened, as its history stops at what was stored then. Its token
  // expiring is noticed when there's something to send, as for a topic's
  // connection.
  tail(ws: WebSocket, opened: Tail): void {
    let tail = opened;
    const end = (reason: string) => {
      unsubscribe();
      ws.close(4000, reason);
    };
    const expired = () => {
      if (!this.service.expired(tail)) return false;
      end("token_expired");
      return true;
    };
    const page = () => {
      if (expired()) return;
      const next = this.service.page(tail);
      if (!next) return;
      tail = next.tail;
      ws.send(next.frame);
    };
    const unsubscribe = this.hub.subscribe(tail.subscription, (frame) => {
      if (expired()) return;
      // A client that can't keep up isn't kept waiting on for ever.
      if (ws.bufferedAmount > TAIL_SEND_LIMIT) ws.terminate();
      else ws.send(frame);
    });
    this.tails.set(ws, { token: tail.token, end });
    ws.on("error", socketFailed);
    ws.on("message", (data) => {
      try {
        if (data.toString() !== NEXT) ws.close(4000, "protocol_error");
        else page();
      } catch (error) {
        console.error(error);
        ws.terminate();
      }
    });
    ws.on("close", () => {
      unsubscribe();
      this.tails.delete(ws);
    });
    page();
  }

  // Ends the tails opened with a service token that's been revoked.
  revoke(token: string): void {
    for (const tail of [...this.tails.values()]) {
      if (tail.token === token) tail.end("token_revoked");
    }
  }

  stop(): void {
    for (const ws of this.tails.keys()) ws.terminate();
    this.sql.close();
  }
}

// A socket whose client broke the protocol, sent more than it may, or went
// away. It closes itself, but an error nothing listens for ends the process.
export function socketFailed(error: Error): void {
  console.warn(`socket failed: ${error.message}`);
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
    // Closed here if the client goes (which it can before this starts, when
    // the pipeline leaves the file open), as an open file that's collected
    // stops the process.
    try {
      await pipeline(reply.body, response);
    } catch {
      reply.body.destroy();
    }
  }
}
