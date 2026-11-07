import { createHash, randomBytes, randomUUID } from "node:crypto";
import {
  createReadStream,
  createWriteStream,
  mkdirSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
} from "node:fs";
import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from "node:http";
import { dirname, join } from "node:path";
import type { Duplex } from "node:stream";
import { pipeline } from "node:stream/promises";
import {
  type Connection,
  type Effect,
  Engine,
  type EngineConfig,
  type HttpRequest,
  resolveProject,
  type RoutingConfig,
} from "@coflux/core";
import { type WebSocket, WebSocketServer } from "ws";
import { NodeSql } from "./sql.ts";

const BLOB_KEY = /^[0-9a-f]{64}$/;

interface Socket {
  ws: WebSocket;
  attachment: unknown;
}

// One project: an engine, its database and the sockets connected to it.
class Project {
  readonly sockets = new Map<string, Socket>();
  readonly sql: NodeSql;
  readonly engine: Engine;
  private timer: NodeJS.Timeout | null = null;

  constructor(path: string, config: EngineConfig) {
    mkdirSync(dirname(path), { recursive: true });
    this.sql = new NodeSql(path);
    const project = this;
    this.engine = new Engine(
      {
        sql: this.sql,
        now: () => Date.now(),
        random: (bytes) => randomBytes(bytes),
        connections(): Connection[] {
          return [...project.sockets].map(([id, s]) => ({
            id,
            attachment: s.attachment,
          }));
        },
        dispatch: (effects) => this.dispatch(effects),
      },
      config,
    );
  }

  private dispatch(effects: Effect[]): void {
    for (const effect of effects) {
      switch (effect.type) {
        case "send":
          this.sockets.get(effect.conn)?.ws.send(effect.frame);
          break;
        case "close":
          this.sockets.get(effect.conn)?.ws.close(effect.code, effect.reason);
          break;
        case "attach": {
          const socket = this.sockets.get(effect.conn);
          if (socket) socket.attachment = effect.attachment;
          break;
        }
        case "wakeAt":
          if (this.timer) clearTimeout(this.timer);
          this.timer = null;
          if (effect.at !== null) {
            const delay = Math.max(0, effect.at - Date.now());
            this.timer = setTimeout(() => this.engine.wake(), delay);
          }
          break;
      }
    }
  }

  stop(): void {
    if (this.timer) clearTimeout(this.timer);
    for (const { ws } of this.sockets.values()) ws.terminate();
    this.sql.close();
  }
}

export interface ServerConfig {
  port: number;
  dataDir: string;
  routing: RoutingConfig;
  engine: EngineConfig;
  allowOrigins: string[];
}

export function config(env: NodeJS.ProcessEnv): ServerConfig {
  const version = readFileSync(
    new URL("../../../VERSION", import.meta.url),
    "utf8",
  ).trim();
  const minor = /^0\.(\d+)/.exec(version)?.[1];
  const major = /^(\d+)\./.exec(version)?.[1];
  return {
    port: Number(env["PORT"] ?? 7777),
    dataDir: env["COFLUX_DATA_DIR"] ?? "data",
    routing: {
      project: env["COFLUX_PROJECT"] ?? null,
      publicHost: env["COFLUX_PUBLIC_HOST"] ?? null,
    },
    engine: {
      version,
      apiVersion: minor !== undefined ? `0.${minor}` : (major ?? version),
      requireAuth: (env["COFLUX_REQUIRE_AUTH"] ?? "true").toLowerCase() !== "false",
      superTokenHash: env["COFLUX_SUPER_TOKEN_HASH"] ?? null,
      secret: env["COFLUX_SECRET"] || null,
      studioUrl: (env["COFLUX_STUDIO_URL"] ?? "https://studio.coflux.com").replace(/\/+$/, ""),
      studioTeams: list(env["COFLUX_STUDIO_TEAMS"]) ?? null,
      launcherTypes: list(env["COFLUX_LAUNCHER_TYPES"]) ?? [],
    },
    allowOrigins: list(env["COFLUX_ALLOW_ORIGINS"]) ?? [],
  };
}

// A comma-separated list, or undefined for one that's unset or empty.
function list(value: string | undefined): string[] | undefined {
  const items = (value ?? "").split(",").map((s) => s.trim()).filter(Boolean);
  return items.length > 0 ? items : undefined;
}

// Whatever the engine needs fetched before it can answer, such as Studio's keys.
async function prefetch(engine: Engine, request: HttpRequest): Promise<void> {
  const url = engine.prefetch(request);
  if (url === null) return;
  try {
    const response = await fetch(url, { signal: AbortSignal.timeout(10_000) });
    engine.fetched(url, response.status, await response.text());
  } catch {
    engine.fetched(url, 0, "");
  }
}

export function start(config: ServerConfig): Promise<{ server: Server; stop(): void }> {
  const projects = new Map<string, Project>();
  const sockets = new WebSocketServer({ noServer: true, handleProtocols: chooseProtocol });

  function project(id: string): Project {
    let found = projects.get(id);
    if (!found) {
      const path = join(config.dataDir, "projects", id, "engine.sqlite");
      found = new Project(path, { ...config.engine, project: id });
      projects.set(id, found);
    }
    return found;
  }

  function resolve(request: IncomingMessage) {
    const header = request.headers["x-project"];
    const url = new URL(request.url ?? "/", "http://localhost");
    return resolveProject(
      config.routing,
      request.headers.host,
      (Array.isArray(header) ? header[0] : header) ?? url.searchParams.get("project") ?? undefined,
    );
  }

  function toRequest(request: IncomingMessage, body: string): HttpRequest {
    const url = new URL(request.url ?? "/", "http://localhost");
    return {
      method: request.method ?? "GET",
      path: url.pathname,
      query: Object.fromEntries(url.searchParams),
      headers: request.headers as Record<string, string | undefined>,
      body,
    };
  }

  function cors(request: IncomingMessage, response: ServerResponse): void {
    const origin = request.headers.origin;
    if (origin && config.allowOrigins.includes(origin)) {
      response.setHeader("access-control-allow-origin", origin);
      response.setHeader("access-control-allow-headers", "*");
      response.setHeader("access-control-allow-methods", "*");
    }
  }

  async function blobs(
    request: IncomingMessage,
    response: ServerResponse,
    key: string | undefined,
  ): Promise<void> {
    if (!key || !BLOB_KEY.test(key)) {
      response.writeHead(400).end();
      return;
    }
    const path = join(config.dataDir, "blobs", key.slice(0, 2), key.slice(2));
    if (request.method === "PUT") {
      const temporary = join(config.dataDir, "blobs", `tmp-${randomUUID()}`);
      mkdirSync(dirname(path), { recursive: true });
      const hash = createHash("sha256");
      request.on("data", (chunk) => hash.update(chunk));
      await pipeline(request, createWriteStream(temporary));
      if (hash.digest("hex") !== key) {
        rmSync(temporary);
        response.writeHead(400).end();
        return;
      }
      renameSync(temporary, path);
      response.writeHead(204).end();
      return;
    }
    let size: number;
    try {
      size = statSync(path).size;
    } catch {
      response.writeHead(404).end();
      return;
    }
    response.writeHead(200, { "content-length": size, "accept-ranges": "bytes" });
    if (request.method === "HEAD") response.end();
    else await pipeline(createReadStream(path), response);
  }

  const server = createServer((request, response) => {
    void (async () => {
      cors(request, response);
      if (request.method === "OPTIONS") {
        response.writeHead(204).end();
        return;
      }
      const resolved = resolve(request);
      if (!resolved.ok) {
        response
          .writeHead(resolved.status, { "content-type": "application/json" })
          .end(JSON.stringify({ error: resolved.error }));
        return;
      }
      const url = new URL(request.url ?? "/", "http://localhost");
      const { engine } = project(resolved.project);
      await prefetch(engine, toRequest(request, ""));
      if (url.pathname.startsWith("/blobs/")) {
        const token = /^Bearer (.+)$/.exec(request.headers.authorization ?? "")?.[1];
        if (!engine.authorizedForData(token ?? null, request.headers.host)) {
          response.writeHead(401).end();
          return;
        }
        await blobs(request, response, url.pathname.slice("/blobs/".length));
        return;
      }
      const chunks: Buffer[] = [];
      for await (const chunk of request) chunks.push(chunk as Buffer);
      const reply = engine.http(toRequest(request, Buffer.concat(chunks).toString()));
      response.writeHead(reply.status, reply.headers).end(reply.body);
    })().catch((error: unknown) => {
      console.error(error);
      if (!response.headersSent) response.writeHead(500);
      response.end();
    });
  });

  async function upgrade(
    request: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<void> {
    const resolved = resolve(request);
    if (!resolved.ok) {
      socket.end(`HTTP/1.1 ${resolved.status} Error\r\nconnection: close\r\n\r\n`);
      return;
  }
  const target = project(resolved.project);
  await prefetch(target.engine, toRequest(request, ""));
  const upgrade = target.engine.upgrade(toRequest(request, ""));
  if (!upgrade.ok) {
    const { status, body = "" } = upgrade.response;
    socket.end(
      `HTTP/1.1 ${status} Error\r\ncontent-type: application/json\r\n` +
        `content-length: ${Buffer.byteLength(body)}\r\nconnection: close\r\n\r\n${body}`,
    );
    return;
  }
  sockets.handleUpgrade(request, socket, head, (ws) => {
    const id = randomUUID();
    target.sockets.set(id, { ws, attachment: upgrade.attachment });
    ws.on("message", (data) => {
      try {
        target.engine.message(id, data.toString());
      } catch (error) {
        console.error(error);
        ws.close(4000, "protocol_error");
      }
    });
    ws.on("close", () => {
      target.sockets.delete(id);
      target.engine.closed(id);
    });
    target.engine.opened(id, upgrade.attachment);
  });
  }

  server.on("upgrade", (request, socket, head) => {
    upgrade(request, socket, head).catch((error: unknown) => {
      console.error(error);
      socket.destroy();
    });
  });

  return new Promise((resolvePromise) => {
    server.listen(config.port, () => {
      resolvePromise({
        server,
        stop() {
          server.close();
          for (const p of projects.values()) p.stop();
        },
      });
    });
  });
}

function chooseProtocol(protocols: Set<string>): string | false {
  return protocols.has("v1") ? "v1" : false;
}
