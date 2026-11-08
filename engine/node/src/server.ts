import { randomBytes, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, readdirSync } from "node:fs";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from "node:http";
import { dirname, join } from "node:path";
import type { Duplex } from "node:stream";
import {
  type Connection,
  type Effect,
  Engine,
  type EngineConfig,
  type HttpRequest,
  type LaunchResult,
  type Need,
  resolveProject,
  type RoutingConfig,
} from "@coflux/core";
import type { DataConfig } from "@coflux/data";
import { type WebSocket, WebSocketServer } from "ws";
import { FsBlobStore, ProjectData, blobs } from "./data.ts";
import { Launchers } from "./launchers/index.ts";
import { NodeSql } from "./sql.ts";

const COLD_KEY = /^[A-Za-z0-9_-]+$/;

interface Socket {
  ws: WebSocket;
  attachment: unknown;
}

// One project: an engine, its database and the sockets connected to it.
class Project {
  readonly sockets = new Map<string, Socket>();
  readonly sql: NodeSql;
  readonly engine: Engine;
  // Cold storage writes under way, which a response waits for.
  readonly puts = new Set<Promise<void>>();
  private readonly dir: string;
  private readonly archive: string;
  private timer: NodeJS.Timeout | null = null;
  private dataStore: ProjectData | null = null;

  constructor(
    path: string,
    config: EngineConfig,
    private readonly dataConfig: DataConfig,
    private readonly launchers: Launchers,
  ) {
    this.dir = dirname(path);
    mkdirSync(this.dir, { recursive: true });
    this.archive = join(this.dir, "archive");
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
        case "coldPut": {
          const put = this.coldPut(effect.key, effect.body).finally(() => this.puts.delete(put));
          this.puts.add(put);
          break;
        }
        case "coldGet":
          void this.coldGet(effect.key);
          break;
        case "launch":
          void this.launch(effect);
          break;
        case "poll":
          void this.poll(effect);
          break;
        case "stop":
          void this.stopWorker(effect);
          break;
      }
    }
  }

  private async launch(effect: Extract<Effect, { type: "launch" }>): Promise<void> {
    const launcher = this.launchers.get(effect.launcher.type);
    let result: LaunchResult;
    if (!launcher) {
      result = { ok: false, error: "launch_unsupported" };
    } else {
      try {
        result = await launcher.launch({
          worker: effect.worker,
          pool: effect.pool,
          launcher: effect.launcher,
          env: effect.env,
          args: effect.args,
          onExit: () => this.callback(() => this.engine.workerExited(effect.worker)),
        });
      } catch (error) {
        console.error(error);
        result = { ok: false, error: "launch_crashed" };
      }
    }
    let wanted = true;
    this.callback(() => {
      wanted = this.engine.launched(effect.worker, result);
    });
    // Nothing will ever connect to it, and only this knows how to reach it.
    if (!wanted && result.ok && launcher) {
      await launcher.stop(result.data, effect.launcher).catch((error: unknown) => console.error(error));
    }
  }

  private async poll(effect: Extract<Effect, { type: "poll" }>): Promise<void> {
    const launcher = this.launchers.get(effect.launcher.type);
    const result = launcher
      ? await launcher.poll(effect.data, effect.launcher).catch((error: unknown) => {
          console.error(error);
          return { status: "failed" as const, reason: "poll_crashed" };
        })
      : { status: "failed" as const, reason: "launcher_unsupported" };
    this.callback(() => this.engine.polled(effect.worker, result));
  }

  private async stopWorker(effect: Extract<Effect, { type: "stop" }>): Promise<void> {
    const launcher = this.launchers.get(effect.launcher.type);
    const result = launcher
      ? await launcher.stop(effect.data, effect.launcher).catch((error: unknown) => {
          console.error(error);
          return { ok: false as const, error: "stop_crashed" };
        })
      : { ok: false as const, error: "launcher_unsupported" };
    this.callback(() => this.engine.stopped(effect.worker, result));
  }

  // A file per run, replaced whole by a rename.
  private async coldPut(key: string, body: string): Promise<void> {
    let ok = COLD_KEY.test(key);
    if (ok) {
      const temporary = join(this.archive, `tmp-${randomUUID()}`);
      try {
        await mkdir(this.archive, { recursive: true });
        await writeFile(temporary, body);
        await rename(temporary, join(this.archive, key));
      } catch (error) {
        console.error(error);
        ok = false;
        await rm(temporary, { force: true });
      }
    }
    this.callback(() => this.engine.coldStored(key, ok));
  }

  // A callback that fails is the engine's problem, not the request's that
  // happened to be waiting on it.
  private callback(fn: () => void): void {
    try {
      fn();
    } catch (error) {
      console.error(error);
    }
  }

  async coldGet(key: string): Promise<void> {
    let body: string | null = null;
    if (COLD_KEY.test(key)) {
      try {
        body = await readFile(join(this.archive, key), "utf8");
      } catch {
        body = null;
      }
    }
    this.callback(() => this.engine.coldLoaded(key, body));
  }

  // Logs and metrics, in a database of their own, opened when first used.
  get data(): ProjectData {
    this.dataStore ??= new ProjectData(join(this.dir, "data.sqlite"), this.dataConfig);
    return this.dataStore;
  }

  stop(): void {
    if (this.timer) clearTimeout(this.timer);
    for (const { ws } of this.sockets.values()) ws.terminate();
    this.dataStore?.stop();
    this.sql.close();
  }
}

export interface ServerConfig {
  port: number;
  dataDir: string;
  routing: RoutingConfig;
  engine: EngineConfig;
  data: DataConfig;
  allowOrigins: string[];
  // What the process launcher runs.
  cliPath: string;
}

const DAY_MS = 24 * 60 * 60 * 1000;

// Set when the server is built into a single executable, which has no files of its
// own to read the version from.
declare const COFLUX_VERSION: string | undefined;

export function config(env: NodeJS.ProcessEnv): ServerConfig {
  const version =
    typeof COFLUX_VERSION === "string"
      ? COFLUX_VERSION
      : readFileSync(new URL("../../../VERSION", import.meta.url), "utf8").trim();
  const minor = /^0\.(\d+)/.exec(version)?.[1];
  const major = /^(\d+)\./.exec(version)?.[1];
  return {
    port: Number(env["PORT"] ?? 7777),
    dataDir: env["COFLUX_DATA_DIR"] ?? "data",
    routing: {
      // With nothing to say which project a request is for, there's one, as
      // `coflux server` sets up. Otherwise every request would be refused.
      project:
        env["COFLUX_PROJECT"] ??
        (env["COFLUX_PUBLIC_HOST"]?.startsWith("%") ? null : "default"),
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
      ...(env["COFLUX_ARCHIVE_THRESHOLD"]
        ? { archiveThreshold: Number(env["COFLUX_ARCHIVE_THRESHOLD"]) }
        : {}),
    },
    // Days to keep logs and metrics for, with 0 for ever.
    data: { retentionMs: retention(env["COFLUX_DATA_RETENTION_DAYS"]) },
    allowOrigins: list(env["COFLUX_ALLOW_ORIGINS"]) ?? [],
    cliPath: env["COFLUX_CLI_PATH"] || "coflux",
  };
}

// What a project's launched workers connect to: the public host, with the
// project in place of a `%`, or else this server.
function serverHost(config: ServerConfig, project: string): string {
  const { publicHost } = config.routing;
  if (publicHost) return publicHost.replace("%", project);
  return config.port === 80 || config.port === 443 ? "localhost" : `localhost:${config.port}`;
}

function retention(value: string | undefined): number | null {
  const days = Number(value || 30);
  if (!Number.isFinite(days) || days < 0) throw new Error("invalid COFLUX_DATA_RETENTION_DAYS");
  return days === 0 ? null : days * DAY_MS;
}

// A comma-separated list, or undefined for one that's unset or empty.
function list(value: string | undefined): string[] | undefined {
  const items = (value ?? "").split(",").map((s) => s.trim()).filter(Boolean);
  return items.length > 0 ? items : undefined;
}

// Whatever the engine needs fetched before it can answer, such as Studio's keys
// or archived runs. What one round fetches can show what the next needs.
async function prefetch(project: Project, request: HttpRequest): Promise<void> {
  const { engine } = project;
  for (let round = 0; round < 3; round++) {
    const needs = engine.prefetch(request);
    if (needs.length === 0) return;
    await Promise.all(needs.map((need) => fetchNeed(project, need)));
  }
}

async function fetchNeed(project: Project, need: Need): Promise<void> {
  if (need.type === "cold") return project.coldGet(need.key);
  const { engine } = project;
  try {
    const response = await fetch(need.url, { signal: AbortSignal.timeout(10_000) });
    engine.fetched(need.url, response.status, await response.text());
  } catch {
    engine.fetched(need.url, 0, "");
  }
}

export function start(config: ServerConfig): Promise<{ server: Server; stop(): void }> {
  const projects = new Map<string, Project>();
  const sockets = new WebSocketServer({ noServer: true, handleProtocols: chooseProtocol });
  const launchers = new Launchers(
    config.engine.launcherTypes ?? [],
    config.cliPath,
    join(config.dataDir, "workers"),
  );

  function project(id: string): Project {
    let found = projects.get(id);
    if (!found) {
      const path = join(config.dataDir, "projects", id, "engine.sqlite");
      found = new Project(
        path,
        { ...config.engine, project: id, serverHost: serverHost(config, id) },
        config.data,
        launchers,
      );
      projects.set(id, found);
    }
    return found;
  }

  // Every project there already is, so that workers launched before a restart
  // are watched again without waiting for a request to bring their project up.
  const projectsDir = join(config.dataDir, "projects");
  if (existsSync(projectsDir)) {
    for (const id of readdirSync(projectsDir)) {
      if (existsSync(join(projectsDir, id, "engine.sqlite"))) project(id);
    }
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
    response.setHeader("access-control-allow-methods", "OPTIONS, GET, POST, PUT, PATCH, DELETE");
    response.setHeader(
      "access-control-allow-headers",
      "content-type,authorization,x-api-version,x-project,range",
    );
    response.setHeader(
      "access-control-expose-headers",
      "content-length,content-range,accept-ranges",
    );
    response.setHeader("access-control-max-age", "86400");
    const origin = request.headers.origin;
    if (origin && config.allowOrigins.some((pattern) => originMatches(origin, pattern))) {
      response.setHeader("access-control-allow-origin", origin);
    }
  }

  const blobStore = new FsBlobStore(join(config.dataDir, "blobs"), join(config.dataDir, "tmp"));

  const unauthorized = (response: ServerResponse) =>
    response
      .writeHead(401, { "content-type": "application/json" })
      .end(JSON.stringify({ error: "unauthorized" }));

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
      const target = project(resolved.project);
      const { engine } = target;
      // The data plane: authorized by the engine, and stored outside it.
      const token = /^Bearer (.+)$/.exec(request.headers.authorization ?? "")?.[1]?.trim() ?? null;
      if (url.pathname.startsWith("/blobs/")) {
        await prefetch(target, toRequest(request, ""));
        if (!engine.authorizedForData(token, request.headers.host)) {
          unauthorized(response);
          return;
        }
        await blobs(blobStore, url.pathname.slice("/blobs/".length), request, response);
        return;
      }
      const chunks: Buffer[] = [];
      for await (const chunk of request) chunks.push(chunk as Buffer);
      const engineRequest = toRequest(request, Buffer.concat(chunks).toString());
      await prefetch(target, engineRequest);
      if (url.pathname === "/logs" || url.pathname === "/metrics") {
        const grant = engine.dataGrant(token, request.headers.host);
        if (!grant) {
          unauthorized(response);
          return;
        }
        target.data.handle(url.pathname === "/logs" ? "logs" : "metrics", engineRequest, grant, response);
        return;
      }
      const reply = engine.http(engineRequest);
      // The engine authorizes rotating logs, and what it means now is
      // applying retention straight away.
      if (url.pathname === "/api/rotate_logs" && reply.status === 204) target.data.service.retain(true);
      // Whatever the request put in cold storage is there before it's answered,
      // so that a client sees the effect of, say, `rotate_epoch` straight away.
      await Promise.all(target.puts);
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
  await prefetch(target, toRequest(request, ""));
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
          launchers.stop();
        },
      });
    });
  });
}

// An allowed origin, or a pattern with a `*` standing for at least one
// character.
function originMatches(origin: string, pattern: string): boolean {
  if (origin === pattern) return true;
  const star = pattern.indexOf("*");
  if (star < 0) return false;
  const prefix = pattern.slice(0, star);
  const suffix = pattern.slice(star + 1);
  return (
    origin.length > prefix.length + suffix.length &&
    origin.startsWith(prefix) &&
    origin.endsWith(suffix)
  );
}

function chooseProtocol(protocols: Set<string>): string | false {
  return protocols.has("v1") ? "v1" : false;
}
