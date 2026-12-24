import { randomBytes, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, readdirSync } from "node:fs";
import { type FileHandle, mkdir, open, readFile, rename, rm } from "node:fs/promises";
import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from "node:http";
import { dirname, join } from "node:path";
import type { Duplex } from "node:stream";
import {
  type CheckResult,
  type Connection,
  type Effect,
  Engine,
  type EngineConfig,
  type HttpRequest,
  type LaunchResult,
  type Limits,
  type Need,
  corsHeaders,
  resolveProject,
  type RoutingConfig,
  socketToken,
  validProject,
} from "@coflux/core";
import type { TelemetryConfig } from "@coflux/data";
import { type WebSocket, WebSocketServer } from "ws";
import { FsBlobStore, ProjectTelemetry, blobs, socketFailed } from "./data.ts";
import { Launchers } from "./launchers/index.ts";
import { lockDirectory } from "./lock.ts";
import { migrateProject, needsMigration } from "./migrate/index.ts";
import { NodeSql } from "./sql.ts";

const COLD_KEY = /^[A-Za-z0-9_-]{1,100}$/;

// Cold storage on the filesystem: a file per run, replaced whole by a rename.
// Each is named by its key in hex, as keys differ by case and a filesystem may
// not.
export class FsColdStore {
  // The newest put of each key, which the next put of it waits behind.
  private readonly latest = new Map<string, { done: Promise<unknown> }>();

  constructor(private readonly dir: string) {}

  private path(key: string): string {
    return join(this.dir, Buffer.from(key).toString("hex"));
  }

  // Whether it was stored, or null if the key was put again meanwhile, in which
  // case that put is the one with the answer. Puts of a key land in the order
  // they're made: an older one landing late would replace a bundle that its
  // run's rows were deleted on the strength of.
  put(key: string, body: string): Promise<boolean | null> {
    const previous = this.latest.get(key)?.done;
    const turn = { done: Promise.resolve() as Promise<unknown> };
    this.latest.set(key, turn);
    const put = (async () => {
      await previous;
      if (this.latest.get(key) !== turn) return null;
      const ok = await this.write(key, body);
      return this.latest.get(key) === turn ? ok : null;
    })();
    turn.done = put;
    void put.then(() => {
      if (this.latest.get(key) === turn) this.latest.delete(key);
    });
    return put;
  }

  // Synced before it's renamed into place, and the rename synced after, as the
  // run's rows are deleted once this says it's stored.
  private async write(key: string, body: string): Promise<boolean> {
    if (!COLD_KEY.test(key)) return false;
    const temporary = join(this.dir, `tmp-${randomUUID()}`);
    try {
      await mkdir(this.dir, { recursive: true });
      await withFile(temporary, "w", async (file) => {
        await file.writeFile(body);
        await file.sync();
      });
      await rename(temporary, this.path(key));
      await withFile(this.dir, "r", (dir) => dir.sync());
      return true;
    } catch (error) {
      console.error(error);
      await rm(temporary, { force: true });
      return false;
    }
  }

  async get(key: string): Promise<string | null> {
    if (!COLD_KEY.test(key)) return null;
    try {
      return await readFile(this.path(key), "utf8");
    } catch {
      return null;
    }
  }
}

async function withFile(path: string, flags: string, fn: (file: FileHandle) => Promise<void>) {
  const file = await open(path, flags);
  try {
    await fn(file);
  } finally {
    await file.close();
  }
}

interface Socket {
  ws: WebSocket;
  attachment: unknown;
}

// How much a connection may have waiting to be sent before it's closed. A topic
// client gets everything again when it resubscribes, so it's cut off sooner
// than a worker, which is sent far less, and has its session to reconnect to.
const TOPICS_SEND_LIMIT = 8 * 1024 * 1024;
const WORKER_SEND_LIMIT = 64 * 1024 * 1024;

const sendLimit = (attachment: unknown) =>
  (attachment as { kind?: string } | null)?.kind === "topics" ? TOPICS_SEND_LIMIT : WORKER_SEND_LIMIT;

// One project: an engine, its database and the sockets connected to it.
class Project {
  readonly sockets = new Map<string, Socket>();
  readonly sql: NodeSql;
  readonly engine: Engine;
  // Cold storage writes under way, which a response waits for.
  readonly puts = new Set<Promise<void>>();
  private readonly dir: string;
  private readonly archive: FsColdStore;
  private timer: NodeJS.Timeout | null = null;
  private telemetryStore: ProjectTelemetry | null = null;

  constructor(
    path: string,
    config: EngineConfig,
    private readonly telemetryConfig: TelemetryConfig,
    private readonly launchers: Launchers,
  ) {
    this.dir = dirname(path);
    mkdirSync(this.dir, { recursive: true });
    this.archive = new FsColdStore(join(this.dir, "archive"));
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
        case "send": {
          const socket = this.sockets.get(effect.conn);
          if (!socket) break;
          // One that isn't reading would otherwise have everything it's sent
          // held for it. Closing it is what it would see of a restart.
          if (socket.ws.bufferedAmount > sendLimit(socket.attachment)) socket.ws.terminate();
          else socket.ws.send(effect.frame);
          break;
        }
        case "close":
          this.sockets.get(effect.conn)?.ws.close(effect.code, effect.reason);
          break;
        case "attach": {
          const socket = this.sockets.get(effect.conn);
          if (socket) socket.attachment = effect.attachment;
          break;
        }
        case "revoke":
          this.telemetryStore?.revoke(effect.token);
          break;
        case "wakeAt":
          if (this.timer) clearTimeout(this.timer);
          this.timer = null;
          if (effect.at !== null) {
            // Waking early finds nothing due, and sets the timer again.
            const delay = Math.min(Math.max(0, effect.at - Date.now()), MAX_TIMER_MS);
            this.timer = setTimeout(() => this.callback(() => this.engine.wake()), delay);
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

  private async coldPut(key: string, body: string): Promise<void> {
    const ok = await this.archive.put(key, body);
    if (ok !== null) this.callback(() => this.engine.coldStored(key, ok));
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
    const body = await this.archive.get(key);
    this.callback(() => this.engine.coldLoaded(key, body));
  }

  async check(need: Extract<Need, { type: "check" }>): Promise<void> {
    const { key, ...request } = need;
    const launcher = this.launchers.get(request.launcher.type);
    const result: CheckResult = launcher
      ? await launcher.check(request).catch((error: unknown) => {
          console.error(error);
          return { ok: false as const, error: "check_crashed" };
        })
      : { ok: false, error: "launch_unsupported" };
    this.callback(() => this.engine.checked(key, result));
  }

  // Logs and metrics, in a database of their own, opened when first used.
  get telemetry(): ProjectTelemetry {
    this.telemetryStore ??= new ProjectTelemetry(
      join(this.dir, "telemetry.sqlite"),
      this.telemetryConfig,
    );
    return this.telemetryStore;
  }

  stop(): void {
    if (this.timer) clearTimeout(this.timer);
    for (const { ws } of this.sockets.values()) ws.terminate();
    this.telemetryStore?.stop();
    this.sql.close();
  }
}

export interface ServerConfig {
  port: number;
  dataDir: string;
  routing: RoutingConfig;
  engine: EngineConfig;
  telemetry: TelemetryConfig;
  allowOrigins: string[];
  // What the process launcher runs.
  cliPath: string;
}

const DAY_MS = 24 * 60 * 60 * 1000;

// The longest a timer can wait. One set for longer goes off straight away.
const MAX_TIMER_MS = 2 ** 31 - 1;

// Set when the engine is built into a single executable, which has no files of its
// own to read the version from.
declare const COFLUX_VERSION: string | undefined;

export function config(env: NodeJS.ProcessEnv): ServerConfig {
  const version =
    typeof COFLUX_VERSION === "string"
      ? COFLUX_VERSION
      : readFileSync(new URL("../../../VERSION", import.meta.url), "utf8").trim();
  const minor = /^0\.(\d+)/.exec(version)?.[1];
  const major = /^(\d+)\./.exec(version)?.[1];
  // With nothing to say which project a request is for, there's one, as
  // `coflux engine` sets up. Otherwise every request would be refused.
  const project =
    env["COFLUX_PROJECT"] ?? (env["COFLUX_PUBLIC_HOST"]?.startsWith("%") ? null : "default");
  // Rather than refusing every request.
  if (project !== null && !validProject(project)) throw new Error("invalid COFLUX_PROJECT");
  return {
    port: Number(env["PORT"] ?? 7777),
    dataDir: env["COFLUX_DATA_DIR"] ?? "data",
    routing: { project, publicHost: env["COFLUX_PUBLIC_HOST"] ?? null },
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
      hold: hold(env["COFLUX_HOLD"]),
      limits: limits(env),
    },
    // Days to keep logs and metrics for, with 0 for ever.
    telemetry: { retentionMs: retention(env["COFLUX_TELEMETRY_RETENTION_DAYS"]) },
    // Studio itself by default, so that it works without configuring. Set empty to
    // allow none.
    allowOrigins:
      env["COFLUX_ALLOW_ORIGINS"] === undefined
        ? ["https://studio.coflux.com"]
        : (list(env["COFLUX_ALLOW_ORIGINS"]) ?? []),
    cliPath: env["COFLUX_CLI_PATH"] || "coflux",
  };
}

// What a project's launched workers connect to: the public host, with the
// project in place of a `%`, or else this engine.
function engineHost(config: ServerConfig, project: string): string {
  const { publicHost } = config.routing;
  if (publicHost) return publicHost.replace("%", project);
  return config.port === 80 || config.port === 443 ? "localhost" : `localhost:${config.port}`;
}

function retention(value: string | undefined): number | null {
  const days = Number(value || 30);
  if (!Number.isFinite(days) || days < 0) throw new Error("invalid COFLUX_TELEMETRY_RETENTION_DAYS");
  return days === 0 ? null : days * DAY_MS;
}

// Every project is on hold for this reason, if one's given: a word for
// whoever asks why nothing's running.
function hold(reason: string | undefined): { reason: string } | null {
  if (!reason) return null;
  if (!/^[a-z0-9_]{1,64}$/.test(reason)) throw new Error("invalid COFLUX_HOLD");
  return { reason };
}

const LIMITS = {
  COFLUX_MAX_RUN_STEPS: "runSteps",
  COFLUX_MAX_WORKERS: "workers",
  COFLUX_MAX_QUEUED: "queued",
} as const;

// The limits each project has, which is none that aren't set.
function limits(env: NodeJS.ProcessEnv): Limits {
  const found: Limits = {};
  for (const [name, limit] of Object.entries(LIMITS)) {
    const value = env[name];
    if (!value) continue;
    const max = Number(value);
    if (!Number.isSafeInteger(max) || max < 1) throw new Error(`invalid ${name}`);
    found[limit] = max;
  }
  return found;
}

// A comma-separated list, or undefined for one that's unset or empty.
function list(value: string | undefined): string[] | undefined {
  const items = (value ?? "").split(",").map((s) => s.trim()).filter(Boolean);
  return items.length > 0 ? items : undefined;
}

// A project's data from the Elixir server, brought over before the engine opens
// it. A failure stops the engine from starting, rather than starting the project
// afresh: that would look like its data had gone, and an engine database, once
// there, means it's not migrated again.
function migrateFromElixir(id: string, dir: string, telemetry: TelemetryConfig): void {
  console.log(`Migrating project "${id}" from the Elixir server's data...`);
  const report = migrateProject(dir, {
    retentionMs: telemetry.retentionMs,
    log: (message) => console.log(`  ${message}`),
  });
  console.log(
    `  Done: ${report.runs} runs, ${report.assets} assets, ${report.messages} log messages, ` +
      `${report.points} metric points.`,
  );
  if (report.assigned > 0) {
    console.log(
      `  ${report.assigned} executions were running. They'll be treated as abandoned once ` +
        "their workers' sessions time out, and retried if their steps allow.",
    );
  }
  if (report.stranded > 0) {
    console.log(
      `  ${report.stranded} executions were left unfinished in an older epoch, where the Elixir ` +
        "server no longer ran them. They've been marked as abandoned.",
    );
  }
  if (report.activeWorkers > 0) {
    console.log(
      `  ${report.activeWorkers} workers the Elixir server launched for pools may still be ` +
        "running. This engine doesn't manage them, so stop any that are.",
    );
  }
  for (const { run, error } of report.failed) {
    console.warn(`  Run ${run} couldn't be migrated: ${error}`);
  }
}

type Fetcher = Pick<Project, "engine" | "coldGet" | "check">;

// Whatever the engine needs fetched before it can answer, such as Studio's keys
// or archived runs. What one round fetches can show what the next needs.
async function prefetch(project: Fetcher, request: HttpRequest): Promise<void> {
  const { engine } = project;
  for (let round = 0; round < 3; round++) {
    const needs = engine.prefetch(request);
    if (needs.length === 0) return;
    await Promise.all(needs.map((need) => fetchNeed(project, need)));
  }
}

async function fetchNeed(project: Fetcher, need: Need): Promise<void> {
  if (need.type === "cold") return project.coldGet(need.key);
  if (need.type === "check") return project.check(need);
  const { engine } = project;
  try {
    const response = await fetch(need.url, { signal: AbortSignal.timeout(10_000) });
    engine.fetched(need.url, response.status, await response.text());
  } catch {
    engine.fetched(need.url, 0, "");
  }
}

export function start(config: ServerConfig): Promise<{ server: Server; stop(): void }> {
  const unlock = lockDirectory(config.dataDir);
  const projects = new Map<string, Project>();
  const accept = (maxPayload: number) =>
    new WebSocketServer({ noServer: true, handleProtocols: chooseProtocol, maxPayload });
  const workerSockets = accept(MAX_WORKER_MESSAGE_BYTES);
  const clientSockets = accept(MAX_CLIENT_MESSAGE_BYTES);
  const launchers = new Launchers(
    config.engine.launcherTypes ?? [],
    config.cliPath,
    join(config.dataDir, "workers"),
  );

  const engineConfig = (id: string): EngineConfig => ({
    ...config.engine,
    project: id,
    engineHost: engineHost(config, id),
  });

  function project(id: string): Project {
    let found = projects.get(id);
    if (!found) {
      const path = join(config.dataDir, "projects", id, "engine.sqlite");
      found = new Project(path, engineConfig(id), config.telemetry, launchers);
      projects.set(id, found);
    }
    return found;
  }

  // A project, if it's there already or the request may bring it into being.
  // Making one costs a directory and a database, so it isn't done for a
  // request that a project with nothing in it yet wouldn't let in: asked of an
  // engine in memory, as only a super token, Studio's tokens, or no auth at
  // all, can reach a project before it has tokens of its own. A worker can't
  // have a session with it either.
  async function reach(id: string, request: IncomingMessage, upgrade: boolean): Promise<Project | null> {
    const found = projects.get(id);
    if (found) return found;
    const sql = new NodeSql(":memory:");
    try {
      const engine = new Engine(
        {
          sql,
          now: () => Date.now(),
          random: (bytes) => randomBytes(bytes),
          connections: () => [],
          dispatch: () => {},
        },
        engineConfig(id),
      );
      const probe = toRequest(request, "");
      await prefetch({ engine, coldGet: async () => {}, check: async () => {} }, probe);
      const admitted =
        upgrade && !feedOf(probe.path)
          ? probe.path !== "/worker" && engine.upgrade(probe).ok
          : engine.authorizedForData(bearer(request), request.headers.host);
      return admitted ? project(id) : null;
    } finally {
      sql.close();
    }
  }

  // Every project there already is, so that workers launched before a restart
  // are watched again without waiting for a request to bring their project up.
  // One the Elixir server left is brought over first.
  const projectsDir = join(config.dataDir, "projects");
  if (existsSync(projectsDir)) {
    for (const id of readdirSync(projectsDir)) {
      if (!validProject(id)) continue;
      const dir = join(projectsDir, id);
      if (needsMigration(dir)) migrateFromElixir(id, dir, config.telemetry);
      if (existsSync(join(dir, "engine.sqlite"))) project(id);
    }
  }

  function resolve(request: IncomingMessage) {
    return resolveProject(config.routing, request.headers.host);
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
    const headers = corsHeaders(request.headers.origin, config.allowOrigins);
    for (const [name, value] of Object.entries(headers)) response.setHeader(name, value);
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
      const target = await reach(resolved.project, request, false);
      if (!target) {
        unauthorized(response);
        return;
      }
      const { engine } = target;
      // The data plane: authorized by the engine, and stored outside it.
      const token = bearer(request);
      if (url.pathname.startsWith("/blobs/")) {
        await prefetch(target, toRequest(request, ""));
        if (!engine.authorizedForData(token, request.headers.host)) {
          unauthorized(response);
          return;
        }
        await blobs(blobStore, url.pathname.slice("/blobs/".length), request, response);
        return;
      }
      const body = await readBody(request);
      if (body === null) {
        // Left unread, so the connection can't be used again.
        response
          .writeHead(413, { "content-type": "application/json", connection: "close" })
          .end(JSON.stringify({ error: "too_large" }));
        return;
      }
      const engineRequest = toRequest(request, body);
      await prefetch(target, engineRequest);
      const feed = feedOf(url.pathname);
      if (feed) {
        const grant = engine.telemetryGrant(token, request.headers.host);
        if (!grant) {
          unauthorized(response);
          return;
        }
        target.telemetry.handle(feed, engineRequest, grant, response);
        return;
      }
      const before = new Set(target.puts);
      const reply = engine.http(engineRequest);
      // The engine authorizes rotating logs, and what it means now is
      // applying retention straight away.
      if (url.pathname === "/api/rotate_logs" && reply.status === 204) target.telemetry.service.retain(true);
      // Whatever the request put in cold storage is there before it's answered,
      // so that a client sees the effect of, say, `rotate_epoch` straight away.
      // Not for long, though: a put that hangs only leaves its run hot.
      const started = [...target.puts].filter((put) => !before.has(put));
      await within(Promise.all(started), PUT_WAIT_MS);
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
  const target = await reach(resolved.project, request, true);
  if (!target) {
    socket.end("HTTP/1.1 401 Unauthorized\r\nconnection: close\r\n\r\n");
    return;
  }
  const engineRequest = toRequest(request, "");
  await prefetch(target, engineRequest);
  const refuse = (status: number, body = "") =>
    socket.end(
      `HTTP/1.1 ${status} Error\r\ncontent-type: application/json\r\n` +
        `content-length: ${Buffer.byteLength(body)}\r\nconnection: close\r\n\r\n${body}`,
    );
  // A tail of a run's logs or metrics: authorized by the engine, like the
  // rest of the data plane, and held outside it.
  const feed = feedOf(engineRequest.path);
  if (feed) {
    const grant = target.engine.telemetryGrant(bearer(request), request.headers.host);
    if (!grant) {
      refuse(401, JSON.stringify({ error: "unauthorized" }));
      return;
    }
    const opened = target.telemetry.service.open(feed, engineRequest, grant);
    if (opened.type === "response") {
      refuse(opened.status, opened.body);
      return;
    }
    // The socket is handed over before this returns, so the tail is
    // subscribed before anything more can be written.
    clientSockets.handleUpgrade(request, socket, head, (ws) => target.telemetry.tail(ws, opened));
    return;
  }
  const upgrade = target.engine.upgrade(engineRequest);
  if (!upgrade.ok) {
    refuse(upgrade.response.status, upgrade.response.body);
    return;
  }
  const sockets = engineRequest.path === "/worker" ? workerSockets : clientSockets;
  sockets.handleUpgrade(request, socket, head, (ws) => {
    const id = randomUUID();
    let refused = false;
    target.sockets.set(id, { ws, attachment: upgrade.attachment });
    ws.on("error", socketFailed);
    ws.on("message", (data) => {
      // Still arriving while the socket closes, from someone who hasn't shown
      // they're a worker: decoding it would cost many times its size.
      if (refused) return;
      try {
        target.engine.message(id, data.toString());
      } catch (error) {
        console.error(error);
        ws.close(4000, "protocol_error");
      }
    });
    ws.on("close", () => {
      target.sockets.delete(id);
      try {
        target.engine.closed(id);
      } catch (error) {
        console.error(error);
      }
    });
    target.engine.opened(id, upgrade.attachment);
    // A worker's session is only checked once it's connected.
    refused = ws.readyState !== ws.OPEN;
  });
  }

  server.on("upgrade", (request, socket, head) => {
    // Its client can go at any point before it's a WebSocket, which listens for
    // itself, and an error nothing listens for ends the process.
    socket.on("error", () => socket.destroy());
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
          unlock();
        },
      });
    });
  });
}

// A request's token. A socket's is offered as a subprotocol, as a browser
// can't set its headers.
const bearer = (request: IncomingMessage) =>
  /^Bearer (.+)$/.exec(request.headers.authorization ?? "")?.[1]?.trim() ??
  socketToken(request.headers["sec-websocket-protocol"]);

// Which of the data plane's feeds a path is for, if either.
const feedOf = (path: string) =>
  path === "/logs" ? "logs" : path === "/metrics" ? "metrics" : null;

// What a request may send, which is far more than any API request or batch of
// logs needs. Blobs are streamed to the store, and don't count.
const MAX_BODY_BYTES = 16 * 1024 * 1024;

// What one WebSocket message may be, however many frames it's split into. It's
// held in memory whole, and decoded can take tens of times its size. Workers
// send values, unless they're in the blob store, so may send as much as a
// request; other clients only ask for topics, or for the next page of a tail.
const MAX_WORKER_MESSAGE_BYTES = MAX_BODY_BYTES;
const MAX_CLIENT_MESSAGE_BYTES = 64 * 1024;

// The body, or null if it's over the limit, in which case it's left unread.
function readBody(request: IncomingMessage): Promise<string | null> {
  if (Number(request.headers["content-length"] ?? 0) > MAX_BODY_BYTES) {
    return Promise.resolve(null);
  }
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    const data = (chunk: Buffer) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        request.off("data", data);
        request.pause();
        resolve(null);
      } else {
        chunks.push(chunk);
      }
    };
    request.on("data", data);
    request.on("end", () => resolve(Buffer.concat(chunks).toString()));
    request.on("error", reject);
  });
}

// How long a response waits for the cold storage puts its request started.
const PUT_WAIT_MS = 10_000;

async function within(promise: Promise<unknown>, ms: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<void>((resolve) => (timer = setTimeout(resolve, ms)));
  await Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

function chooseProtocol(protocols: Set<string>): string | false {
  return protocols.has("v1") ? "v1" : false;
}
