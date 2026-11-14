// Load against a running engine, over the real worker protocol. Usage:
//   npm run bench -- <port or URL> <project> <scenario> ...
// The project is a subdomain of the URL's host, or of localhost for a port, as a
// engine knows a project only by its host. COFLUX_TOKEN is sent as the bearer
// token, for an engine that requires one.
//
// Workers here do no work: they answer as soon as they're told to run something,
// which leaves the engine as the only thing being measured.

import http from "node:http";
import https from "node:https";
import { setTimeout as sleep } from "node:timers/promises";
import WebSocket from "ws";

const [, , portArgument, project, scenario, ...rest] = process.argv;
const local = /^\d+$/.test(portArgument!);
const base = local ? `http://127.0.0.1:${portArgument}` : projectUrl(portArgument!);
const socketBase = base.replace(/^http/, "ws");
const token = process.env["COFLUX_TOKEN"];
const headers: Record<string, string> = {
  // Not resolving `<project>.localhost`, which not every system does.
  ...(local ? { host: `${project}.localhost:${portArgument}` } : {}),
  ...(token ? { authorization: `Bearer ${token}` } : {}),
};

function projectUrl(publicUrl: string) {
  const url = new URL(publicUrl);
  url.hostname = `${project}.${url.hostname}`;
  return url.origin;
}
const agent = new (base.startsWith("https") ? https : http).Agent({
  keepAlive: true,
  maxSockets: 128,
});
const topicProtocols = token
  ? [`bearer.${Buffer.from(token).toString("base64url")}`, "v1"]
  : [];
const WORKERS = 4;
const CONCURRENCY = 16;

async function api(path: string, body?: unknown) {
  const started = performance.now();
  const payload = body === undefined ? undefined : JSON.stringify(body);
  const response = await request(path, payload);
  return {
    status: response.status,
    json: response.text ? (JSON.parse(response.text) as Record<string, any>) : null,
    ms: performance.now() - started,
  };
}

// Not `fetch`: over HTTP/2 it sends one POST at a time on a single connection,
// which limits a remote engine to one write per round trip, whatever it can do.
function request(path: string, payload: string | undefined) {
  const url = new URL(path, base);
  return new Promise<{
    status: number;
    text: string;
    headers: http.IncomingHttpHeaders;
  }>((resolve, reject) => {
    const outgoing = (url.protocol === "https:" ? https : http).request(
      url,
      {
        agent,
        method: payload === undefined ? "GET" : "POST",
        headers: {
          ...headers,
          ...(payload === undefined
            ? {}
            : { "content-length": Buffer.byteLength(payload) }),
        },
      },
      (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk: Buffer) => chunks.push(chunk));
        response.on("end", () =>
          resolve({
            status: response.statusCode!,
            text: Buffer.concat(chunks).toString(),
            headers: response.headers,
          }),
        );
      },
    );
    outgoing.on("error", reject);
    outgoing.end(payload);
  });
}

class Worker {
  completed = 0;
  private closing = false;
  private nextId = 1;
  private readonly pending = new Map<number, (value: any) => void>();

  private constructor(
    private readonly ws: WebSocket,
    private readonly fanOut: number,
  ) {
    ws.on("message", (data) => this.receive(JSON.parse(data.toString())));
    // A dropped socket means the run can't finish, so say so rather than hang.
    ws.on("close", (code, reason) => {
      if (this.closing) return;
      console.error(`socket closed after ${this.completed} executions: ${code} ${reason}`);
      process.exit(1);
    });
    ws.on("error", (error) => console.error(`socket error: ${error.message}`));
  }

  // A parent holds its slot while it waits for its children, because `select`
  // doesn't suspend yet. If parents could fill every slot then no child could
  // run, so they get workers of their own.
  static async start(
    workspace: string,
    fanOut: number,
    targets: Record<string, string[]>,
  ): Promise<Worker> {
    const session = await api("/api/create_session", { workspaceId: workspace });
    const token = Buffer.from(session.json!["sessionId"]).toString("base64url");
    const ws = new WebSocket(`${socketBase}/worker?workspaceId=${workspace}`, [
      `session.${token}`,
      "v1",
    ], { headers });
    const worker = new Worker(ws, fanOut);
    await new Promise((resolve, reject) => {
      ws.once("open", resolve);
      ws.once("error", reject);
    });
    worker.notify("declare_targets", [{ test: targets }, CONCURRENCY]);
    return worker;
  }

  private notify(request: string, params: unknown[]): void {
    this.ws.send(JSON.stringify({ request, params }));
  }

  private call(request: string, params: unknown[]): Promise<any> {
    const id = this.nextId++;
    this.ws.send(JSON.stringify({ id, request, params }));
    return new Promise((resolve) => this.pending.set(id, resolve));
  }

  private receive(frame: any[]): void {
    if (frame[0] === 2 || frame[0] === 3) {
      const resolve = this.pending.get(frame[1]);
      this.pending.delete(frame[1]);
      resolve?.(frame[0] === 2 ? frame[2] : { failed: frame[2] });
    } else if (frame[0] === 1 && frame[1].command === "execute") {
      void this.execute(frame[1].params[0], frame[1].params[2]);
    }
  }

  private async execute(id: string, target: string): Promise<void> {
    if (target === "root" && this.fanOut > 0) {
      const children = await Promise.all(
        Array.from({ length: this.fanOut }, () =>
          this.call("submit", ["test", "child", "task", [], id, null, [], null, null, null]),
        ),
      );
      await Promise.all(
        children.map(([child]) =>
          this.call("select", [[{ type: "execution", id: child }], id, null, false, false]),
        ),
      );
    }
    this.notify("put_result", [id, ["raw", 42, []]]);
    this.notify("notify_terminated", [[id]]);
    this.completed++;
  }

  close(): void {
    this.closing = true;
    this.ws.terminate();
  }
}

async function workspace(): Promise<string> {
  const created = await api("/api/create_workspace", { name: `bench-${Date.now()}` });
  return created.json!["id"] as string;
}

const submit = (workspaceId: string) =>
  api("/api/submit_workflow", {
    workspaceId,
    module: "test",
    target: "root",
    arguments: [],
  });

async function load(runs: number, fanOut: number, submitters = 32): Promise<void> {
  const id = await workspace();
  const workers = await Promise.all(
    Array.from({ length: WORKERS }, (_, index) =>
      Worker.start(
        id,
        fanOut,
        fanOut > 0 && index % 2 === 1 ? { task: ["child"] } : { workflow: ["root"] },
      ),
    ),
  );
  await sleep(100);
  const expected = runs * (1 + fanOut);
  const completed = () => workers.reduce((total, w) => total + w.completed, 0);

  const started = performance.now();
  const latencies: number[] = [];
  let submitted = 0;
  await Promise.all(
    Array.from({ length: submitters }, async () => {
      while (submitted < runs) {
        submitted++;
        latencies.push((await submit(id)).ms);
      }
    }),
  );
  while (completed() < expected) {
    if (performance.now() - started > 240_000) throw new Error(`stuck at ${completed()}`);
    await sleep(5);
  }
  const seconds = (performance.now() - started) / 1000;
  for (const worker of workers) worker.close();

  latencies.sort((a, b) => a - b);
  console.log(
    JSON.stringify({
      runs,
      fanOut,
      submitters,
      executions: expected,
      perSecond: Math.round(expected / seconds),
      submitP50Ms: Math.round(latencies[latencies.length >> 1]!),
      submitP99Ms: Math.round(latencies[Math.floor(latencies.length * 0.99)]!),
    }),
  );
}


async function topic(steps: number): Promise<void> {
  const id = await workspace();
  const parents = await Worker.start(id, steps, { workflow: ["root"] });
  const children = await Worker.start(id, 0, { task: ["child"] });
  const { json } = await submit(id);
  const runId = json!["runId"] as string;
  const waiting = performance.now();
  let reported = 0;
  while (children.completed < steps || parents.completed < 1) {
    await sleep(20);
    const seconds = Math.floor((performance.now() - waiting) / 10_000) * 10;
    if (seconds > reported) {
      reported = seconds;
      console.error(`${seconds}s: ${children.completed}/${steps} children finished`);
    }
  }
  await sleep(200);

  const full = await api(`/topics/workspaces/${id}/runs/${runId}`);
  const bytes = JSON.stringify(full.json).length;
  const client = new WebSocket(`${socketBase}/topics`, topicProtocols, { headers });
  await new Promise((resolve) => client.once("open", resolve));
  const started = performance.now();
  client.send(JSON.stringify([2, 1, `workspaces/${id}/runs/${runId}`]));
  await new Promise((resolve) => client.once("message", resolve));
  const subscribeMs = performance.now() - started;
  client.terminate();
  parents.close();
  children.close();
  console.log(
    JSON.stringify({
      steps,
      topicMb: Number((bytes / 1e6).toFixed(1)),
      bytesPerStep: Math.round(bytes / steps),
      captureMs: Math.round(full.ms),
      subscribeMs: Math.round(subscribeMs),
    }),
  );
}

const args = rest.map(Number);
if (scenario === "load") await load(args[0]!, args[1] ?? 0, args[2]);
else if (scenario === "topic") await topic(args[0]!);
process.exit(0);
