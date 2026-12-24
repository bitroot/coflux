// Runs workers as Docker containers, through the Engine API on a Unix socket
// or over TCP, as DOCKER_HOST would name it.

import { request } from "node:http";
import type {
  CheckRequest,
  CheckResult,
  LaunchData,
  LaunchRequest,
  LaunchResult,
  Launcher,
  PollResult,
  StopResult,
  WorkerLauncher,
} from "@coflux/launchers";
import { formatLogs, truncateBytes } from "@coflux/launchers";

const API_VERSION = "v1.47";
const LOG_TAIL_LINES = 20;
const DETAIL_MAX_BYTES = 1024;
const REQUEST_TIMEOUT_MS = 30_000;

// Host networking is the one mode in which a worker can reach an engine on the
// same machine without knowing how to address it. It isn't available
// everywhere (Docker Desktop runs containers in a VM), so it's only a default.
const DEFAULT_NETWORK_MODE = "host";

interface ContainerData {
  container: string;
  dockerHost: string | null;
}

type Target = { socketPath: string } | { host: string; port: number };

// `unix:///path`, or a bare path, for a socket; `tcp://host:port` otherwise.
function parseDockerHost(dockerHost: string | null): Target | null {
  if (dockerHost === null) return { socketPath: "/var/run/docker.sock" };
  if (dockerHost.startsWith("/")) return { socketPath: dockerHost };
  if (dockerHost.startsWith("unix://")) return { socketPath: dockerHost.slice("unix://".length) };
  const tcp = /^tcp:\/\/([^:/]+)(?::(\d+))?\/?$/.exec(dockerHost);
  return tcp ? { host: tcp[1]!, port: Number(tcp[2] ?? 2375) } : null;
}

interface Reply {
  status: number;
  body: Buffer;
}

class RequestFailed extends Error {}

function docker(
  target: Target,
  method: string,
  path: string,
  body?: unknown,
): Promise<Reply> {
  return new Promise((resolve, reject) => {
    const payload = body === undefined ? undefined : JSON.stringify(body);
    const outgoing = request(
      {
        ...target,
        method,
        path: `/${API_VERSION}${path}`,
        headers: {
          host: "docker",
          ...(payload === undefined
            ? {}
            : { "content-type": "application/json", "content-length": Buffer.byteLength(payload) }),
        },
        timeout: REQUEST_TIMEOUT_MS,
      },
      (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk: Buffer) => chunks.push(chunk));
        response.on("end", () =>
          resolve({ status: response.statusCode ?? 0, body: Buffer.concat(chunks) }),
        );
        response.on("error", () => reject(new RequestFailed()));
      },
    );
    outgoing.on("timeout", () => outgoing.destroy());
    outgoing.on("error", () => reject(new RequestFailed()));
    outgoing.end(payload);
  });
}

const json = (reply: Reply): { [key: string]: unknown } => {
  try {
    return JSON.parse(reply.body.toString("utf8")) as { [key: string]: unknown };
  } catch {
    return {};
  }
};

// Each frame of a multiplexed log has an 8-byte header: the stream, three
// bytes of padding, and the payload's size, big-endian.
function demux(data: Buffer): string {
  const parts: Buffer[] = [];
  let offset = 0;
  while (offset + 8 <= data.length) {
    const size = data.readUInt32BE(offset + 4);
    if (offset + 8 + size > data.length) break;
    parts.push(data.subarray(offset + 8, offset + 8 + size));
    offset += 8 + size;
  }
  return Buffer.concat(parts).toString("utf8");
}

// Best effort: one that's left over is only clutter. Forced, as a launch that
// failed partway may have left it running.
async function remove(target: Target, container: string): Promise<void> {
  await docker(target, "DELETE", `/containers/${container}?force=true`).catch(() => null);
}

const CREATE_ERRORS: { [status: number]: string } = {
  400: "launch_bad_parameter",
  404: "launch_image_not_found",
  409: "launch_conflict",
};

// (A container that can't run its command is refused as it's started: an
// image with no entrypoint to take a worker's arguments, say.)
const START_ERRORS: { [status: number]: string } = {
  304: "launch_container_exists",
  400: "launch_bad_parameter",
  404: "launch_container_not_found",
};

// A request the daemon refused, as a failed launch, with what it said about
// it: the status alone doesn't tell a bad command from a bad network mode.
function refused(errors: { [status: number]: string }, reply: Reply): LaunchResult {
  const error = errors[reply.status] ?? `launch_status:${reply.status}`;
  const message = json(reply)["message"];
  const detail = typeof message === "string" ? truncateBytes(message, DETAIL_MAX_BYTES) : null;
  return detail ? { ok: false, error, detail } : { ok: false, error };
}

export class DockerLauncher implements WorkerLauncher {
  async launch({ launcher, env, args }: LaunchRequest): Promise<LaunchResult> {
    const dockerHost = typeof launcher["dockerHost"] === "string" ? launcher["dockerHost"] : null;
    const target = parseDockerHost(dockerHost);
    if (!target) return { ok: false, error: "launch_bad_parameter", detail: `Invalid dockerHost: ${dockerHost}` };
    let container: string | null = null;
    try {
      const created = await docker(target, "POST", "/containers/create", {
        Image: launcher["image"],
        HostConfig: { NetworkMode: launcher["networkMode"] ?? DEFAULT_NETWORK_MODE },
        Cmd: args,
        Env: Object.entries(env).map(([name, value]) => `${name}=${value}`),
      });
      if (created.status !== 201) return refused(CREATE_ERRORS, created);
      container = json(created)["Id"] as string;
      const started = await docker(target, "POST", `/containers/${container}/start`);
      if (started.status !== 204) {
        await remove(target, container);
        return refused(START_ERRORS, started);
      }
      const data: ContainerData = { container, dockerHost };
      return { ok: true, data };
    } catch {
      // Nothing will look for it again, so it would only be left behind.
      if (container !== null) await remove(target, container);
      return { ok: false, error: "launch_request_failed" };
    }
  }

  // The daemon, and the image, which a launch doesn't pull. A worker is given
  // its arguments as the container's command, so an image without an
  // entrypoint (to run `coflux worker`) would run them as a program.
  async check({ launcher, args }: CheckRequest): Promise<CheckResult> {
    const dockerHost = typeof launcher["dockerHost"] === "string" ? launcher["dockerHost"] : null;
    const target = parseDockerHost(dockerHost);
    if (!target) return { ok: false, error: "launch_bad_parameter", detail: `Invalid dockerHost: ${dockerHost}` };
    const image = launcher["image"] as string;
    let inspected: Reply;
    try {
      inspected = await docker(target, "GET", `/images/${image}/json`);
    } catch {
      return { ok: false, error: "launch_request_failed", detail: "The Docker daemon couldn't be reached" };
    }
    if (inspected.status === 404) {
      return { ok: false, error: "launch_image_not_found", detail: `The Docker host has no image ${image}` };
    }
    if (inspected.status !== 200) return { ok: false, error: `launch_status:${inspected.status}` };
    const found = json(inspected);
    const config = (found["Config"] ?? {}) as { [key: string]: unknown };
    const entrypoint = config["Entrypoint"];
    if (!Array.isArray(entrypoint) || entrypoint.length === 0) {
      return {
        ok: false,
        error: "image_no_entrypoint",
        detail: `The image has no entrypoint, so it would run \`${args.join(" ")}\` as its command`,
      };
    }
    const id = typeof found["Id"] === "string" ? ` (${found["Id"].replace(/^sha256:/, "").slice(0, 12)})` : "";
    const network = launcher["networkMode"] ?? DEFAULT_NETWORK_MODE;
    return { ok: true, detail: `Image ${image}${id}, running ${entrypoint.join(" ")}, network ${network}` };
  }

  async poll(data: LaunchData): Promise<PollResult> {
    const { container, dockerHost } = data as ContainerData;
    const target = parseDockerHost(dockerHost);
    if (!target) return { status: "failed", reason: "invalid_docker_host" };
    try {
      const inspected = await docker(target, "GET", `/containers/${container}/json`);
      if (inspected.status === 404) return { status: "exited", error: null, logs: null };
      if (inspected.status !== 200) return { status: "failed", reason: `unexpected_status:${inspected.status}` };
      const state = (json(inspected)["State"] ?? {}) as { [key: string]: unknown };
      if (state["Running"]) return { status: "running" };
      const error =
        state["OOMKilled"] === true
          ? "oom_killed"
          : state["ExitCode"] !== 0
            ? `exit_code:${state["ExitCode"]}`
            : null;
      const logs = error ? await this.logs(target, container) : null;
      // Its logs are all that was wanted from it.
      await remove(target, container);
      return { status: "exited", error, logs };
    } catch {
      return { status: "failed", reason: "request_failed" };
    }
  }

  private async logs(target: Target, container: string): Promise<string | null> {
    try {
      const reply = await docker(
        target,
        "GET",
        `/containers/${container}/logs?stdout=true&stderr=true&tail=${LOG_TAIL_LINES}`,
      );
      return reply.status === 200 ? formatLogs(demux(reply.body)) : null;
    } catch {
      return null;
    }
  }

  async stop(data: LaunchData, _launcher?: Launcher): Promise<StopResult> {
    const { container, dockerHost } = data as ContainerData;
    const target = parseDockerHost(dockerHost);
    if (!target) return { ok: false, error: "invalid_docker_host" };
    try {
      const stopped = await docker(target, "POST", `/containers/${container}/stop`);
      // Gone already, which is what was asked for.
      if (stopped.status === 404) return { ok: true };
      if (stopped.status !== 204 && stopped.status !== 304) {
        return { ok: false, error: `unexpected_status:${stopped.status}` };
      }
      await remove(target, container);
      return { ok: true };
    } catch {
      return { ok: false, error: "request_failed" };
    }
  }
}
