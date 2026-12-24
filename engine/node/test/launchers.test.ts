// The launchers, against stand-ins for what they call, and what the host gives
// them: its HTTP client, and which of them it runs.

import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, writeFileSync } from "node:fs";
import { type IncomingHttpHeaders, createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { test } from "node:test";
import {
  Aws,
  EcsLauncher,
  type HttpClient,
  type HttpRequest,
  HttpError,
  KubernetesLauncher,
  LambdaLauncher,
  fetchClient,
  sign,
  truncateBytes,
} from "@coflux/launchers";
import { DockerLauncher } from "../src/launchers/docker.ts";
import { nodeHttp } from "../src/launchers/http.ts";
import { Launchers } from "../src/launchers/index.ts";
import { ProcessLauncher } from "../src/launchers/process.ts";

test("requests are signed as AWS's own example is", async () => {
  const headers = await sign(
    {
      method: "GET",
      url: "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08",
      headers: { "content-type": "application/x-www-form-urlencoded; charset=utf-8" },
      body: "",
    },
    { accessKeyId: "AKIDEXAMPLE", secretAccessKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY" },
    "us-east-1",
    "iam",
    new Date("2015-08-30T12:36:00Z"),
  );
  assert.equal(headers["x-amz-date"], "20150830T123600Z");
  assert.equal(
    headers["authorization"],
    "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request, " +
      "SignedHeaders=content-type;host;x-amz-date, " +
      "Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7",
  );
});

// An HTTP client that answers from a function, keeping what it was asked.
function stub(answer: (request: HttpRequest) => Promise<{ status: number; headers?: any; body?: string }>) {
  const requests: HttpRequest[] = [];
  const http: HttpClient = async (request) => {
    requests.push(request);
    const { status, headers = {}, body = "" } = await answer(request);
    return { status, headers, body };
  };
  return { http, requests };
}

const CREDENTIALS = { accessKeyId: "AKIATEST", secretAccessKey: "secret" };
const LAMBDA = { type: "lambda", function: "fn", region: "eu-west-2", credentials: CREDENTIALS };

test("a Lambda invocation is held until the function returns, and its error and log read from the response", async () => {
  const finishers: ((value: { status: number; headers: any; body: string }) => void)[] = [];
  const { http, requests } = stub(async (request) => {
    if (request.url.includes("/configuration")) return { status: 200, body: '{"Timeout": 120}' };
    return new Promise((resolve) => finishers.push(resolve));
  });
  const launcher = new LambdaLauncher(new Aws(http));
  let exited = false;
  const launch = await launcher.launch({
    worker: "w",
    pool: "p",
    launcher: LAMBDA,
    env: { COFLUX_SESSION: "s" },
    args: ["test"],
    onExit: () => (exited = true),
  });
  assert.ok(launch.ok);
  assert.equal(launch.expiresAt! - launch.launchedAt!, 120_000);
  const invoke = requests.find((r) => r.url.includes("/invocations"))!;
  assert.equal(invoke.headers!["x-amz-invocation-type"], "RequestResponse");
  assert.equal(invoke.timeoutMs, 150_000, "held past the function's timeout");
  assert.deepEqual(await launcher.poll(launch.data), { status: "running" });

  // A second launch reuses the configuration.
  await launcher.launch({ worker: "w2", pool: "p", launcher: LAMBDA, env: {}, args: [] });
  assert.equal(requests.filter((r) => r.url.includes("/configuration")).length, 1);

  finishers[0]!({
    status: 200,
    headers: {
      "x-amz-function-error": "Unhandled",
      "x-amz-log-result": Buffer.from("starting\nworker exited with code 1\n").toString("base64"),
    },
    body: JSON.stringify({ errorType: "RuntimeError", errorMessage: "worker exited with code 1" }),
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(exited, true, "the host is told without waiting for a poll");
  assert.deepEqual(await launcher.poll(launch.data), {
    status: "exited",
    error: "function_error",
    logs: "starting\nworker exited with code 1",
  });
  // A host that has restarted has no request to ask, and goes by the deadline.
  const fresh = new LambdaLauncher(new Aws(http));
  assert.deepEqual(await fresh.poll(launch.data), { status: "running" });
  const expired = { ...(launch.data as object), expiresAt: Date.now() - 61_000 };
  assert.deepEqual(await fresh.poll(expired), { status: "exited", error: null, logs: null });
});

test("a Lambda invocation turned down at once fails the launch, with throttling told apart", async () => {
  const { http } = stub(async (request) => {
    if (request.url.includes("/configuration")) return { status: 200, body: '{"Timeout": 60}' };
    return {
      status: 429,
      headers: { "x-amzn-errortype": "TooManyRequestsException" },
      body: '{"message": "Rate exceeded"}',
    };
  });
  const result = await new LambdaLauncher(new Aws(http)).launch({
    worker: "w",
    pool: "p",
    launcher: { ...LAMBDA, function: "arn:aws:lambda:eu-west-2:123456789012:function:fn" },
    env: {},
    args: [],
  });
  assert.deepEqual(result, { ok: false, error: "launch_throttled", detail: "Rate exceeded" });
});

test("a Lambda request that never reached Lambda is a failed launch, not a running worker", async () => {
  const { http } = stub(async (request) => {
    if (request.url.includes("/configuration")) return { status: 200, body: '{"Timeout": 60}' };
    throw new HttpError("connect ECONNREFUSED", true);
  });
  const result = await new LambdaLauncher(new Aws(http)).launch({
    worker: "w",
    pool: "p",
    launcher: LAMBDA,
    env: {},
    args: [],
  });
  assert.deepEqual(result, {
    ok: false,
    error: "launch_request_failed",
    detail: "connect ECONNREFUSED",
  });
});

test("a role named by a pool is assumed through STS, once until it nears expiry", async () => {
  const expiration = new Date(Date.now() + 3_600_000).toISOString();
  const { http, requests } = stub(async (request) => {
    if (request.url.startsWith("https://sts.")) {
      return {
        status: 200,
        body:
          `<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>ASIAROLE</AccessKeyId>` +
          `<SecretAccessKey>s</SecretAccessKey><SessionToken>t&amp;k</SessionToken>` +
          `<Expiration>${expiration}</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`,
      };
    }
    return { status: 200, body: '{"tasks": [{"lastStatus": "RUNNING"}]}' };
  });
  const ecs = new EcsLauncher(new Aws(http));
  const launcher = {
    type: "ecs",
    region: "us-east-1",
    cluster: "c",
    taskDefinition: "t",
    credentials: CREDENTIALS,
    roleArn: "arn:aws:iam::123456789012:role/launcher",
    roleExternalId: "ext",
  };
  const data = { taskArn: "arn", cluster: "c", containerName: "worker" };
  assert.deepEqual(await ecs.poll(data, launcher), { status: "running" });
  assert.deepEqual(await ecs.poll(data, launcher), { status: "running" });
  const sts = requests.filter((r) => r.url.startsWith("https://sts."));
  assert.equal(sts.length, 1);
  assert.match(sts[0]!.body!, /Action=AssumeRole&.*ExternalId=ext/);
  const call = requests.find((r) => r.url.startsWith("https://ecs."))!;
  assert.match(call.headers!["authorization"]!, /^AWS4-HMAC-SHA256 Credential=ASIAROLE\//);
  assert.equal(call.headers!["x-amz-security-token"], "t&k");
  // The same key ID with another secret doesn't get the cached credentials.
  await ecs.poll(data, { ...launcher, credentials: { ...CREDENTIALS, secretAccessKey: "other" } });
  assert.equal(requests.filter((r) => r.url.startsWith("https://sts.")).length, 2);
});

test("a Kubernetes job is created from the pool, and read back for how its pod ended", async () => {
  const { http, requests } = stub(async (request) => {
    if (request.method === "POST") return { status: 201, body: '{"metadata": {"name": "coflux-p-abc"}}' };
    if (request.url.includes("/jobs/")) {
      return {
        status: 200,
        body: JSON.stringify({ status: { conditions: [{ type: "Failed", status: "True" }] } }),
      };
    }
    if (request.url.includes("/log")) return { status: 200, body: "out of memory\n" };
    return {
      status: 200,
      body: JSON.stringify({
        items: [
          {
            metadata: { name: "pod-1" },
            status: {
              containerStatuses: [{ state: { terminated: { reason: "OOMKilled", exitCode: 137 } } }],
            },
          },
        ],
      }),
    };
  });
  const k8s = new KubernetesLauncher(http);
  const launcher = {
    type: "kubernetes",
    image: "worker:1",
    namespace: "work",
    apiServer: "https://k8s.example.com/",
    token: "bearer",
    insecure: true,
    resources: { cpu: "1", gpu: 1, limits: { memory: "1Gi" } },
    labels: { team: "a" },
  };
  const launch = await k8s.launch({ worker: "w", pool: "p", launcher, env: { A: "1" }, args: ["--all-modules"] });
  assert.deepEqual(launch, { ok: true, data: { jobName: "coflux-p-abc", namespace: "work" } });
  const [create] = requests;
  assert.equal(create!.url, "https://k8s.example.com/apis/batch/v1/namespaces/work/jobs");
  assert.equal(create!.headers!["authorization"], "Bearer bearer");
  assert.deepEqual(create!.tls, { insecure: true });
  const job = JSON.parse(create!.body!);
  assert.match(job.metadata.name, /^coflux-p-[0-9a-v]{8}$/);
  assert.equal(job.metadata.labels.team, "a");
  const container = job.spec.template.spec.containers[0];
  assert.deepEqual(container.args, ["--all-modules"]);
  assert.deepEqual(container.env, [{ name: "A", value: "1" }]);
  assert.deepEqual(container.resources, {
    requests: { cpu: "1", "nvidia.com/gpu": 1 },
    limits: { "nvidia.com/gpu": 1, memory: "1Gi" },
  });
  assert.deepEqual(await k8s.poll(launch.ok ? launch.data : null, launcher), {
    status: "exited",
    error: "oom_killed",
    logs: "out of memory\n",
  });
});

test("a pod that can't be scheduled is running and says why, and one that's evicted says it was", async () => {
  let job: unknown = { status: {} };
  let pod: unknown = {
    metadata: { name: "pod-1" },
    status: {
      phase: "Pending",
      conditions: [
        {
          type: "PodScheduled",
          status: "False",
          reason: "Unschedulable",
          message: "0/1 nodes are available: 1 node(s) had untolerated taint {node.kubernetes.io/disk-pressure: }.",
        },
      ],
    },
  };
  const { http } = stub(async (request) => {
    if (request.url.includes("/jobs/")) return { status: 200, body: JSON.stringify(job) };
    return { status: 200, body: JSON.stringify({ items: [pod] }) };
  });
  const k8s = new KubernetesLauncher(http);
  const launcher = { type: "kubernetes", image: "worker:1", apiServer: "https://k8s.example.com/" };
  const data = { jobName: "coflux-p-abc", namespace: "work" };
  assert.deepEqual(await k8s.poll(data, launcher), {
    status: "running",
    detail:
      "Unschedulable: 0/1 nodes are available: 1 node(s) had untolerated taint {node.kubernetes.io/disk-pressure: }.",
  });
  pod = {
    metadata: { name: "pod-1" },
    status: {
      phase: "Pending",
      conditions: [{ type: "PodScheduled", status: "True" }],
      containerStatuses: [{ state: { waiting: { reason: "ContainerCreating" } } }],
    },
  };
  assert.deepEqual(await k8s.poll(data, launcher), { status: "running", detail: "ContainerCreating" });
  pod = { metadata: { name: "pod-1" }, status: { phase: "Running" } };
  assert.deepEqual(await k8s.poll(data, launcher), { status: "running" });
  // An evicted pod's job only says its backoff limit was exceeded.
  job = { status: { conditions: [{ type: "Failed", status: "True", reason: "BackoffLimitExceeded" }] } };
  pod = {
    metadata: { name: "pod-1" },
    status: {
      phase: "Failed",
      reason: "Evicted",
      message: "The node was low on resource: ephemeral-storage.",
      containerStatuses: [{ state: { terminated: { reason: "ContainerStatusUnknown", exitCode: 137 } } }],
    },
  };
  assert.deepEqual(await k8s.poll(data, launcher), {
    status: "exited",
    error: "pod_evicted",
    logs: "The node was low on resource: ephemeral-storage.",
  });
});

test("a pod whose image can't be pulled has its job deleted, and has only gone once that's done", async () => {
  const pod = {
    metadata: { name: "pod-1" },
    status: {
      phase: "Pending",
      conditions: [{ type: "PodScheduled", status: "True" }],
      containerStatuses: [
        { state: { waiting: { reason: "ImagePullBackOff", message: 'Back-off pulling image "worker:9"' } } },
      ],
    },
  };
  let deleting = 403;
  const { http, requests } = stub(async (request) => {
    if (request.method === "DELETE") return { status: deleting, body: "{}" };
    if (request.url.includes("/jobs/")) return { status: 200, body: '{"status": {}}' };
    return { status: 200, body: JSON.stringify({ items: [pod] }) };
  });
  const k8s = new KubernetesLauncher(http);
  const launcher = { type: "kubernetes", image: "worker:9", apiServer: "https://k8s.example.com/" };
  const data = { jobName: "coflux-p-abc", namespace: "work" };
  // The job would go on trying to pull, so while it's there, so is the worker.
  assert.deepEqual(await k8s.poll(data, launcher), {
    status: "running",
    detail: 'ImagePullBackOff: Back-off pulling image "worker:9"',
  });
  deleting = 200;
  assert.deepEqual(await k8s.poll(data, launcher), {
    status: "exited",
    error: "image_pull_error",
    logs: 'Back-off pulling image "worker:9"',
  });
  const deleted = requests.filter((r) => r.method === "DELETE").map((r) => r.url);
  assert.deepEqual(deleted, [
    "https://k8s.example.com/apis/batch/v1/namespaces/work/jobs/coflux-p-abc?propagationPolicy=Background",
    "https://k8s.example.com/apis/batch/v1/namespaces/work/jobs/coflux-p-abc?propagationPolicy=Background",
  ]);
});

test("a Kubernetes pool is checked by creating its job as a dry run, which says why it would be refused", async () => {
  let answer = { status: 201, body: '{"metadata": {"name": "coflux-p-abc"}}' };
  const { http, requests } = stub(async () => answer);
  const k8s = new KubernetesLauncher(http);
  const launcher = { type: "kubernetes", image: "worker:1", namespace: "work", apiServer: "https://k8s.example.com" };
  const request = { pool: "p", launcher, env: { COFLUX_HOST: "engine.example.com" }, args: ["test"] };
  assert.deepEqual(await k8s.check(request), {
    ok: true,
    detail: "Job for image worker:1 accepted in namespace work (dry run)",
  });
  const [created] = requests;
  assert.equal(created!.method, "POST");
  assert.equal(created!.url, "https://k8s.example.com/apis/batch/v1/namespaces/work/jobs?dryRun=All");
  const container = JSON.parse(created!.body!).spec.template.spec.containers[0];
  assert.deepEqual(container.args, ["test"]);
  assert.deepEqual(container.env, [{ name: "COFLUX_HOST", value: "engine.example.com" }]);
  const message = 'jobs.batch is forbidden: User "coflux" cannot create resource "jobs" in the namespace "work"';
  answer = { status: 403, body: JSON.stringify({ kind: "Status", message }) };
  assert.deepEqual(await k8s.check(request), { ok: false, error: "launch_forbidden", detail: message });
});

test("a cluster that needs trust `fetch` can't give fails to launch, without a request", async () => {
  const k8s = new KubernetesLauncher(fetchClient);
  const pool = { type: "kubernetes", image: "worker:1", apiServer: "https://127.0.0.1:1" };
  for (const trust of [{ insecure: true }, { caCert: "-----BEGIN CERTIFICATE-----" }]) {
    const launcher = { ...pool, ...trust };
    const launch = await k8s.launch({ worker: "w", pool: "p", launcher, env: {}, args: [] });
    assert.deepEqual(launch, {
      ok: false,
      error: "launch_tls_unsupported",
      detail: "caCert and insecure aren't supported by this engine",
    });
    const data = { jobName: "coflux-p-abc", namespace: "default" };
    assert.deepEqual(await k8s.poll(data, launcher), { status: "failed", reason: "tls_unsupported" });
    assert.deepEqual(await k8s.stop(data, launcher), { ok: false, error: "tls_unsupported" });
  }
});

test("a pool that names no API server fails to launch on a host that knows of no cluster", async () => {
  const k8s = new KubernetesLauncher(fetchClient);
  const launcher = { type: "kubernetes", image: "worker:1" };
  assert.deepEqual(await k8s.launch({ worker: "w", pool: "p", launcher, env: {}, args: [] }), {
    ok: false,
    error: "launch_cluster_missing",
    detail: "The pool names no apiServer, and the engine knows of no cluster",
  });
});

// A stand-in for `coflux`: `worker` runs whatever the script says.
function fakeCli(script: string): string {
  const dir = mkdtempSync(join(tmpdir(), "coflux-process-"));
  const path = join(dir, "coflux");
  writeFileSync(path, `#!/bin/sh\nshift\n${script}\n`);
  chmodSync(path, 0o755);
  return path;
}

const until = async (condition: () => Promise<boolean>) => {
  for (let i = 0; i < 100 && !(await condition()); i++) {
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
};

test("a process that fails is reported with its exit code and output", async () => {
  const launcher = new ProcessLauncher(
    fakeCli('sleep 0.5; echo "no adapter: $COFLUX_SESSION $1" >&2; exit 3'),
    mkdtempSync(join(tmpdir(), "coflux-logs-")),
  );
  let exited = false;
  const config = { type: "process", directory: tmpdir() };
  const launch = await launcher.launch({
    worker: "w",
    pool: "p",
    launcher: config,
    env: { COFLUX_SESSION: "abc" },
    args: ["test"],
    onExit: () => (exited = true),
  });
  assert.ok(launch.ok);
  await until(async () => exited);
  assert.deepEqual(await launcher.poll(launch.data), {
    status: "exited",
    error: "exit_code:3",
    logs: "no adapter: abc test\n",
  });
});

test("a process pool is checked for its directory and the CLI it runs", async () => {
  const cli = fakeCli("exit 0");
  const check = (launcher: ProcessLauncher, directory: string) =>
    launcher.check({ pool: "p", launcher: { type: "process", directory }, env: {}, args: ["test"] });
  const launcher = new ProcessLauncher(cli, tmpdir());
  assert.deepEqual(await check(launcher, tmpdir()), { ok: true, detail: `Runs ${cli} worker test in ${tmpdir()}` });
  assert.deepEqual(await check(launcher, "/nonexistent"), {
    ok: false,
    error: "launch_process_failed",
    detail: "There's no directory /nonexistent",
  });
  assert.deepEqual(await check(new ProcessLauncher("/nonexistent/coflux", tmpdir()), tmpdir()), {
    ok: false,
    error: "launch_process_failed",
    detail: "The CLI /nonexistent/coflux can't be run",
  });

  // Found as it is to launch it: by name on the path, or from the directory.
  const named = new ProcessLauncher(basename(cli), tmpdir());
  const checkWith = (path: string) =>
    named.check({ pool: "p", launcher: { type: "process", directory: tmpdir() }, env: { PATH: path }, args: [] });
  assert.equal((await checkWith(`/nonexistent:${dirname(cli)}`)).ok, true);
  assert.equal((await checkWith("/nonexistent")).ok, false);
  assert.equal((await check(new ProcessLauncher(`./${basename(cli)}`, tmpdir()), dirname(cli))).ok, true);
});

test("a process the engine stopped as it stopped is found to have been stopped once it starts again, and one killed otherwise to be lost", async () => {
  const logs = mkdtempSync(join(tmpdir(), "coflux-logs-"));
  const config = { type: "process", directory: tmpdir() };
  const gone = (pid: number) => {
    try {
      process.kill(pid, 0);
      return false;
    } catch {
      return true;
    }
  };
  const before = new ProcessLauncher(fakeCli("exec sleep 30"), logs);
  const stopped = await before.launch({ worker: "a", pool: "p", launcher: config, env: {}, args: [] });
  const killed = await before.launch({ worker: "b", pool: "p", launcher: config, env: {}, args: [] });
  assert.ok(stopped.ok && killed.ok);
  const pid = (data: unknown) => (data as { osPid: number }).osPid;
  // Gone before the engine stops, so not one it asked to.
  process.kill(pid(killed.data), "SIGKILL");
  await until(async () => gone(pid(killed.data)));
  before.stopAll();
  await until(async () => gone(pid(stopped.data)));

  const after = new ProcessLauncher("coflux", logs);
  assert.deepEqual(await after.poll(stopped.data), { status: "exited", error: null, logs: null });
  const lost = await after.poll(killed.data);
  assert.equal(lost.status === "exited" && lost.error, "process_lost");
});

test("a process from before a restart is told apart from one that took its pid, and can be stopped", async () => {
  const before = new ProcessLauncher(fakeCli("exec sleep 30"), mkdtempSync(join(tmpdir(), "coflux-logs-")));
  const config = { type: "process", directory: tmpdir() };
  const launch = await before.launch({ worker: "w", pool: "p", launcher: config, env: {}, args: [] });
  assert.ok(launch.ok);
  const data = launch.data as { osPid: number; started: string | null };
  assert.ok(data.started, "ps gives a start time here");

  const after = new ProcessLauncher("coflux", tmpdir());
  assert.deepEqual(await after.poll(data), { status: "running" });
  assert.deepEqual(await after.poll({ ...data, started: "Thu Jan  1 00:00:00 1970" }), {
    status: "exited",
    error: "process_lost",
    logs: null,
  });
  assert.deepEqual(await after.stop(data), { ok: true });
  let polled: unknown;
  await until(async () => ((polled = await after.poll(data)) as { status: string }).status !== "running");
  assert.deepEqual(polled, { status: "exited", error: null, logs: null }, "stopped, not lost");
});

test("a Docker worker is a container made and started on the socket, and read back when it's gone", async () => {
  const dir = mkdtempSync(join(tmpdir(), "coflux-docker-"));
  const socketPath = join(dir, "docker.sock");
  const requests: { method: string; url: string; body: string }[] = [];
  let startStatus = 204;
  let startBody = "";
  // Frames of a multiplexed log: stream, padding, size, then the bytes.
  const frame = (text: string) => {
    const payload = Buffer.from(text);
    const header = Buffer.alloc(8);
    header[0] = 2;
    header.writeUInt32BE(payload.length, 4);
    return Buffer.concat([header, payload]);
  };
  const server = createServer((request, response) => {
    let body = "";
    request.on("data", (chunk) => (body += chunk));
    request.on("end", () => {
      requests.push({ method: request.method!, url: request.url!, body });
      const url = request.url!;
      if (url.endsWith("/containers/create")) response.writeHead(201).end('{"Id": "c1"}');
      else if (url.endsWith("/start")) response.writeHead(startStatus).end(startBody);
      else if (url.endsWith("/json")) {
        response.writeHead(200).end(JSON.stringify({ State: { Running: false, OOMKilled: false, ExitCode: 2 } }));
      } else if (url.includes("/logs")) {
        response.writeHead(200).end(Buffer.concat([frame("starting\n"), frame("bad adapter\n")]));
      } else response.writeHead(404).end();
    });
  });
  await new Promise<void>((resolve) => server.listen(socketPath, resolve));
  try {
    const docker = new DockerLauncher();
    const launcher = { type: "docker", image: "worker:1", dockerHost: `unix://${socketPath}` };
    const launch = await docker.launch({ worker: "w", pool: "p", launcher, env: { A: "1" }, args: ["test"] });
    assert.deepEqual(launch, { ok: true, data: { container: "c1", dockerHost: `unix://${socketPath}` } });
    assert.deepEqual(JSON.parse(requests[0]!.body), {
      Image: "worker:1",
      HostConfig: { NetworkMode: "host" },
      Cmd: ["test"],
      Env: ["A=1"],
    });
    assert.equal(requests[1]!.url, "/v1.47/containers/c1/start");
    assert.deepEqual(await docker.poll(launch.ok ? launch.data : null), {
      status: "exited",
      error: "exit_code:2",
      logs: "starting\nbad adapter\n",
    });
    // Removed once it's gone, after its logs are read.
    const calls = requests.map((r) => `${r.method} ${r.url.replace(/[?].*/, "")}`);
    assert.deepEqual(calls.slice(2), [
      "GET /v1.47/containers/c1/json",
      "GET /v1.47/containers/c1/logs",
      "DELETE /v1.47/containers/c1",
    ]);

    // One that won't start is removed, rather than left behind.
    requests.length = 0;
    startStatus = 500;
    const failed = await docker.launch({ worker: "w", pool: "p", launcher, env: {}, args: [] });
    assert.deepEqual(failed, { ok: false, error: "launch_status:500" });
    assert.deepEqual(requests.map((r) => r.method).slice(-1), ["DELETE"]);
    // And what the daemon said of it is kept, which is all there is to say why.
    startStatus = 400;
    startBody = '{"message": "exec: \\"test\\": executable file not found in $PATH"}';
    assert.deepEqual(await docker.launch({ worker: "w", pool: "p", launcher, env: {}, args: ["test"] }), {
      ok: false,
      error: "launch_bad_parameter",
      detail: 'exec: "test": executable file not found in $PATH',
    });
  } finally {
    server.close();
  }
});

test("a Docker pool is checked for its image, which a launch won't pull, and the entrypoint its workers need", async () => {
  const dir = mkdtempSync(join(tmpdir(), "coflux-docker-"));
  const socketPath = join(dir, "docker.sock");
  const images: { [name: string]: unknown } = {
    "registry.example.com/team/worker:1": { Id: "sha256:0123456789abcdef0123", Config: { Entrypoint: ["coflux", "worker"] } },
    "python:3.12": { Id: "sha256:fedcba9876543210fedc", Config: { Entrypoint: null, Cmd: ["python3"] } },
  };
  const server = createServer((request, response) => {
    const name = /^\/v1\.47\/images\/(.+)\/json$/.exec(request.url!)?.[1];
    const image = name === undefined ? undefined : images[name];
    if (image) response.writeHead(200).end(JSON.stringify(image));
    else response.writeHead(404).end('{"message": "No such image"}');
  });
  await new Promise<void>((resolve) => server.listen(socketPath, resolve));
  try {
    const docker = new DockerLauncher();
    const check = (image: string, dockerHost = `unix://${socketPath}`) =>
      docker.check({ pool: "p", launcher: { type: "docker", image, dockerHost }, env: {}, args: ["test"] });
    assert.deepEqual(await check("registry.example.com/team/worker:1"), {
      ok: true,
      detail: "Image registry.example.com/team/worker:1 (0123456789ab), running coflux worker, network host",
    });
    assert.deepEqual(await check("python:3.12"), {
      ok: false,
      error: "image_no_entrypoint",
      detail: "The image has no entrypoint, so it would run `test` as its command",
    });
    assert.deepEqual(await check("worker:2"), {
      ok: false,
      error: "launch_image_not_found",
      detail: "The Docker host has no image worker:2",
    });
    assert.deepEqual(await check("worker:1", `unix://${join(dir, "missing.sock")}`), {
      ok: false,
      error: "launch_request_failed",
      detail: "The Docker daemon couldn't be reached",
    });
  } finally {
    server.close();
  }
});

test("output cut inside a character is kept, from the next whole one", () => {
  // "é" is two bytes, so a cut at every other offset lands inside one.
  const text = `first\n${"é".repeat(10)}`;
  for (let max = 5; max < 20; max++) {
    const tail = truncateBytes(text, max);
    assert.ok(tail !== null, `cut at ${max}`);
    assert.ok(new TextEncoder().encode(tail).length <= max);
    assert.ok(text.endsWith(tail));
  }
});

// An HTTP server that answers as `answer` says, keeping what it was asked.
async function listening(
  answer: (request: { method: string; url: string; headers: IncomingHttpHeaders; body: string }) => {
    status: number;
    headers?: { [name: string]: string | string[] };
    body?: string;
  } | "hang up",
) {
  const requests: { method: string; url: string; headers: IncomingHttpHeaders; body: string }[] = [];
  const server = createServer((request, response) => {
    let body = "";
    request.on("data", (chunk) => (body += chunk));
    request.on("end", () => {
      const received = { method: request.method!, url: request.url!, headers: request.headers, body };
      requests.push(received);
      const reply = answer(received);
      if (reply === "hang up") return request.socket.destroy();
      response.writeHead(reply.status, reply.headers).end(reply.body ?? "");
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return { url: `http://127.0.0.1:${port}`, requests, close: () => new Promise((resolve) => server.close(resolve)) };
}

async function failure(promise: Promise<unknown>): Promise<HttpError> {
  try {
    await promise;
  } catch (error) {
    assert.ok(error instanceof HttpError, String(error));
    return error;
  }
  assert.fail("expected the request to fail");
}

test("the host's HTTP client sends a request as it's given, and gives back the status, headers and body as they came", async () => {
  const server = await listening(() => ({
    status: 201,
    headers: { "x-one": "1", "set-cookie": ["a=1", "b=2"] },
    body: "créé",
  }));
  try {
    const response = await nodeHttp({
      method: "POST",
      url: `${server.url}/2015-03-31/functions/f/invocations?Qualifier=live`,
      headers: { "content-type": "application/json", "x-amz-target": "T" },
      body: '{"name": "é"}',
    });
    assert.equal(response.status, 201);
    assert.equal(response.body, "créé");
    assert.equal(response.headers["x-one"], "1");
    assert.equal(response.headers["set-cookie"], "a=1, b=2", "repeated headers joined");
    const [sent] = server.requests;
    assert.equal(sent!.method, "POST");
    assert.equal(sent!.url, "/2015-03-31/functions/f/invocations?Qualifier=live");
    assert.equal(sent!.headers["x-amz-target"], "T");
    assert.equal(sent!.headers["content-length"], "14", "in bytes, not characters");
    assert.equal(sent!.body, '{"name": "é"}');

    await nodeHttp({ method: "GET", url: `${server.url}/jobs/j`, keepAlive: true });
    const [, get] = server.requests;
    assert.equal(get!.method, "GET");
    assert.equal(get!.body, "");
    assert.equal(get!.headers["content-length"], undefined);
  } finally {
    await server.close();
  }
});

test("a request that never reached its server is told apart from one lost after it may have", async (t) => {
  const closed = await listening(() => ({ status: 200 }));
  await closed.close();
  const refused = await failure(nodeHttp({ method: "GET", url: closed.url }));
  assert.equal(refused.unsent, true);
  assert.match(refused.message, /ECONNREFUSED/);

  const unreadable = await failure(
    nodeHttp({ method: "GET", url: "https://127.0.0.1:1/", tls: { ca: join(tmpdir(), "no-such-ca.pem") } }),
  );
  assert.equal(unreadable.unsent, true, "a CA that can't be read stops it being sent");
  assert.match(unreadable.message, /ENOENT/);

  const hangsUp = await listening(() => "hang up");
  try {
    const lost = await failure(nodeHttp({ method: "POST", url: hangsUp.url, body: "{}" }));
    assert.equal(lost.unsent, false);
    assert.equal(hangsUp.requests.length, 1, "it got there");
  } finally {
    await hangsUp.close();
  }

  // One that's taken too long is given up on, however far it got.
  const silent = await listening(() => ({ status: 200 }));
  t.mock.timers.enable({ apis: ["setTimeout"] });
  try {
    const pending = failure(nodeHttp({ method: "GET", url: silent.url, timeoutMs: 30_000 }));
    t.mock.timers.tick(30_000);
    const late = await pending;
    assert.equal(late.unsent, false);
    assert.equal(late.message, "request timed out");
  } finally {
    t.mock.timers.reset();
    await silent.close();
  }
});

test("a host runs the launchers it's configured for, and no others", () => {
  const all = new Launchers(["process", "docker", "kubernetes", "ecs", "lambda", "other"], "coflux", tmpdir(), {});
  assert.ok(all.get("process") instanceof ProcessLauncher);
  assert.ok(all.get("docker") instanceof DockerLauncher);
  assert.ok(all.get("kubernetes") instanceof KubernetesLauncher);
  assert.ok(all.get("ecs") instanceof EcsLauncher);
  assert.ok(all.get("lambda") instanceof LambdaLauncher);
  assert.equal(all.get("other"), undefined);
  all.stop();
  const some = new Launchers(["process"], "coflux", tmpdir(), {});
  assert.equal(some.get("ecs"), undefined);
  assert.equal(some.get("lambda"), undefined);
});

test("a host's AWS launchers use its own credentials for a pool that names none, and its STS endpoint for a role", async () => {
  const expiration = new Date(Date.now() + 3_600_000).toISOString();
  const server = await listening((request) => {
    if (request.method === "POST" && request.url === "/sts/") {
      return {
        status: 200,
        body:
          `<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>ASIAROLE</AccessKeyId>` +
          `<SecretAccessKey>r</SecretAccessKey><SessionToken>role-token</SessionToken>` +
          `<Expiration>${expiration}</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`,
      };
    }
    // Too short a timeout to be invoked, so that a launch asks for nothing more.
    return { status: 200, body: '{"Timeout": 3}' };
  });
  try {
    const host = new Launchers(["lambda", "ecs"], "coflux", tmpdir(), {
      AWS_ACCESS_KEY_ID: "AKIAHOST",
      AWS_SECRET_ACCESS_KEY: "host-secret",
      AWS_SESSION_TOKEN: "host-token",
      AWS_ENDPOINT_URL_STS: `${server.url}/sts/`,
    });
    const launcher = { type: "lambda", function: "f", region: "eu-west-2", endpoint: server.url };
    const launch = (fields = {}) =>
      host.get("lambda")!.launch({ worker: "w", pool: "p", launcher: { ...launcher, ...fields }, env: {}, args: [] });
    assert.equal((await launch()).ok, false);
    const [configuration] = server.requests;
    assert.match(String(configuration!.headers["authorization"]), /Credential=AKIAHOST\/\d{8}\/eu-west-2\/lambda\//);
    assert.equal(configuration!.headers["x-amz-security-token"], "host-token");

    await launch({ roleArn: "arn:aws:iam::123456789012:role/launcher", function: "g" });
    const [, sts, assumed] = server.requests;
    assert.equal(sts!.url, "/sts/");
    assert.match(sts!.body, /Action=AssumeRole&/);
    assert.match(String(sts!.headers["authorization"]), /Credential=AKIAHOST\//, "assumed with the host's own");
    assert.match(String(assumed!.headers["authorization"]), /Credential=ASIAROLE\//);
    assert.equal(assumed!.headers["x-amz-security-token"], "role-token");
  } finally {
    await server.close();
  }
});
