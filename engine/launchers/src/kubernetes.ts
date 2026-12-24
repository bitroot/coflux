// Runs workers as Kubernetes Jobs.
//
// A launched worker is identified by its job's name and namespace. How to
// reach the cluster comes from the pool on every call, with the token from the
// secret it names, so nothing that could open the cluster is kept with the
// worker. A pool that names no API server is for a cluster the host itself
// knows how to reach (a service account's files, or `kubectl proxy`, on Node),
// and fails to launch on a host that knows of none.

import {
  type CheckRequest,
  type CheckResult,
  type HttpClient,
  type HttpRequest,
  type LaunchData,
  type LaunchRequest,
  type LaunchResult,
  type Launcher,
  type PollResult,
  type StopResult,
  TlsUnsupported,
  type WorkerLauncher,
} from "./types.ts";
import { LOG_MAX_BYTES, LOG_TAIL_LINES, isObject, parseJson, truncateBytes } from "./util.ts";

const REQUEST_TIMEOUT_MS = 30_000;

export interface Cluster {
  url: string;
  token: string | null;
  // A CA, as PEM or a path the host can read, and whether to check at all.
  ca: string | null;
  insecure: boolean;
}

interface JobData {
  jobName: string;
  namespace: string;
}

type Obj = { [key: string]: unknown };

class ApiError extends Error {
  constructor(
    readonly reason: string,
    // What the API server said, from the Status it answered with.
    readonly detail: string | null = null,
  ) {
    super(reason);
  }
}

const TERMINAL_WAITING = new Set([
  "ErrImageNeverPull",
  "ImagePullBackOff",
  "InvalidImageName",
  "CreateContainerConfigError",
  "PreCreateHookError",
  "CreateContainerError",
  "PostStartHookError",
]);

function podError(reason: string): string {
  switch (reason) {
    case "ErrImageNeverPull":
    case "ImagePullBackOff":
    case "InvalidImageName":
      return "image_pull_error";
    case "PreCreateHookError":
    case "PostStartHookError":
      return "container_hook_error";
    default:
      return "container_config_error";
  }
}

const LAUNCH_ERRORS: { [reason: string]: string } = {
  not_found: "launch_not_found",
  conflict: "launch_conflict",
  unprocessable_entity: "launch_invalid",
  unauthorized: "launch_unauthorized",
  forbidden: "launch_forbidden",
  request_failed: "launch_request_failed",
  tls_unsupported: "launch_tls_unsupported",
  cluster_missing: "launch_cluster_missing",
};

const LAUNCH_DETAILS: { [reason: string]: string } = {
  tls_unsupported: "caCert and insecure aren't supported by this engine",
  cluster_missing: "The pool names no apiServer, and the engine knows of no cluster",
};

export class KubernetesLauncher implements WorkerLauncher {
  constructor(
    private readonly http: HttpClient,
    // The cluster the host can reach, for a pool that names no API server.
    private readonly local: () => Promise<Cluster | null> = async () => null,
  ) {}

  private async cluster(launcher: Launcher): Promise<Cluster> {
    if (typeof launcher["apiServer"] === "string") {
      return {
        url: launcher["apiServer"].replace(/\/+$/, ""),
        token: launcher.token ?? null,
        ca: typeof launcher["caCert"] === "string" && launcher["caCert"] !== "" ? launcher["caCert"] : null,
        insecure: launcher["insecure"] === true,
      };
    }
    const local = await this.local();
    if (!local) throw new ApiError("cluster_missing");
    return local;
  }

  private async request(cluster: Cluster, method: string, path: string, body?: unknown) {
    const request: HttpRequest = {
      method,
      url: cluster.url + path,
      headers: {
        accept: "application/json",
        ...(body === undefined ? {} : { "content-type": "application/json" }),
        ...(cluster.token ? { authorization: `Bearer ${cluster.token}` } : {}),
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      timeoutMs: REQUEST_TIMEOUT_MS,
    };
    if (cluster.insecure || cluster.ca) {
      request.tls = cluster.insecure ? { insecure: true } : { ca: cluster.ca! };
    }
    let response;
    try {
      response = await this.http(request);
    } catch (error) {
      // A cluster the host can't trust as the pool says won't be reached at all.
      if (error instanceof TlsUnsupported) throw new ApiError("tls_unsupported");
      const why = error instanceof Error && error.message ? `: ${error.message}` : "";
      throw new ApiError("request_failed", `${cluster.url} couldn't be reached${why}`);
    }
    const { status } = response;
    if (status >= 200 && status < 300) return response.body;
    let message: unknown;
    try {
      message = parseJson(response.body)["message"];
    } catch {
      message = null;
    }
    throw new ApiError(
      status === 404
        ? "not_found"
        : status === 409
          ? "conflict"
          : status === 422
            ? "unprocessable_entity"
            : status === 401
              ? "unauthorized"
              : status === 403
                ? "forbidden"
                : "api_error",
      typeof message === "string" && message !== "" ? truncateBytes(message, LOG_MAX_BYTES) : null,
    );
  }

  async launch({ launcher, env, args, pool }: LaunchRequest): Promise<LaunchResult> {
    const { job, namespace } = jobFor(launcher, env, args, pool);
    try {
      const cluster = await this.cluster(launcher);
      const body = parseJson(
        await this.request(cluster, "POST", path`/apis/batch/v1/namespaces/${namespace}/jobs`, job),
      );
      const metadata = body["metadata"];
      const name = isObject(metadata) ? metadata["name"] : undefined;
      if (typeof name !== "string") return { ok: false, error: "launch_api_error" };
      const data: JobData = { jobName: name, namespace };
      return { ok: true, data };
    } catch (error) {
      return launchFailure(error);
    }
  }

  // The job a launch would create, created as a dry run: the API server checks
  // it as it would a real one, permissions and admission included, and keeps
  // nothing.
  async check({ launcher, env, args, pool }: CheckRequest): Promise<CheckResult> {
    const { job, namespace } = jobFor(launcher, env, args, pool);
    try {
      const cluster = await this.cluster(launcher);
      await this.request(cluster, "POST", path`/apis/batch/v1/namespaces/${namespace}/jobs?dryRun=All`, job);
      return { ok: true, detail: `Job for image ${launcher["image"]} accepted in namespace ${namespace} (dry run)` };
    } catch (error) {
      return launchFailure(error);
    }
  }

  async stop(data: LaunchData, launcher: Launcher): Promise<StopResult> {
    const { jobName, namespace } = data as JobData;
    try {
      const cluster = await this.cluster(launcher);
      await this.request(
        cluster,
        "DELETE",
        path`/apis/batch/v1/namespaces/${namespace}/jobs/${jobName}?propagationPolicy=Background`,
      );
      return { ok: true };
    } catch (error) {
      const reason = error instanceof ApiError ? error.reason : "api_error";
      return reason === "not_found" ? { ok: true } : { ok: false, error: reason };
    }
  }

  async poll(data: LaunchData, launcher: Launcher): Promise<PollResult> {
    const { jobName, namespace } = data as JobData;
    let cluster: Cluster;
    let job: Obj;
    try {
      cluster = await this.cluster(launcher);
      job = parseJson(
        await this.request(cluster, "GET", path`/apis/batch/v1/namespaces/${namespace}/jobs/${jobName}`),
      );
    } catch (error) {
      if (error instanceof ApiError && error.reason === "not_found") {
        return { status: "exited", error: null, logs: null };
      }
      // A cluster that can't be asked says nothing about the worker.
      return { status: "failed", reason: error instanceof ApiError ? error.reason : "api_error" };
    }
    const status = isObject(job["status"]) ? job["status"] : {};
    const conditions = (Array.isArray(status["conditions"]) ? status["conditions"] : []) as Obj[];
    const has = (type: string) => conditions.some((c) => c["type"] === type && c["status"] === "True");
    if (has("Complete")) return { status: "exited", error: null, logs: null };
    const pod = await this.pod(cluster, namespace, jobName);
    if (has("Failed")) {
      // An evicted pod's containers never say so: only the pod does.
      const evicted = pod && podStatus(pod)["reason"] === "Evicted";
      if (evicted) return { status: "exited", error: "pod_evicted", logs: podMessage(pod) };
      const terminated = pod && terminatedReason(pod);
      const error = terminated ?? failureReason(conditions);
      const logs = pod ? await this.podLog(cluster, namespace, pod) : null;
      return { status: "exited", error, logs };
    }
    // No terminal condition yet: a container can be stuck in a way a job never
    // reports (an image that can't be pulled, a bad config). Its job would go
    // on trying for good, so it's deleted, and the worker is only said to have
    // gone once it has been: until then it's still there, waiting.
    const waiting = pod && terminalWaiting(pod);
    if (waiting && (await this.stop(data, launcher)).ok) {
      return { status: "exited", error: podError(waiting.reason), logs: waiting.message };
    }
    const detail = pod ? pendingDetail(pod) : "no pod yet";
    return detail ? { status: "running", detail } : { status: "running" };
  }

  private async pod(cluster: Cluster, namespace: string, jobName: string): Promise<Obj | null> {
    try {
      const body = parseJson(
        await this.request(
          cluster,
          "GET",
          path`/api/v1/namespaces/${namespace}/pods?labelSelector=job-name%3D${jobName}`,
        ),
      );
      const items = body["items"];
      return Array.isArray(items) && isObject(items[0]) ? items[0] : null;
    } catch {
      return null;
    }
  }

  private async podLog(cluster: Cluster, namespace: string, pod: Obj): Promise<string | null> {
    const metadata = isObject(pod["metadata"]) ? pod["metadata"] : {};
    const name = metadata["name"];
    if (typeof name !== "string") return null;
    try {
      const body = await this.request(
        cluster,
        "GET",
        path`/api/v1/namespaces/${namespace}/pods/${name}/log?tailLines=${String(LOG_TAIL_LINES)}`,
      );
      return body === "" ? null : truncateBytes(body, LOG_MAX_BYTES);
    } catch {
      return null;
    }
  }
}

// An API path, with what's put into it escaped, so that a name can't make it
// another path (or add to its query).
function path(strings: TemplateStringsArray, ...parts: string[]): string {
  return strings.reduce((out, string, i) => out + encodeURIComponent(parts[i - 1]!) + string);
}

// The job a launch creates for a worker, and the namespace it's in.
function jobFor(
  launcher: Launcher,
  env: { [name: string]: string },
  args: string[],
  pool: string,
): { job: Obj; namespace: string } {
  const namespace = typeof launcher["namespace"] === "string" ? launcher["namespace"] : "default";
  const jobName = generateJobName(pool);
  const container: Obj = {
    name: "worker",
    image: launcher["image"],
    args,
    env: Object.entries(env).map(([name, value]) => ({ name, value })),
  };
  if (typeof launcher["imagePullPolicy"] === "string") {
    container["imagePullPolicy"] = launcher["imagePullPolicy"];
  }
  const resources = resourceSpec(launcher["resources"]);
  if (resources) container["resources"] = resources;
  if (nonEmpty(launcher["volumeMounts"])) container["volumeMounts"] = launcher["volumeMounts"];

  const podSpec: Obj = { restartPolicy: "Never", containers: [container] };
  if (typeof launcher["serviceAccount"] === "string") {
    podSpec["serviceAccountName"] = launcher["serviceAccount"];
  }
  if (isObject(launcher["nodeSelector"]) && Object.keys(launcher["nodeSelector"]).length > 0) {
    podSpec["nodeSelector"] = launcher["nodeSelector"];
  }
  if (nonEmpty(launcher["tolerations"])) podSpec["tolerations"] = launcher["tolerations"];
  if (nonEmpty(launcher["imagePullSecrets"])) {
    podSpec["imagePullSecrets"] = (launcher["imagePullSecrets"] as string[]).map((name) => ({ name }));
  }
  if (nonEmpty(launcher["hostAliases"])) podSpec["hostAliases"] = launcher["hostAliases"];
  if (nonEmpty(launcher["volumes"])) podSpec["volumes"] = launcher["volumes"];

  const labels: Obj = {
    "app.kubernetes.io/managed-by": "coflux",
    "coflux.com/component": "worker",
    ...(isObject(launcher["labels"]) ? launcher["labels"] : {}),
  };
  const annotations = isObject(launcher["annotations"]) ? launcher["annotations"] : {};
  const podMetadata: Obj = { labels: { ...labels, "job-name": jobName } };
  if (Object.keys(annotations).length > 0) podMetadata["annotations"] = annotations;

  const jobSpec: Obj = {
    backoffLimit: 0,
    ttlSecondsAfterFinished: 300,
    template: { metadata: podMetadata, spec: podSpec },
  };
  if (typeof launcher["activeDeadlineSeconds"] === "number") {
    jobSpec["activeDeadlineSeconds"] = launcher["activeDeadlineSeconds"];
  }
  const job = {
    apiVersion: "batch/v1",
    kind: "Job",
    metadata: { name: jobName, namespace, labels },
    spec: jobSpec,
  };
  return { job, namespace };
}

// A failed request as a launch's failure, with what the API server said
// about it where there's nothing more particular to say.
function launchFailure(error: unknown): { ok: false; error: string; detail?: string } {
  const reason = error instanceof ApiError ? error.reason : "api_error";
  const code = LAUNCH_ERRORS[reason] ?? "launch_api_error";
  const detail = LAUNCH_DETAILS[reason] ?? (error instanceof ApiError ? error.detail : null);
  return detail ? { ok: false, error: code, detail } : { ok: false, error: code };
}

const nonEmpty = (value: unknown) => Array.isArray(value) && value.length > 0;

const podStatus = (pod: Obj): Obj => (isObject(pod["status"]) ? pod["status"] : {});

function podMessage(pod: Obj): string | null {
  const message = podStatus(pod)["message"];
  return typeof message === "string" && message !== "" ? message : null;
}

function containerStatuses(pod: Obj): Obj[] {
  const status = podStatus(pod);
  return (Array.isArray(status["containerStatuses"]) ? status["containerStatuses"] : []) as Obj[];
}

// What a pod that isn't running yet is waiting on: to be scheduled, or for its
// container, which may be pulling an image, or backing off one it couldn't.
// Null for one that's running.
function pendingDetail(pod: Obj): string | null {
  const status = podStatus(pod);
  if (status["phase"] !== "Pending") return null;
  const conditions = (Array.isArray(status["conditions"]) ? status["conditions"] : []) as Obj[];
  const scheduled = conditions.find((c) => c["type"] === "PodScheduled");
  if (scheduled && scheduled["status"] !== "True") {
    const reason = typeof scheduled["reason"] === "string" ? scheduled["reason"] : "Unscheduled";
    const message = typeof scheduled["message"] === "string" ? scheduled["message"] : "";
    return message ? `${reason}: ${message}` : reason;
  }
  for (const container of containerStatuses(pod)) {
    const state = isObject(container["state"]) ? container["state"] : {};
    const waiting = state["waiting"];
    if (!isObject(waiting) || typeof waiting["reason"] !== "string") continue;
    const message = typeof waiting["message"] === "string" ? waiting["message"] : "";
    return message ? `${waiting["reason"]}: ${message}` : waiting["reason"];
  }
  return "Pending";
}

function terminatedReason(pod: Obj): string | null {
  for (const status of containerStatuses(pod)) {
    const state = isObject(status["state"]) ? status["state"] : {};
    const terminated = state["terminated"];
    if (!isObject(terminated) || typeof terminated["reason"] !== "string") continue;
    switch (terminated["reason"]) {
      case "OOMKilled":
        return "oom_killed";
      case "DeadlineExceeded":
        return "job_deadline_exceeded";
      case "Evicted":
        return "pod_evicted";
      case "Error":
        return Number.isInteger(terminated["exitCode"]) ? `exit_code:${terminated["exitCode"]}` : null;
      default:
        return null;
    }
  }
  return null;
}

function terminalWaiting(pod: Obj): { reason: string; message: string | null } | null {
  for (const status of containerStatuses(pod)) {
    const state = isObject(status["state"]) ? status["state"] : {};
    const waiting = state["waiting"];
    if (!isObject(waiting) || typeof waiting["reason"] !== "string") continue;
    if (!TERMINAL_WAITING.has(waiting["reason"])) continue;
    const message = typeof waiting["message"] === "string" && waiting["message"] !== "" ? waiting["message"] : null;
    return { reason: waiting["reason"], message };
  }
  return null;
}

function failureReason(conditions: Obj[]): string {
  const failed = conditions.find((c) => c["type"] === "Failed" && c["status"] === "True");
  if (failed?.["reason"] === "DeadlineExceeded") return "job_deadline_exceeded";
  if (failed?.["reason"] === "BackoffLimitExceeded") return "job_backoff_exceeded";
  return "job_failed";
}

// `cpu` and `memory` are requests, a `gpu` is requested and limited, and
// `limits` limits CPU and memory.
function resourceSpec(resources: unknown): Obj | null {
  if (!isObject(resources)) return null;
  const requests: Obj = {};
  const limits: Obj = {};
  for (const [key, value] of Object.entries(resources)) {
    if (key === "cpu" || key === "memory") requests[key] = value;
    else if (key === "gpu") {
      requests["nvidia.com/gpu"] = value;
      limits["nvidia.com/gpu"] = value;
    } else if (key === "limits" && isObject(value)) {
      if (value["cpu"]) limits["cpu"] = value["cpu"];
      if (value["memory"]) limits["memory"] = value["memory"];
    }
  }
  const spec: Obj = {};
  if (Object.keys(requests).length > 0) spec["requests"] = requests;
  if (Object.keys(limits).length > 0) spec["limits"] = limits;
  return Object.keys(spec).length > 0 ? spec : null;
}

// Base32 (extended hex), lower case, as a Kubernetes name has to be.
function generateJobName(pool: string): string {
  const ALPHABET = "0123456789abcdefghijklmnopqrstuv";
  const bytes = crypto.getRandomValues(new Uint8Array(5));
  let bits = 0;
  let value = 0;
  let suffix = "";
  for (const byte of bytes) {
    value = (value << 8) | byte;
    bits += 8;
    while (bits >= 5) {
      suffix += ALPHABET[(value >>> (bits - 5)) & 31];
      bits -= 5;
    }
  }
  return `coflux-${pool}-${suffix}`.toLowerCase().replace(/[^a-z0-9-]/g, "-").slice(0, 63);
}
