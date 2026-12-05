// Runs workers as Amazon ECS tasks.
//
// A pool names a task definition, and each worker is one task run from it,
// with the container's command overridden to the worker's arguments and its
// environment to what the worker needs to connect. Everything else (image,
// CPU and memory, roles, logging) belongs to the task definition.
//
// ECS has no log API of its own. A stopped task carries a `stoppedReason`,
// which is the diagnostic when a task never started, so that stands in for a
// log tail, unless the task definition logs to CloudWatch and the role may
// read it.

import { Aws, type AwsError, type Connection, commonLaunchError, describe, failureOf, unauthorized } from "./aws.ts";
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
} from "./types.ts";
import { LOG_MAX_BYTES, LOG_TAIL_LINES, isObject, truncateBytes } from "./util.ts";

const API_TARGET_PREFIX = "AmazonEC2ContainerServiceV20141113";
const LOGS_TARGET_PREFIX = "Logs_20140328";
const REASON_MAX_BYTES = 1024;
// ECS limits `startedBy` to 36 characters.
const STARTED_BY_MAX_LENGTH = 36;

const INVALID_ERRORS = new Set([
  "InvalidParameterException",
  "PlatformTaskDefinitionIncompatibilityException",
  "PlatformUnknownException",
  "UnsupportedFeatureException",
  "BlockedException",
]);

interface TaskData {
  taskArn: string;
  cluster: string;
  containerName: string;
}

type Task = { [key: string]: unknown };
type Container = { [key: string]: unknown };

class LaunchFailure extends Error {
  constructor(
    readonly code: string,
    readonly detail: string | null = null,
  ) {
    super(code);
  }
}

export class EcsLauncher implements WorkerLauncher {
  constructor(private readonly aws: Aws) {}

  private connect(launcher: Launcher) {
    return this.aws.connect(launcher, (region) => `https://ecs.${region}.amazonaws.com`);
  }

  private request(connection: Connection, action: string, body: unknown) {
    return this.aws.json(
      connection,
      "ecs",
      connection.region,
      connection.endpoint,
      `${API_TARGET_PREFIX}.${action}`,
      body,
    );
  }

  async launch({ launcher, env, args, pool }: LaunchRequest): Promise<LaunchResult> {
    try {
      const connection = await this.connect(launcher);
      const containerName = await this.containerName(connection, launcher);
      const taskArn = await this.runTask(connection, launcher, containerName, env, args, pool);
      const data: TaskData = { taskArn, cluster: launcher["cluster"] as string, containerName };
      return { ok: true, data };
    } catch (error) {
      const { code, detail } =
        error instanceof LaunchFailure ? error : launchError(failureOf(error));
      return { ok: false, error: code, detail };
    }
  }

  // What a launch would find wrong short of running a task: the task
  // definition and its container, the cluster, and networking that the task
  // definition can't run without.
  async check({ launcher }: CheckRequest): Promise<CheckResult> {
    try {
      const connection = await this.connect(launcher);
      const named = typeof launcher["containerName"] === "string" ? launcher["containerName"] : undefined;
      let definition: Task | null;
      try {
        definition = await this.taskDefinition(connection, launcher);
      } catch (error) {
        // A launch with its container named doesn't describe the task
        // definition, so may well not be allowed to: being refused says nothing.
        const failure = failureOf(error);
        if (named === undefined || failure.kind !== "api" || failure.type !== "AccessDeniedException") {
          throw error;
        }
        definition = null;
      }
      const names = definition ? containerNames(definition) : [];
      const container = named ?? names[0];
      if (container === undefined || (definition && !names.includes(container))) {
        throw new LaunchFailure(
          "launch_no_container",
          container === undefined ? null : `The task definition has no container named ${container}`,
        );
      }
      const cluster = launcher["cluster"] as string;
      await this.checkCluster(connection, cluster);
      const subnets = launcher["subnets"];
      if (definition?.["networkMode"] === "awsvpc" && !(Array.isArray(subnets) && subnets.length > 0)) {
        throw new LaunchFailure(
          "launch_invalid",
          "The task definition uses awsvpc networking, so the pool needs subnets",
        );
      }
      const revision =
        definition === null
          ? `${String(launcher["taskDefinition"])} (not allowed to describe it)`
          : typeof definition["family"] === "string" && definition["revision"] !== undefined
            ? `${definition["family"]}:${definition["revision"]}`
            : String(launcher["taskDefinition"]);
      return { ok: true, detail: `Task definition ${revision}, container ${container}, cluster ${cluster}` };
    } catch (error) {
      const { code, detail } =
        error instanceof LaunchFailure ? error : launchError(failureOf(error));
      return { ok: false, error: code, detail };
    }
  }

  async stop(data: LaunchData, launcher: Launcher): Promise<StopResult> {
    const { taskArn, cluster } = data as TaskData;
    try {
      const connection = await this.connect(launcher);
      await this.request(connection, "StopTask", {
        cluster,
        task: taskArn,
        reason: "Stopped by Coflux",
      });
      return { ok: true };
    } catch (error) {
      const failure = failureOf(error);
      // Already gone, which is what was being asked for.
      if (failure.kind === "api" && failure.type === "InvalidParameterException" && failure.message) {
        return /not found/i.test(failure.message) ? { ok: true } : { ok: false, error: "stop_invalid" };
      }
      return { ok: false, error: describe(failure) };
    }
  }

  async poll(data: LaunchData, launcher: Launcher): Promise<PollResult> {
    const { taskArn, cluster, containerName } = data as TaskData;
    let connection: Connection;
    let body: { [key: string]: unknown };
    try {
      connection = await this.connect(launcher);
      body = await this.request(connection, "DescribeTasks", { cluster, tasks: [taskArn] });
    } catch (error) {
      return { status: "failed", reason: describe(failureOf(error)) };
    }
    const tasks = Array.isArray(body["tasks"]) ? (body["tasks"] as Task[]) : [];
    const failures = Array.isArray(body["failures"]) ? (body["failures"] as Task[]) : [];
    const task = tasks[0];
    if (task) {
      // Anything but stopped (provisioning, pending, running, or on its way to
      // stopped) hasn't finished yet.
      if (task["lastStatus"] !== "STOPPED") {
        // Until it's running, what it's waiting on (provisioning, pending).
        const status = task["lastStatus"];
        return typeof status === "string" && status !== "RUNNING"
          ? { status: "running", detail: status }
          : { status: "running" };
      }
      const error = stopError(task, containerName);
      const logs = error ? await this.failureLogs(task, containerName, connection) : null;
      return { status: "exited", error, logs };
    }
    // A stopped task is only described for an hour or so afterwards; one that
    // has aged out has nothing left to say.
    if (failures[0]?.["reason"] === "MISSING") return { status: "exited", error: null, logs: null };
    if (failures[0]) return { status: "failed", reason: `describe_failed:${failures[0]["reason"]}` };
    return { status: "failed", reason: "unexpected_response" };
  }

  // Without a name to override, the task definition says what its container
  // is called.
  private async containerName(connection: Connection, launcher: Launcher): Promise<string> {
    if (typeof launcher["containerName"] === "string") return launcher["containerName"];
    const name = containerNames(await this.taskDefinition(connection, launcher))[0];
    if (name === undefined) throw new LaunchFailure("launch_no_container");
    return name;
  }

  private async taskDefinition(connection: Connection, launcher: Launcher): Promise<Task> {
    let body: { [key: string]: unknown };
    try {
      body = await this.request(connection, "DescribeTaskDefinition", {
        taskDefinition: launcher["taskDefinition"],
      });
    } catch (error) {
      const failure = failureOf(error);
      // A task definition that doesn't exist is only reported as one that
      // couldn't be described.
      if (failure.kind === "api" && failure.type === "ClientException") {
        throw new LaunchFailure("launch_task_definition_not_found", failure.message);
      }
      throw error;
    }
    return isObject(body["taskDefinition"]) ? (body["taskDefinition"] as Task) : {};
  }

  // A cluster that isn't there, or isn't active. Best-effort: describing it
  // takes a permission launching doesn't, so being refused says nothing.
  private async checkCluster(connection: Connection, cluster: string): Promise<void> {
    let body: { [key: string]: unknown };
    try {
      body = await this.request(connection, "DescribeClusters", { clusters: [cluster] });
    } catch (error) {
      const failure = failureOf(error);
      if (failure.kind === "api" && failure.type === "AccessDeniedException") return;
      throw error;
    }
    const clusters = Array.isArray(body["clusters"]) ? (body["clusters"] as Task[]) : [];
    const failures = Array.isArray(body["failures"]) ? (body["failures"] as Task[]) : [];
    if (failures[0]?.["reason"] === "MISSING") throw new LaunchFailure("launch_cluster_not_found");
    const status = clusters[0]?.["status"];
    if (typeof status === "string" && status !== "ACTIVE") {
      throw new LaunchFailure("launch_cluster_inactive", `The cluster is ${status.toLowerCase()}`);
    }
  }

  private async runTask(
    connection: Connection,
    launcher: Launcher,
    containerName: string,
    env: { [name: string]: string },
    args: string[],
    pool: string,
  ): Promise<string> {
    const body: { [key: string]: unknown } = {
      cluster: launcher["cluster"],
      taskDefinition: launcher["taskDefinition"],
      count: 1,
      overrides: {
        containerOverrides: [
          {
            name: containerName,
            command: args,
            environment: Object.entries(env).map(([name, value]) => ({ name, value })),
          },
        ],
      },
      startedBy: `coflux:${pool}`.slice(0, STARTED_BY_MAX_LENGTH),
    };
    if (typeof launcher["capacityProvider"] === "string") {
      body["capacityProviderStrategy"] = [{ capacityProvider: launcher["capacityProvider"], weight: 1 }];
    } else {
      body["launchType"] = launcher["launchType"] ?? "FARGATE";
    }
    const subnets = launcher["subnets"];
    if (Array.isArray(subnets) && subnets.length > 0) {
      const awsvpc: { [key: string]: unknown } = {
        subnets,
        assignPublicIp: launcher["assignPublicIp"] ? "ENABLED" : "DISABLED",
      };
      const groups = launcher["securityGroups"];
      if (Array.isArray(groups) && groups.length > 0) awsvpc["securityGroups"] = groups;
      body["networkConfiguration"] = { awsvpcConfiguration: awsvpc };
    }
    if (typeof launcher["platformVersion"] === "string") {
      body["platformVersion"] = launcher["platformVersion"];
    }
    const response = await this.request(connection, "RunTask", body);
    const tasks = Array.isArray(response["tasks"]) ? (response["tasks"] as Task[]) : [];
    const failures = Array.isArray(response["failures"]) ? (response["failures"] as Task[]) : [];
    if (typeof tasks[0]?.["taskArn"] === "string") return tasks[0]["taskArn"];
    // No task and no error: the request was fine, but nothing could place it.
    if (failures[0]) {
      const detail = failures[0]["detail"];
      throw new LaunchFailure(
        `launch_failed:${failures[0]["reason"]}`,
        typeof detail === "string" ? detail : null,
      );
    }
    throw new LaunchFailure("launch_api_error");
  }

  // The container's own output where CloudWatch has it and the role may read
  // it, or else what ECS said about the stop. Every step is best-effort: the
  // worker has already gone, and a log that can't be read mustn't fail a poll.
  private async failureLogs(task: Task, containerName: string, connection: Connection) {
    try {
      return (await this.logTail(task, containerName, connection)) ?? stopDetail(task, containerName);
    } catch {
      return stopDetail(task, containerName);
    }
  }

  private async logTail(task: Task, containerName: string, connection: Connection) {
    const arn = task["taskDefinitionArn"];
    if (typeof arn !== "string") return null;
    const body = await this.request(connection, "DescribeTaskDefinition", { taskDefinition: arn });
    const definition = body["taskDefinition"];
    const containers = isObject(definition) ? definition["containerDefinitions"] : undefined;
    if (!Array.isArray(containers)) return null;
    const container = (containers.find((c) => isObject(c) && c["name"] === containerName) ??
      containers[0]) as Container | undefined;
    const config = container?.["logConfiguration"];
    if (!isObject(config) || config["logDriver"] !== "awslogs" || !isObject(config["options"])) {
      return null;
    }
    const options = config["options"] as { [key: string]: unknown };
    const group = options["awslogs-group"];
    const prefix = options["awslogs-stream-prefix"];
    const taskId = typeof task["taskArn"] === "string" ? task["taskArn"].split("/").pop() : undefined;
    const containers2 = Array.isArray(task["containers"]) ? (task["containers"] as Container[]) : [];
    const name = containerName || (containers2[0]?.["name"] as string | undefined);
    if (typeof group !== "string" || !group || typeof prefix !== "string" || !prefix) return null;
    if (!name || !taskId) return null;
    const region = typeof options["awslogs-region"] === "string" ? options["awslogs-region"] : connection.region;
    // A separate service and endpoint: the pool's endpoint override is ECS's.
    const events = await this.aws.json(
      connection,
      "logs",
      region,
      `https://logs.${region}.amazonaws.com`,
      `${LOGS_TARGET_PREFIX}.GetLogEvents`,
      {
        logGroupName: group,
        logStreamName: `${prefix}/${name}/${taskId}`,
        limit: LOG_TAIL_LINES,
        startFromHead: false,
      },
    );
    if (!Array.isArray(events["events"])) return null;
    const text = (events["events"] as Container[])
      .map((e) => e["message"])
      .filter((m): m is string => typeof m === "string")
      .join("\n")
      .trim();
    return text === "" ? null : truncateBytes(text, LOG_MAX_BYTES);
  }
}

function containerNames(definition: Task): string[] {
  const containers = definition["containerDefinitions"];
  if (!Array.isArray(containers)) return [];
  return containers
    .map((c) => (isObject(c) ? c["name"] : undefined))
    .filter((name): name is string => typeof name === "string");
}

function findContainer(task: Task, containerName: string): Container | undefined {
  const containers = Array.isArray(task["containers"]) ? (task["containers"] as Container[]) : [];
  return (
    containers.find((c) => c["name"] === containerName) ??
    containers.find((c) => Number.isInteger(c["exitCode"]))
  );
}

// Null for a task that stopped because it was asked to, or exited cleanly.
function stopError(task: Task, containerName: string): string | null {
  switch (task["stopCode"]) {
    case "UserInitiated":
    case "ServiceSchedulerInitiated":
      return null;
    case "SpotInterruption":
    case "TerminationNotice":
      return "spot_interrupted";
    case "TaskFailedToStart":
      return failedToStart(task["stoppedReason"]);
    case "EssentialContainerExited":
      return containerExitError(task, containerName);
    default:
      return (
        containerExitError(task, containerName) ??
        (typeof task["stoppedReason"] === "string" ? "task_stopped" : null)
      );
  }
}

function failedToStart(reason: unknown): string {
  if (typeof reason !== "string") return "task_failed_to_start";
  if (reason.includes("CannotPull")) return "image_pull_error";
  if (reason.includes("ResourceInitializationError")) return "resource_initialization_error";
  if (reason.includes("CannotCreateContainerError")) return "container_start_error";
  if (reason.includes("CannotStartContainerError")) return "container_start_error";
  return "task_failed_to_start";
}

function containerExitError(task: Task, containerName: string): string | null {
  if (!Array.isArray(task["containers"])) return "container_exited";
  const container = findContainer(task, containerName);
  if (!container) return "container_exited";
  if (typeof container["reason"] === "string" && container["reason"].includes("OutOfMemory")) {
    return "oom_killed";
  }
  const code = container["exitCode"];
  if (code === 0) return null;
  return Number.isInteger(code) ? `exit_code:${code}` : "container_exited";
}

// ECS's own account of the stop: the task's reason, and whatever the container
// reported, which is where anything specific tends to be.
function stopDetail(task: Task, containerName: string): string | null {
  const container = findContainer(task, containerName);
  const reason = task["stoppedReason"];
  const parts = [
    typeof reason === "string" && reason !== "" ? truncateBytes(reason, REASON_MAX_BYTES) : null,
    container && typeof container["reason"] === "string" ? container["reason"] : null,
    container && Number.isInteger(container["exitCode"]) ? `exit code ${container["exitCode"]}` : null,
  ].filter((p): p is string => p !== null && p !== "");
  const unique = [...new Set(parts)];
  return unique.length === 0 ? null : truncateBytes(unique.join(" - "), REASON_MAX_BYTES);
}

function launchError(error: AwsError): { code: string; detail: string | null } {
  const common = commonLaunchError(error);
  if (common) return { code: common.error, detail: common.detail };
  if (error.kind !== "api") return { code: "launch_api_error", detail: null };
  const { type, message } = error;
  let code = "launch_api_error";
  if (type === "ClusterNotFoundException") code = "launch_cluster_not_found";
  else if (type === "ClientException" && message && /task ?definition/i.test(message) && /not found/i.test(message)) {
    code = "launch_task_definition_not_found";
  } else if (type === "ClientException" || (type !== null && INVALID_ERRORS.has(type))) code = "launch_invalid";
  else if (type === "AccessDeniedException") code = "launch_forbidden";
  else if (unauthorized(type)) code = "launch_unauthorized";
  else if (type === "ThrottlingException" || type === "TooManyRequestsException") code = "launch_throttled";
  else if (type === "ServerException") code = "launch_server_error";
  return { code, detail: message };
}
