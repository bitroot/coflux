// A run's history, from the newest epoch that has it, in the engine's forms. In
// Elixir, a stage of an execution's life was a row of its own (assignments,
// results, completions); in the engine it's a column, and a result holds what
// the run topic publishes for it.
//
// What can only be settled once every run is in (results handed off to another
// execution, the cache, and what unfinished executions wait for) is collected
// here and done in `settle.ts`.

import { buildKey, CAUSES, type Cause } from "@coflux/core";
import type { NodeSql } from "../sql.ts";
import { cacheConfig, decodeParamsSet, type Workspaces } from "./config.ts";
import { type Epoch, type ExecutionRef, type Obj, type Principal, summarise, type Tags } from "./epoch.ts";
import { hex } from "./old.ts";
import { resolveHandoffs } from "./settle.ts";

type Json = Obj[string];

// Elixir's completion kinds, by their code, as the engine names them.
const KINDS = [
  "succeeded",
  "errored",
  "abandoned",
  "crashed",
  "timeout",
  "cancelled",
  "suspended",
  "recurred",
  "deferred",
  "cached",
  "spawned",
  "stream_errored",
  "stream_timeout",
];
const FAILURES = new Set(["errored", "abandoned", "crashed", "timeout", "stream_errored"]);
const HANDOFFS = new Set(["deferred", "cached", "spawned"]);
// Ways of losing an execution, which don't replace a result it had recorded.
const LOST = new Set(["abandoned", "crashed", "timeout"]);
// What a result of each kind is, where it has no payload of its own.
const RESULT_TYPES: { [kind: string]: string } = {
  abandoned: "abandoned",
  crashed: "crashed",
  timeout: "timeout",
};
const STREAM_REASONS = ["complete", "errored", null, "timeout"];

// An execution's result and completion, which since orchestration migration 4
// are rows of their own.
const COMPLETION_COLUMNS = `
  res.value_id, res.error_id, res.retryable, res.created_at AS result_at,
  c.kind, c.successor_id, c.successor_ref_id, c.created_at AS completed_at,
  c.created_by AS completed_by`;

// Before that, one row was both, with a type in place of the kind. 0.12 never
// brought rotated epochs up to date, so one from 0.9 to 0.11 is still like this.
// The types map onto kinds as migration 4 mapped them.
const LEGACY_COMPLETION_COLUMNS = `
  res.value_id, res.error_id,
  CASE WHEN res.error_id IS NOT NULL THEN res.retryable END AS retryable,
  res.created_at AS result_at,
  CASE res.type
    WHEN 0 THEN 1 WHEN 1 THEN 0 WHEN 2 THEN 2 WHEN 3 THEN 5 WHEN 4 THEN 8
    WHEN 5 THEN 9 WHEN 6 THEN 6 WHEN 7 THEN 10 WHEN 8 THEN 4 WHEN 9 THEN 7
  END AS kind,
  res.successor_id, res.successor_ref_id, res.created_at AS completed_at,
  res.created_by AS completed_by`;

const principalJson = (principal: Principal | null) => principal && JSON.stringify(principal);

export interface Key {
  runId: number;
  run: string;
  step: number;
  attempt: number;
}

export interface Handoff {
  key: Key;
  target: string;
  // What Elixir had resolved it to, for a target that didn't make it across.
  // Read only then, as it's a whole value.
  known: () => Obj | null;
}

export interface Unfinished {
  key: Key;
  epoch: Epoch;
  sessionId: number | null;
  // What a resumed execution was suspended waiting for, any of which lets it go.
  waits: string[];
}

export interface Collected {
  handoffs: Handoff[];
  unfinished: Unfinished[];
  // Unfinished in a run that rotation left behind in an older epoch.
  stranded: number;
}

function effectiveRequires(run: Tags, step: Tags): Tags {
  const merged = { ...run, ...step };
  for (const [key, values] of Object.entries(merged)) {
    if (values !== true && values.length === 0) delete merged[key];
  }
  return merged;
}

const hasTags = (tags: Tags) => Object.keys(tags).length > 0;

interface StepRow {
  id: number;
  number: number;
  parent_id: number | null;
  module: string;
  target: string;
  type: number;
  wait_for: number;
  cache_config_id: number | null;
  memo_key: Uint8Array | null;
  retry_limit: number;
  retry_backoff_min_ms: number;
  retry_backoff_max_ms: number;
  recurrent: number;
  delay_ms: number;
  timeout_ms: number;
  streams_buffer: number | null;
  streams_timeout_ms: number | null;
  requires_tag_set_id: number | null;
  concurrency_key: Uint8Array | null;
  concurrency_limit: number;
  group_key: string | null;
  group_limit: number;
  created_at: number;
}

interface ExecutionRow {
  id: number;
  step_id: number;
  attempt: number;
  workspace_id: number;
  execute_after: number | null;
  created_at: number;
  created_by: number | null;
  catalog_sequence: number | null;
  session_id: number | null;
  assigned_at: number | null;
  assigned_catalog: number | null;
  value_id: number | null;
  error_id: number | null;
  retryable: number | null;
  result_at: number | null;
  kind: number | null;
  successor_id: number | null;
  successor_ref_id: number | null;
  completed_at: number | null;
  completed_by: number | null;
}

function stepColumns(epoch: Epoch): string {
  const db = epoch.db;
  const col = (names: string[], as: string, fallback = "NULL") =>
    `${db.column("steps", names, fallback)} AS ${as}`;
  return [
    "id",
    "number",
    "parent_id",
    "module",
    "target",
    "type",
    "wait_for",
    "cache_config_id",
    "memo_key",
    "retry_limit",
    col(["retry_backoff_min_ms", "retry_backoff_min"], "retry_backoff_min_ms", "0"),
    col(["retry_backoff_max_ms", "retry_backoff_max"], "retry_backoff_max_ms", "0"),
    "recurrent",
    col(["delay_ms", "delay"], "delay_ms", "0"),
    col(["timeout_ms", "timeout"], "timeout_ms", "0"),
    col(["streams_buffer"], "streams_buffer"),
    col(["streams_timeout_ms"], "streams_timeout_ms"),
    "requires_tag_set_id",
    col(["concurrency_key"], "concurrency_key"),
    col(["concurrency_limit"], "concurrency_limit", "0"),
    col(["group_key"], "group_key"),
    col(["group_limit"], "group_limit", "0"),
    "created_at",
  ].join(", ");
}

// The runs in an epoch, by external id, with when each was created.
export function listRuns(epoch: Epoch): { externalId: string; createdAt: number }[] {
  return epoch.db
    .all<{ external_id: string; created_at: number }>("SELECT external_id, created_at FROM runs")
    .map((r) => ({ externalId: r.external_id, createdAt: r.created_at }));
}

export class RunMigrator {
  constructor(
    private readonly sql: NodeSql,
    private readonly workspaces: Workspaces,
    // Catalog versions by the execution that published them.
    private readonly published: Map<string, number[]>,
    private readonly collected: Collected,
    private readonly now: number,
  ) {}

  private workspaceId(epoch: Epoch, id: number): number {
    return this.workspaces.get(epoch.workspace(id))!;
  }

  // A run from an epoch that isn't the active one was settled when it was
  // rotated, or should have been: rotation carried live runs forward, and the
  // Elixir server never scheduled what it left behind. Anything unfinished in
  // one is ended as abandoned, rather than run now, perhaps long after.
  migrate(epoch: Epoch, externalId: string, stale: boolean): void {
    const db = epoch.db;
    const optional = (table: string, names: string[], as: string) =>
      `${db.column(table, names)} AS ${as}`;
    const run = db.get<{
      id: number;
      parent_ref_id: number | null;
      requires_tag_set_id: number | null;
      memo: number | null;
      catalog_sequence: number | null;
      created_at: number;
      created_by: number | null;
    }>(
      `SELECT id, parent_ref_id, ${optional("runs", ["requires_tag_set_id"], "requires_tag_set_id")},
         ${optional("runs", ["memo"], "memo")}, ${optional("runs", ["catalog_sequence"], "catalog_sequence")},
         created_at, created_by
       FROM runs WHERE external_id = ?`,
      externalId,
    )!;
    const steps = db.all<StepRow>(
      `SELECT ${stepColumns(epoch)} FROM steps WHERE run_id = ? ORDER BY number`,
      run.id,
    );
    const executions = db.all<ExecutionRow>(
      `SELECT e.id, e.step_id, e.attempt, e.workspace_id, e.execute_after, e.created_at,
         e.created_by,
         ${db.columns("executions").has("catalog_sequence") ? "e.catalog_sequence" : "NULL"} AS catalog_sequence,
         a.session_id, a.created_at AS assigned_at,
         ${db.columns("assignments").has("catalog_sequence") ? "a.catalog_sequence" : "NULL"} AS assigned_catalog,
         ${db.has("completions") ? COMPLETION_COLUMNS : LEGACY_COMPLETION_COLUMNS}
       FROM executions e
       JOIN steps s ON s.id = e.step_id
       LEFT JOIN assignments a ON a.execution_id = e.id
       LEFT JOIN results res ON res.execution_id = e.id
       ${db.has("completions") ? "LEFT JOIN completions c ON c.execution_id = e.id" : ""}
       WHERE s.run_id = ?
       ORDER BY s.number, e.attempt`,
      run.id,
    );
    const root = steps.find((s) => s.parent_id === null);
    if (!root) throw new Error("run has no initial step");
    const rootExecution = executions.find((e) => e.step_id === root.id);
    if (!rootExecution) throw new Error("run's initial step has no execution");

    const stepsById = new Map(steps.map((s) => [s.id, s]));
    const executionsById = new Map(executions.map((e) => [e.id, e]));
    const where = (e: ExecutionRow) => ({ step: stepsById.get(e.step_id)!.number, attempt: e.attempt });

    // The run.
    const runRequires = epoch.tagSet(run.requires_tag_set_id);
    const options: Obj = {};
    if (hasTags(runRequires)) options["requires"] = runRequires;
    if (run.memo === 1) options["memo"] = true;
    if (run.parent_ref_id !== null) {
      const parent = epoch.ref(run.parent_ref_id);
      options["parent"] = { executionId: parent.executionId, module: parent.module, target: parent.target };
    }
    if (run.catalog_sequence !== null) options["catalog"] = run.catalog_sequence;
    const createdBy = epoch.principal(run.created_by);
    if (createdBy) options["createdBy"] = createdBy;
    const { id: runId } = this.sql.get<{ id: number }>(
      `INSERT INTO runs (external_id, options, workspace_id, module, target, created_at)
       VALUES (?, ?, ?, ?, ?, ?) RETURNING id`,
      externalId,
      JSON.stringify(options),
      this.workspaceId(epoch, rootExecution.workspace_id),
      root.module,
      root.target,
      run.created_at,
    )!;
    const keyOf = (e: ExecutionRow): Key => ({ runId, run: externalId, ...where(e) });

    // Which steps were made in a group, and which a parent linked to without
    // making them (memo hits).
    const groupOf = new Map<number, number | null>();
    const links = new Map<number, Json[][]>();
    for (const child of db.all<{ parent_id: number; child_id: number; group_id: number | null }>(
      `SELECT c.parent_id, c.child_id, c.group_id FROM children c
       JOIN executions e ON e.id = c.parent_id JOIN steps s ON s.id = e.step_id
       WHERE s.run_id = ? ORDER BY c.created_at, c.rowid`,
      run.id,
    )) {
      const execution = executionsById.get(child.child_id);
      if (!execution) continue;
      const step = stepsById.get(execution.step_id)!;
      if (step.parent_id === child.parent_id) {
        groupOf.set(step.id, child.group_id);
      } else {
        const { step: number, attempt } = where(execution);
        let list = links.get(child.parent_id);
        if (!list) links.set(child.parent_id, (list = []));
        list.push([number, attempt, child.group_id]);
      }
    }

    // Steps.
    for (const step of steps) {
      const args = db
        .all<{ value_id: number }>(
          "SELECT value_id FROM step_arguments WHERE step_id = ? ORDER BY position",
          step.id,
        )
        .map((a) => epoch.value(a.value_id));
      const namespace = `${step.module}:${step.target}`;
      const stepOptions: Obj = {
        retries:
          step.retry_limit === 0
            ? null
            : {
                limit: step.retry_limit === -1 ? null : step.retry_limit,
                backoffMinMs: step.retry_backoff_min_ms,
                backoffMaxMs: step.retry_backoff_max_ms,
              },
        timeoutMs: step.timeout_ms ?? 0,
      };
      if (step.delay_ms) stepOptions["delayMs"] = step.delay_ms;
      if (step.recurrent === 1) stepOptions["recurrent"] = true;
      if (step.streams_buffer !== null || step.streams_timeout_ms !== null) {
        stepOptions["streams"] = {
          buffer: step.streams_buffer === -1 ? null : step.streams_buffer,
          timeoutMs: step.streams_timeout_ms,
        };
      }
      const waitFor = decodeParamsSet(step.wait_for);
      if (waitFor.length > 0) stepOptions["waitFor"] = waitFor;
      const cache = cacheConfig(epoch, step.cache_config_id);
      if (cache) {
        const params = cache["params"] as boolean | number[];
        stepOptions["cache"] = {
          params,
          maxAgeMs: cache["max_age_ms"]!,
          namespace: cache["namespace"]!,
          version: cache["version"]!,
        };
        // As the engine would key it, so that what it cached is found again.
        stepOptions["cacheKey"] = buildKey(
          params,
          args,
          (cache["namespace"] as string | null) ?? namespace,
          cache["version"] as string | null,
        );
      }
      // Elixir didn't keep what its limit keys were made from, so these can't be
      // made again as the engine would. They still hold between migrated steps.
      const concurrencyKey = hex(step.concurrency_key);
      if (step.concurrency_limit > 0 && concurrencyKey) {
        stepOptions["concurrency"] = { key: concurrencyKey, limit: step.concurrency_limit };
      }
      if (step.group_limit > 0 && step.group_key) {
        stepOptions["group"] = { key: step.group_key, limit: step.group_limit };
      }
      const requires = epoch.tagSet(step.requires_tag_set_id);
      if (hasTags(requires)) stepOptions["requires"] = requires;
      const effective = effectiveRequires(runRequires, requires);
      if (hasTags(effective)) stepOptions["effectiveRequires"] = effective;
      const group = groupOf.get(step.id);
      if (typeof group === "number") stepOptions["groupId"] = group;
      const parent = step.parent_id === null ? undefined : executionsById.get(step.parent_id);
      // Nor what its memo key was made from: all of its arguments, by default.
      const memoKey = step.memo_key === null ? null : buildKey(true, args, namespace);
      this.sql.run(
        `INSERT INTO steps (run_id, number, parent_step, parent_attempt, module, target, type,
           arguments, options, memo_key, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        runId,
        step.number,
        parent ? where(parent).step : null,
        parent ? parent.attempt : null,
        step.module,
        step.target,
        step.type === 1 ? "workflow" : "task",
        JSON.stringify(args),
        JSON.stringify(stepOptions),
        memoKey,
        step.created_at,
      );
    }

    // Why each attempt was made, from the one before it.
    const causes = new Map<number, Cause>();
    for (const execution of executions) {
      if (execution.successor_id === null || execution.kind === null) continue;
      const kind = KINDS[execution.kind]!;
      const cause: Cause | null =
        kind === "suspended" ? "resume" : kind === "recurred" ? "recurrence" : FAILURES.has(kind) ? "retry" : null;
      if (cause) causes.set(execution.successor_id, cause);
    }

    // Executions.
    const handoffs: Handoff[] = [];
    for (const execution of executions) {
      const key = keyOf(execution);
      const stranded = stale && execution.completed_at === null;
      if (stranded) this.collected.stranded++;
      let kind = stranded ? "abandoned" : execution.kind === null ? null : KINDS[execution.kind]!;
      // Only another attempt that takes over from this one is its successor. A
      // handoff names whatever it handed off to separately, even in this step.
      const successor =
        kind !== null &&
        (kind === "suspended" || kind === "recurred" || FAILURES.has(kind)) &&
        execution.successor_id !== null &&
        executionsById.get(execution.successor_id)?.step_id === execution.step_id
          ? executionsById.get(execution.successor_id)!.attempt
          : null;
      // What a handoff handed off to, which may be in another run.
      const target =
        kind && HANDOFFS.has(kind)
          ? execution.successor_id !== null
            ? epoch.executionRef(execution.successor_id)
            : execution.successor_ref_id !== null
              ? epoch.ref(execution.successor_ref_id)
              : null
          : null;
      const result = stranded
        ? (this.payload(epoch, execution) ?? { createdBy: null, type: "abandoned", retry: null })
        : this.result(epoch, execution, kind, successor, target);
      // An execution that recorded a result and was then lost ends as its result
      // says, as the engine ends it: the result is recorded first, and stands.
      // Except that a value with a stream still being produced is a crash.
      if (kind !== null && LOST.has(kind) && (result?.["type"] === "value" || result?.["type"] === "error")) {
        kind =
          result["type"] === "error"
            ? "errored"
            : this.producing(epoch, execution.id)
              ? "crashed"
              : "succeeded";
      }
      if (target) {
        handoffs.push({ key, target: target.executionId, known: () => this.payload(epoch, execution) });
      }
      const cause: Cause =
        causes.get(execution.id) ?? (execution.attempt === 1 ? "first" : "rerun");
      const id = `${externalId}:${key.step}:${key.attempt}`;
      this.sql.run(
        `INSERT INTO executions (run_id, step, attempt, workspace_id, execute_after, session_id,
           assigned_at, result, result_at, completion_kind, completed_at, created_at, successor,
           links, assets, checkpoints, groups, catalog_sequence, published, created_by, cause,
           metrics)
         VALUES (?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        runId,
        key.step,
        key.attempt,
        this.workspaceId(epoch, execution.workspace_id),
        execution.execute_after,
        execution.assigned_at,
        result && JSON.stringify(result),
        result ? (execution.result_at ?? execution.completed_at ?? this.now) : null,
        kind,
        stranded ? this.now : execution.completed_at,
        execution.created_at,
        successor,
        links.has(execution.id) ? JSON.stringify(links.get(execution.id)) : null,
        this.assets(epoch, execution.id),
        this.checkpoints(epoch, execution.id),
        this.groups(epoch, execution.id),
        execution.assigned_catalog ?? execution.catalog_sequence,
        this.published.has(id) ? JSON.stringify(this.published.get(id)) : null,
        principalJson(epoch.principal(execution.created_by)),
        CAUSES.indexOf(cause),
        this.metrics(epoch, execution.id),
      );
      this.dependencies(epoch, key, execution.id);
      if (execution.completed_at === null && !stranded) {
        this.collected.unfinished.push({
          key,
          epoch,
          sessionId: execution.session_id,
          waits:
            causes.get(execution.id) === "resume"
              ? this.waits(epoch, execution.id, this.workspaceId(epoch, execution.workspace_id))
              : [],
        });
      }
    }

    // What a handoff is to is usually in an earlier run, or this one, so most
    // resolve now, and only the rest are held until every run is in.
    this.collected.handoffs.push(...resolveHandoffs(this.sql, handoffs));

    this.inputs(epoch, run.id, runId);
    this.streams(epoch, run.id, runId, executionsById, stepsById);
  }

  // Whether the execution ended with a stream of its own still open: one that
  // was closed because it ended.
  private producing(epoch: Epoch, executionId: number): boolean {
    if (!epoch.db.has("stream_closures")) return false;
    return !!epoch.db.get(
      `SELECT 1 AS found FROM stream_closures c
       JOIN stream_registrations r ON r.stream_id = c.stream_id AND r.execution_id = c.execution_id
       WHERE c.execution_id = ? AND c.reason = 2`,
      executionId,
    );
  }

  // A value or error, as the worker reported it.
  private payload(epoch: Epoch, execution: ExecutionRow): Obj | null {
    if (execution.value_id !== null) {
      return { createdBy: null, type: "value", value: epoch.value(execution.value_id) };
    }
    if (execution.error_id !== null) {
      return {
        createdBy: null,
        type: "error",
        error: epoch.error(execution.error_id),
        retry: null,
        retryable: execution.retryable === null ? null : execution.retryable === 1,
      };
    }
    return null;
  }

  private result(
    epoch: Epoch,
    execution: ExecutionRow,
    kind: string | null,
    successor: number | null,
    target: ExecutionRef | null,
  ): Obj | null {
    const payload = this.payload(epoch, execution);
    if (kind === "suspended" || kind === "recurred") {
      return { type: kind, createdBy: null, successor };
    }
    if (kind && HANDOFFS.has(kind)) {
      // What it resolves to is filled in once everything is across.
      return { type: kind, createdBy: null, execution: target && { ...target }, result: null };
    }
    if (kind === "cancelled") {
      return payload ?? { type: "cancelled", createdBy: epoch.principal(execution.completed_by) };
    }
    if (payload) {
      // A retry is decided as the result is recorded, and shown with it.
      if (payload["type"] === "error" && payload["retryable"] !== false) payload["retry"] = successor;
      return payload;
    }
    const type = kind ? RESULT_TYPES[kind] : undefined;
    return type ? { createdBy: null, type, retry: successor } : null;
  }

  private assets(epoch: Epoch, executionId: number): string | null {
    const rows = epoch.db.all<{ asset_id: number }>(
      "SELECT asset_id FROM execution_assets WHERE execution_id = ? ORDER BY created_at, rowid",
      executionId,
    );
    if (rows.length === 0) return null;
    const assets: Obj = {};
    for (const { asset_id } of rows) {
      const asset = epoch.asset(asset_id);
      assets[asset.externalId] = summarise(asset);
    }
    return JSON.stringify(assets);
  }

  // Each attempt's rows were a whole snapshot, with a null value for a name it
  // reset, so they carry across as they are.
  private checkpoints(epoch: Epoch, executionId: number): string | null {
    if (!epoch.db.has("checkpoints")) return null;
    const rows = epoch.db.all<{ name: string; value_id: number | null }>(
      "SELECT name, value_id FROM checkpoints WHERE execution_id = ? ORDER BY name",
      executionId,
    );
    if (rows.length === 0) return null;
    return JSON.stringify(
      Object.fromEntries(rows.map((r) => [r.name, r.value_id === null ? null : epoch.value(r.value_id)])),
    );
  }

  private groups(epoch: Epoch, executionId: number): string | null {
    const concurrency = epoch.db.column("groups", ["concurrency"], "0");
    const rows = epoch.db.all<{ group_id: number; name: string | null; concurrency: number }>(
      `SELECT group_id, name, ${concurrency} AS concurrency FROM groups WHERE execution_id = ?
       ORDER BY group_id`,
      executionId,
    );
    if (rows.length === 0) return null;
    return JSON.stringify(Object.fromEntries(rows.map((r) => [r.group_id, [r.name, r.concurrency]])));
  }

  private metrics(epoch: Epoch, executionId: number): string | null {
    if (!epoch.db.has("metrics")) return null;
    const rows = epoch.db.all<{
      key: string;
      group: string | null;
      scale: string | null;
      units: string | null;
      progress: number;
      lower: number | null;
      upper: number | null;
      group_units: string | null;
      group_lower: number | null;
      group_upper: number | null;
    }>(`SELECT * FROM metrics WHERE execution_id = ? ORDER BY id`, executionId);
    if (rows.length === 0) return null;
    const metrics: Obj = {};
    for (const r of rows) {
      metrics[r.key] = {
        group: r.group,
        groupUnits: r.group_units,
        groupLower: r.group_lower,
        groupUpper: r.group_upper,
        scale: r.scale,
        units: r.units,
        progress: r.progress === 1,
        lower: r.lower,
        upper: r.upper,
      };
    }
    return JSON.stringify(metrics);
  }

  // What the attempt read: other executions' results, assets, inputs, streams
  // and catalog versions, with what the run topic shows for each.
  private dependencies(epoch: Epoch, key: Key, executionId: number): void {
    const db = epoch.db;
    const record = (dependency: string, detail: Json) =>
      this.sql.run(
        `INSERT INTO execution_dependencies (run_id, step, attempt, dependency, detail)
         VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
        key.runId,
        key.step,
        key.attempt,
        dependency,
        JSON.stringify(detail),
      );
    for (const { dependency_ref_id } of db.all<{ dependency_ref_id: number }>(
      "SELECT dependency_ref_id FROM result_dependencies WHERE execution_id = ? ORDER BY created_at",
      executionId,
    )) {
      const execution = epoch.ref(dependency_ref_id);
      record(execution.executionId, { type: "result", execution: { ...execution } });
    }
    for (const { asset_id } of db.all<{ asset_id: number }>(
      "SELECT asset_id FROM asset_dependencies WHERE execution_id = ? ORDER BY created_at",
      executionId,
    )) {
      const asset = epoch.asset(asset_id);
      record(asset.externalId, { type: "asset", assetId: asset.externalId, asset: summarise(asset) });
    }
    if (db.has("input_dependencies")) {
      for (const input of db.all<{ run: string; number: number; title: string | null }>(
        `SELECT r.external_id AS run, i.number, i.title FROM input_dependencies d
         JOIN inputs i ON i.id = d.input_id JOIN runs r ON r.id = i.run_id
         WHERE d.execution_id = ? ORDER BY d.created_at`,
        executionId,
      )) {
        const inputId = `${input.run}/i${input.number}`;
        record(inputId, { type: "input", inputId, title: input.title });
      }
    }
    if (db.has("stream_dependencies")) {
      for (const stream of db.all<{ run: string; step: number; idx: number; module: string | null; target: string | null }>(
        `SELECT sr.run_external_id AS run, sr.step_number AS step, sr.\`index\` AS idx, sr.module,
           sr.target
         FROM stream_dependencies d JOIN stream_refs sr ON sr.id = d.stream_ref_id
         WHERE d.execution_id = ? ORDER BY d.created_at`,
        executionId,
      )) {
        const streamId = `${stream.run}:${stream.step}_${stream.idx}`;
        const known = stream.module === null ? epoch.target(stream.run, stream.step) : undefined;
        record(streamId, {
          type: "stream",
          streamId,
          module: stream.module ?? known?.module ?? null,
          target: stream.target ?? known?.target ?? null,
        });
      }
    }
    if (db.has("catalog_reads")) {
      for (const v of db.all<{
        id: number;
        path: string;
        number: number;
        workspace_id: number;
        value_id: number;
        execution_ref_id: number | null;
        created_by: number | null;
        created_at: number;
      }>(
        `SELECT v.* FROM catalog_reads r JOIN catalog_versions v ON v.id = r.version_id
         WHERE r.execution_id = ? ORDER BY r.created_at`,
        executionId,
      )) {
        record(`${v.path}@${v.number}`, {
          type: "catalog",
          path: v.path,
          number: v.number,
          version: {
            path: v.path,
            number: v.number,
            sequence: v.id,
            value: epoch.value(v.value_id),
            createdAt: v.created_at,
            workspaceId: epoch.workspace(v.workspace_id),
            publishedBy: v.execution_ref_id === null ? null : epoch.ref(v.execution_ref_id).executionId,
            createdBy: epoch.principal(v.created_by),
          },
        });
      }
      for (const w of db.all<{ path: string; number: number }>(
        "SELECT path, number FROM catalog_waits WHERE execution_id = ? ORDER BY created_at",
        executionId,
      )) {
        record(`${w.path}@${w.number}+`, { type: "catalog", path: w.path, number: w.number, version: null });
      }
    }
  }

  // What a resumed attempt was suspended on, by the ids the engine waits on:
  // executions, inputs, a stream reaching a sequence, and a catalog path moving
  // past a number as the attempt's workspace sees it.
  private waits(epoch: Epoch, executionId: number, workspaceId: number): string[] {
    const db = epoch.db;
    const waits = db
      .all<{ dependency_ref_id: number }>(
        "SELECT dependency_ref_id FROM result_dependencies WHERE execution_id = ?",
        executionId,
      )
      .map((r) => epoch.ref(r.dependency_ref_id).executionId);
    if (db.has("input_dependencies")) {
      for (const input of db.all<{ run: string; number: number }>(
        `SELECT r.external_id AS run, i.number FROM input_dependencies d
         JOIN inputs i ON i.id = d.input_id JOIN runs r ON r.id = i.run_id
         WHERE d.execution_id = ?`,
        executionId,
      )) {
        waits.push(`${input.run}/i${input.number}`);
      }
    }
    if (db.has("stream_dependencies")) {
      for (const s of db.all<{ run: string; step: number; idx: number; sequence: number }>(
        `SELECT sr.run_external_id AS run, sr.step_number AS step, sr.\`index\` AS idx, d.sequence
         FROM stream_dependencies d JOIN stream_refs sr ON sr.id = d.stream_ref_id
         WHERE d.execution_id = ? AND d.sequence IS NOT NULL`,
        executionId,
      )) {
        waits.push(`${s.run}:${s.step}_${s.idx}@${s.sequence}`);
      }
    }
    if (db.has("catalog_waits")) {
      for (const w of db.all<{ path: string; number: number }>(
        "SELECT path, number FROM catalog_waits WHERE execution_id = ?",
        executionId,
      )) {
        waits.push(`${w.path}@${w.number}+${workspaceId}`);
      }
    }
    return waits;
  }

  private inputs(epoch: Epoch, oldRunId: number, runId: number): void {
    const db = epoch.db;
    if (!db.has("inputs")) return;
    for (const input of db.all<{
      id: number;
      number: number;
      workspace_id: number;
      key: string | null;
      prompt_id: number;
      schema_id: number | null;
      title: string | null;
      actions: string | null;
      initial: string | null;
      requires_tag_set_id: number | null;
      created_at: number;
    }>("SELECT * FROM inputs WHERE run_id = ? ORDER BY number", oldRunId)) {
      const template = db.get<{ template: string }>(
        "SELECT template FROM input_prompts WHERE id = ?",
        input.prompt_id,
      )!.template;
      const placeholders: Obj = {};
      for (const p of db.all<{ placeholder: string; value_id: number }>(
        "SELECT placeholder, value_id FROM input_prompt_placeholders WHERE prompt_id = ?",
        input.prompt_id,
      )) {
        placeholders[p.placeholder] = epoch.value(p.value_id);
      }
      const schema =
        input.schema_id === null
          ? null
          : db.get<{ schema: string }>("SELECT schema FROM input_schemas WHERE id = ?", input.schema_id)!.schema;
      const details = {
        template,
        placeholders,
        schema,
        title: input.title,
        actions: input.actions === null ? null : (JSON.parse(input.actions) as Json),
        // Kept encoded, as the worker sent it, where the engine keeps it parsed.
        initial: input.initial === null ? null : (JSON.parse(input.initial) as Json),
        requires: epoch.tagSet(input.requires_tag_set_id),
      };
      const submitters = db
        .all<{ step: number; attempt: number }>(
          `SELECT s.number AS step, e.attempt FROM execution_inputs ei
           JOIN executions e ON e.id = ei.execution_id JOIN steps s ON s.id = e.step_id
           WHERE ei.input_id = ? ORDER BY ei.created_at`,
          input.id,
        )
        .map((s) => [s.step, s.attempt]);
      const dependents = db
        .all<{ run: string; step: number; attempt: number }>(
          `SELECT r.external_id AS run, s.number AS step, e.attempt FROM input_dependencies d
           JOIN executions e ON e.id = d.execution_id JOIN steps s ON s.id = e.step_id
           JOIN runs r ON r.id = s.run_id
           WHERE d.input_id = ? ORDER BY d.created_at`,
          input.id,
        )
        .map((d) => `${d.run}:${d.step}:${d.attempt}`);
      const response = db.get<{ type: number; value: string | null; created_at: number; created_by: number | null }>(
        "SELECT type, value, created_at, created_by FROM input_responses WHERE input_id = ?",
        input.id,
      );
      this.sql.run(
        `INSERT INTO inputs (run_id, number, workspace_id, key, details, submitters, dependents,
           response, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        runId,
        input.number,
        this.workspaceId(epoch, input.workspace_id),
        input.key,
        JSON.stringify(details),
        JSON.stringify(submitters),
        JSON.stringify(dependents),
        response
          ? JSON.stringify(
              response.type === 1
                ? {
                    type: "value",
                    value: response.value === null ? null : (JSON.parse(response.value) as Json),
                    createdAt: response.created_at,
                    createdBy: epoch.principal(response.created_by),
                  }
                : {
                    type: response.type === 2 ? "dismissed" : "cancelled",
                    createdAt: response.created_at,
                    createdBy: epoch.principal(response.created_by),
                  },
            )
          : null,
        input.created_at,
      );
    }
  }

  private streams(
    epoch: Epoch,
    oldRunId: number,
    runId: number,
    executions: Map<number, ExecutionRow>,
    steps: Map<number, StepRow>,
  ): void {
    const db = epoch.db;
    if (!db.has("streams")) return;
    for (const stream of db.all<{
      id: number;
      step_id: number;
      workspace_id: number;
      idx: number;
      position: number;
      created_at: number;
    }>(
      `SELECT st.id, st.step_id, st.workspace_id, st.\`index\` AS idx, st.position, st.created_at
       FROM streams st JOIN steps s ON s.id = st.step_id WHERE s.run_id = ? ORDER BY st.id`,
      oldRunId,
    )) {
      const items = db.all<{ sequence: number; value_id: number; execution_id: number; created_at: number }>(
        "SELECT sequence, value_id, execution_id, created_at FROM stream_items WHERE stream_id = ? ORDER BY sequence",
        stream.id,
      );
      // Where the stream had got to when each attempt took it up: what the
      // attempts before it had produced, as one takes over from the last.
      const attemptOf = (id: number) => executions.get(id)?.attempt ?? 0;
      const registrations = db
        .all<{ execution_id: number; buffer: number | null; timeout_ms: number | null }>(
          "SELECT execution_id, buffer, timeout_ms FROM stream_registrations WHERE stream_id = ? ORDER BY created_at, rowid",
          stream.id,
        )
        .map((r) => {
          const attempt = attemptOf(r.execution_id);
          const head = items.filter((i) => attemptOf(i.execution_id) < attempt).length;
          return [attempt, r.buffer, r.timeout_ms, head];
        });
      const closure = db.get<{ reason: number; error_id: number | null; execution_id: number; created_at: number }>(
        "SELECT reason, error_id, execution_id, created_at FROM stream_closures WHERE stream_id = ?",
        stream.id,
      );
      let reason: string | null = null;
      let error: Obj | null = null;
      if (closure) {
        reason = STREAM_REASONS[closure.reason] ?? null;
        if (closure.error_id !== null) error = epoch.error(closure.error_id);
        if (reason === null) {
          // Closed because the execution ended, which says how.
          const closer = executions.get(closure.execution_id);
          const kind = closer?.kind == null ? "cancelled" : KINDS[closer.kind]!;
          reason = kind === "succeeded" ? "complete" : kind;
          if (kind === "errored" && closer?.error_id != null) error = epoch.error(closer.error_id);
        }
      }
      const step = steps.get(stream.step_id)!;
      this.sql.run(
        `INSERT INTO streams (run_id, step, idx, workspace_id, position, registrations, created_at,
           closed_at, closed_by, reason, error)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        runId,
        step.number,
        stream.idx,
        this.workspaceId(epoch, stream.workspace_id),
        stream.position,
        JSON.stringify(registrations),
        stream.created_at,
        closure?.created_at ?? null,
        closure ? (executions.get(closure.execution_id)?.attempt ?? null) : null,
        reason,
        error && JSON.stringify(error),
      );
      for (const item of items) {
        this.sql.run(
          `INSERT INTO stream_items (run_id, step, idx, sequence, attempt, value, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
          runId,
          step.number,
          stream.idx,
          item.sequence,
          attemptOf(item.execution_id),
          JSON.stringify(epoch.value(item.value_id)),
          item.created_at,
        );
      }
    }
  }
}
