// What the run topics read of a run: from SQL while it's hot, and from its
// bundle once it's in cold storage. The two give the same rows in the same
// order, so a topic built from either is the same. An archived run can't
// change, so its rows are only ever read whole, never followed.

import { type Bundle, loadedBundle } from "./cold.ts";
import type { SqlRow } from "./host.ts";
import type { State } from "./state.ts";
import { parseExecutionId } from "./values.ts";

export interface ModelStepRow {
  number: number;
  module: string;
  target: string;
  type: string;
  parent_step: number | null;
  parent_attempt: number | null;
  group_id: number | null;
  created_at: number;
}

export interface ModelAttemptRow {
  step: number;
  attempt: number;
  workspace: string;
  created_at: number;
  execute_after: number | null;
  assigned_at: number | null;
  completion_kind: string | null;
  completed_at: number | null;
  successor: number | null;
  links: string | null;
  groups: string | null;
  handoff: string | null;
}

export interface ExecutionRow {
  step: number;
  attempt: number;
  workspace_id: number;
  checkpoints: string | null;
  result: string | null;
  result_at: number | null;
  completed_at: number | null;
  successor: number | null;
  assets: string | null;
  // Absent in bundles archived before metrics were kept.
  metrics?: string | null;
  published: string | null;
  created_by: string | null;
  // The session it was given to, once it has been.
  session_id: number | null;
}

export interface StepRow {
  number: number;
  module: string;
  target: string;
  type: string;
  arguments: string;
  options: string;
  parent_step: number | null;
  parent_attempt: number | null;
  memo_key: string | null;
  created_at: number;
}

export interface StreamRow {
  run_id: number;
  step: number;
  idx: number;
  workspace_id: number;
  position: number;
  registrations: string;
  created_at: number;
  closed_at: number | null;
  closed_by: number | null;
  reason: string | null;
  error: string | null;
}

export interface InputRow {
  run_id: number;
  run: string;
  number: number;
  workspace_id: number;
  key: string | null;
  details: string;
  submitters: string;
  dependents: string;
  response: string | null;
  created_at: number;
}

export interface ItemRow {
  sequence: number;
  value: string;
  attempt: number;
  created_at: number;
}

type Shown<T> = T & { workspace: string };

export interface RunRows {
  readonly runId: number;
  readonly run: string;
  // Whether these come from a bundle, and so can only be read.
  readonly cold: boolean;
  info(): { options: string; created_at: number };
  // The workspace its first execution ran in.
  origin(): string | undefined;
  modelSteps(number?: number): ModelStepRow[];
  modelAttempts(step?: number): ModelAttemptRow[];
  executions(step?: number): ExecutionRow[];
  dependencies(step?: number): { step: number; attempt: number; dependency: string; detail: string }[];
  waits(step?: number): { step: number; attempt: number; dependency: string }[];
  steps(number?: number): StepRow[];
  streams(step?: number): Shown<StreamRow>[];
  stream(step: number, idx: number): Shown<StreamRow> | undefined;
  // The latest items, most recent first.
  items(step: number, idx: number, limit: number): ItemRow[];
  inputs(): InputRow[];
  input(number: number): InputRow | undefined;
}

// The run's rows, wherever they are. Undefined for a run that doesn't exist, or
// one that's archived without its bundle loaded.
export function runRows(state: State, run: string): RunRows | undefined {
  const row = state.sql.get<{ id: number; archived: string | null }>(
    "SELECT id, archived FROM runs WHERE external_id = ?",
    run,
  );
  if (!row) return undefined;
  if (row.archived === null) return new HotRows(state, row.id, run);
  const bundle = loadedBundle(state, run, row.archived);
  return bundle && new ColdRows(state, row.id, run, bundle);
}

// A step's target, whether it's hot or in a loaded bundle.
export function stepTarget(
  state: State,
  run: string,
  step: number,
): { module: string; target: string } | undefined {
  const row = state.sql.get<{ module: string; target: string }>(
    `SELECT s.module, s.target FROM steps s JOIN runs r ON r.id = s.run_id
     WHERE r.external_id = ? AND s.number = ?`,
    run,
    step,
  );
  if (row) return row;
  const [cold] = runRows(state, run)?.steps(step) ?? [];
  return cold && { module: cold.module, target: cold.target };
}

// How an execution of an archived run ended, read from its loaded bundle.
// Undefined for one that isn't archived, or whose bundle isn't loaded.
export function archivedExecution(
  state: State,
  id: string,
): { result: string | null; successor: number | null } | undefined {
  const { run, step, attempt } = parseExecutionId(id);
  const rows = runRows(state, run);
  if (!rows?.cold) return undefined;
  return rows.executions(step).find((row) => row.attempt === attempt);
}

const STEP_COLUMNS = `number, module, target, type, parent_step, parent_attempt, created_at,
  json_extract(options, '$.groupId') AS group_id`;

const ATTEMPT_COLUMNS = `e.step, e.attempt, w.external_id AS workspace, e.created_at,
  e.execute_after, e.assigned_at, e.completion_kind, e.completed_at, e.successor, e.links,
  e.groups, json_extract(e.result, '$.execution.executionId') AS handoff`;

class HotRows implements RunRows {
  readonly cold = false;

  constructor(
    private readonly state: State,
    readonly runId: number,
    readonly run: string,
  ) {}

  private scoped<T>(query: string, column: string, value: number | undefined, order: string): T[] {
    const one = value !== undefined;
    return this.state.sql.all<T>(
      `${query} ${one ? `AND ${column} = ?` : ""} ORDER BY ${order}`,
      ...(one ? [this.runId, value] : [this.runId]),
    );
  }

  info() {
    return this.state.sql.get<{ options: string; created_at: number }>(
      "SELECT options, created_at FROM runs WHERE id = ?",
      this.runId,
    )!;
  }

  origin() {
    return this.state.sql.get<{ external_id: string }>(
      `SELECT w.external_id FROM executions e
       JOIN workspaces w ON w.id = e.workspace_id
       WHERE e.run_id = ? AND e.step = 1 AND e.attempt = 1`,
      this.runId,
    )?.external_id;
  }

  modelSteps(number?: number) {
    return this.scoped<ModelStepRow>(
      `SELECT ${STEP_COLUMNS} FROM steps WHERE run_id = ?`,
      "number",
      number,
      "number",
    );
  }

  modelAttempts(step?: number) {
    return this.scoped<ModelAttemptRow>(
      `SELECT ${ATTEMPT_COLUMNS} FROM executions e
       JOIN workspaces w ON w.id = e.workspace_id
       WHERE e.run_id = ?`,
      "e.step",
      step,
      "e.step, e.attempt",
    );
  }

  executions(step?: number) {
    return this.scoped<ExecutionRow>(
      `SELECT step, attempt, workspace_id, checkpoints, result, result_at, completed_at,
         successor, assets, metrics, published, created_by, session_id
       FROM executions WHERE run_id = ?`,
      "step",
      step,
      "step, attempt",
    );
  }

  dependencies(step?: number) {
    return this.scoped<{ step: number; attempt: number; dependency: string; detail: string }>(
      "SELECT step, attempt, dependency, detail FROM execution_dependencies WHERE run_id = ?",
      "step",
      step,
      "step, attempt, dependency",
    );
  }

  waits(step?: number) {
    return this.scoped<{ step: number; attempt: number; dependency: string }>(
      "SELECT step, attempt, dependency FROM execution_waits WHERE run_id = ?",
      "step",
      step,
      "step, attempt, dependency",
    );
  }

  steps(number?: number) {
    return this.scoped<StepRow>(
      `SELECT number, module, target, type, arguments, options, parent_step, parent_attempt,
         memo_key, created_at
       FROM steps WHERE run_id = ?`,
      "number",
      number,
      "number",
    );
  }

  streams(step?: number) {
    return this.scoped<Shown<StreamRow>>(
      `SELECT s.*, w.external_id AS workspace FROM streams s
       JOIN workspaces w ON w.id = s.workspace_id
       WHERE s.run_id = ?`,
      "s.step",
      step,
      "s.step, s.idx",
    );
  }

  stream(step: number, idx: number) {
    return this.state.sql.get<Shown<StreamRow>>(
      `SELECT s.*, w.external_id AS workspace FROM streams s
       JOIN workspaces w ON w.id = s.workspace_id
       WHERE s.run_id = ? AND s.step = ? AND s.idx = ?`,
      this.runId,
      step,
      idx,
    );
  }

  items(step: number, idx: number, limit: number) {
    return this.state.sql.all<ItemRow>(
      `SELECT sequence, value, attempt, created_at FROM stream_items
       WHERE run_id = ? AND step = ? AND idx = ? ORDER BY sequence DESC LIMIT ?`,
      this.runId,
      step,
      idx,
      limit,
    );
  }

  inputs() {
    return this.state.sql.all<InputRow>(
      `SELECT i.*, r.external_id AS run FROM inputs i JOIN runs r ON r.id = i.run_id
       WHERE i.run_id = ? ORDER BY i.number`,
      this.runId,
    );
  }

  input(number: number) {
    return this.state.sql.get<InputRow>(
      `SELECT i.*, r.external_id AS run FROM inputs i JOIN runs r ON r.id = i.run_id
       WHERE i.run_id = ? AND i.number = ?`,
      this.runId,
      number,
    );
  }
}

// Bundle rows are in primary key order, as the queries above ask for.
class ColdRows implements RunRows {
  readonly cold = true;
  private readonly workspaces = new Map<number, string>();

  constructor(
    private readonly state: State,
    readonly runId: number,
    readonly run: string,
    private readonly bundle: Bundle,
  ) {}

  private workspace(id: number): string {
    let external = this.workspaces.get(id);
    if (external === undefined) {
      external = this.state.sql.get<{ external_id: string }>(
        "SELECT external_id FROM workspaces WHERE id = ?",
        id,
      )!.external_id;
      this.workspaces.set(id, external);
    }
    return external;
  }

  private rows<T>(table: string, column?: string, value?: number): T[] {
    const rows = this.bundle.rows(table, this.runId);
    const matching = value === undefined ? rows : rows.filter((r) => r[column!] === value);
    return matching as unknown as T[];
  }

  info() {
    return this.state.sql.get<{ options: string; created_at: number }>(
      "SELECT options, created_at FROM runs WHERE id = ?",
      this.runId,
    )!;
  }

  origin() {
    const first = this.rows<SqlRow>("executions", "step", 1).find((r) => r["attempt"] === 1);
    return first && this.workspace(first["workspace_id"] as number);
  }

  modelSteps(number?: number) {
    return this.rows<SqlRow>("steps", "number", number).map((r) => ({
      number: r["number"] as number,
      module: r["module"] as string,
      target: r["target"] as string,
      type: r["type"] as string,
      parent_step: r["parent_step"] as number | null,
      parent_attempt: r["parent_attempt"] as number | null,
      created_at: r["created_at"] as number,
      group_id: (JSON.parse(r["options"] as string) as { groupId?: number }).groupId ?? null,
    }));
  }

  modelAttempts(step?: number) {
    return this.rows<SqlRow>("executions", "step", step).map((r) => {
      const result = r["result"] === null ? null : (JSON.parse(r["result"] as string) as {
        execution?: { executionId?: string };
      });
      return {
        step: r["step"] as number,
        attempt: r["attempt"] as number,
        workspace: this.workspace(r["workspace_id"] as number),
        created_at: r["created_at"] as number,
        execute_after: r["execute_after"] as number | null,
        assigned_at: r["assigned_at"] as number | null,
        completion_kind: r["completion_kind"] as string | null,
        completed_at: r["completed_at"] as number | null,
        successor: r["successor"] as number | null,
        links: r["links"] as string | null,
        groups: r["groups"] as string | null,
        handoff: result?.execution?.executionId ?? null,
      };
    });
  }

  executions(step?: number) {
    return this.rows<ExecutionRow>("executions", "step", step);
  }

  dependencies(step?: number) {
    return this.rows<{ step: number; attempt: number; dependency: string; detail: string }>(
      "execution_dependencies",
      "step",
      step,
    );
  }

  waits(step?: number) {
    return this.rows<{ step: number; attempt: number; dependency: string }>(
      "execution_waits",
      "step",
      step,
    );
  }

  steps(number?: number) {
    return this.rows<StepRow>("steps", "number", number);
  }

  streams(step?: number) {
    return this.rows<StreamRow>("streams", "step", step).map((r) => ({
      ...r,
      workspace: this.workspace(r.workspace_id),
    }));
  }

  stream(step: number, idx: number) {
    return this.streams(step).find((r) => r.idx === idx);
  }

  items(step: number, idx: number, limit: number) {
    return this.rows<ItemRow & { step: number; idx: number }>("stream_items", "step", step)
      .filter((r) => r.idx === idx)
      .slice(-limit)
      .reverse();
  }

  inputs() {
    return this.rows<InputRow>("inputs").map((r) => ({ ...r, run: this.run }));
  }

  input(number: number) {
    return this.inputs().find((r) => r.number === number);
  }
}
