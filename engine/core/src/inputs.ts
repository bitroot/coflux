// Inputs: questions a run asks a person. An execution waits on one as it would on
// another execution, through the same gates and parked calls, so an answer that
// comes after hibernation still finds whoever was waiting.

import { rehydrate } from "./cold.ts";
import { checkSchema, validate, validatePartial } from "./jsonschema.ts";
import { type Key, executionKey, recordDependency, resolved } from "./lifecycle.ts";
import { type InputRow as Row, type RunRows, runRows } from "./runrows.ts";
import type { State, Tags } from "./state.ts";
import { liveWorkspaceId } from "./workspaces.ts";
import type { Json } from "./topics.ts";
import { type Stored, parseExecutionId } from "./values.ts";

const actor = (state: State) => state.actor as unknown as Json;

interface Details {
  [key: string]: Json;
  template: string;
  placeholders: { [name: string]: Json };
  schema: string | null;
  title: string | null;
  actions: Json;
  initial: Json;
  requires: Tags;
}

export interface Response {
  [key: string]: Json;
  type: "value" | "dismissed" | "cancelled";
  createdAt: number;
}

export interface Input {
  runId: number;
  run: string;
  number: number;
  id: string;
  workspaceId: number;
  key: string | null;
  details: Details;
  submitters: [number, number][];
  dependents: string[];
  response: Response | null;
  createdAt: number;
  // Read from an archived run's bundle, so not to be changed.
  cold: boolean;
}

// `<run>/i<number>`. Execution ids are `<run>:<step>:<attempt>`, so the two can't
// be mistaken for each other where either may appear, as in `execution_waits`.
export const inputId = (run: string, number: number) => `${run}/i${number}`;

export function isInputId(id: string): boolean {
  return parseInputId(id) !== null;
}

function parseInputId(id: string): { run: string; number: number } | null {
  const index = id.indexOf("/i");
  if (index < 0) return null;
  const number = id.slice(index + 2);
  if (!/^\d+$/.test(number)) return null;
  return { run: id.slice(0, index), number: Number(number) };
}

function fromRow(row: Row, cold = false): Input {
  return {
    runId: row.run_id,
    run: row.run,
    number: row.number,
    id: inputId(row.run, row.number),
    workspaceId: row.workspace_id,
    key: row.key,
    details: JSON.parse(row.details) as Details,
    submitters: JSON.parse(row.submitters) as [number, number][],
    dependents: JSON.parse(row.dependents) as string[],
    response: row.response ? (JSON.parse(row.response) as Response) : null,
    createdAt: row.created_at,
    cold,
  };
}

export function findInput(state: State, id: string): Input | undefined {
  const parsed = parseInputId(id);
  if (!parsed) return undefined;
  const row = state.sql.get<Row>(
    `SELECT i.*, r.external_id AS run FROM inputs i JOIN runs r ON r.id = i.run_id
     WHERE r.external_id = ? AND i.number = ?`,
    parsed.run,
    parsed.number,
  );
  return row && fromRow(row);
}

// An input to show, which may be in cold storage, if its bundle is loaded. Only
// for reading: anything that changes one finds it with `findInput`, once its
// run has been brought back.
export function readInput(state: State, id: string): Input | undefined {
  const parsed = parseInputId(id);
  const rows = parsed ? runRows(state, parsed.run) : undefined;
  const row = parsed && rows?.input(parsed.number);
  return row ? fromRow(row, rows!.cold) : undefined;
}

// An input to wait on. One that's archived and answered is read from its
// bundle; one that's archived and still open brings its run back, as an
// answer will change it, and so will recording who's waiting.
export function openInput(state: State, id: string): Input | undefined {
  const input = readInput(state, id);
  if (!input?.cold || input.response) return input;
  rehydrate(state, input.run);
  return findInput(state, id);
}

// The run's inputs, for its topic.
export function runInputs(rows: RunRows): Input[] {
  return rows.inputs().map((row) => fromRow(row, rows.cold));
}

export interface InputRequest {
  template: string;
  placeholders: { [name: string]: Json };
  schema: string | null;
  key: string | null;
  title: string | null;
  actions: Json;
  initial: Json;
  requires: Tags;
}

// Asks a question, or joins the one already asked under the same key in this
// run. A key asked again has to be the same question.
export function submitInput(
  state: State,
  from: Key,
  workspaceId: number,
  request: InputRequest,
): { id: string } | { error: string } {
  let schema: Json = null;
  if (request.schema !== null) {
    try {
      schema = JSON.parse(request.schema) as Json;
    } catch {
      return { error: "invalid_schema: invalid JSON" };
    }
    const problem = checkSchema(schema);
    if (problem) return { error: `invalid_schema: ${problem}` };
  }
  if (request.initial !== null) {
    if (request.schema === null) {
      return { error: "invalid_initial: initial value requires a schema" };
    }
    const problem = validatePartial(request.initial, schema);
    if (problem) return { error: `invalid_initial: ${problem}` };
  }

  const details: Details = {
    template: request.template,
    placeholders: request.placeholders,
    schema: request.schema,
    title: request.title,
    actions: request.actions,
    initial: request.initial,
    requires: request.requires,
  };
  const submitter: [number, number] = [from.step, from.attempt];

  if (request.key !== null) {
    // One asked here, whatever's come of it, or one that's been answered in a
    // workspace this inherits from: an answer is inherited, as a result is, but
    // a question that's still open there is that workspace's to answer.
    const chain = state.chain(workspaceId);
    const row = state.sql.get<Row>(
      `SELECT i.*, r.external_id AS run FROM inputs i JOIN runs r ON r.id = i.run_id
       WHERE i.run_id = ? AND i.key = ?
         AND (i.workspace_id = ? OR (i.response IS NOT NULL
           AND i.workspace_id IN (${chain.map(() => "?").join(", ")})))
       ORDER BY i.created_at DESC, i.number DESC LIMIT 1`,
      from.runId,
      request.key,
      workspaceId,
      ...chain,
    );
    if (row) {
      const existing = fromRow(row);
      const question = (d: Details) =>
        JSON.stringify([d.template, d.placeholders, d.schema, d.requires]);
      if (question(existing.details) !== question(details)) return { error: "input_mismatch" };
      if (!existing.submitters.some(([s, a]) => s === from.step && a === from.attempt)) {
        state.sql.run(
          "UPDATE inputs SET submitters = ? WHERE run_id = ? AND number = ?",
          JSON.stringify([...existing.submitters, submitter]),
          existing.runId,
          existing.number,
        );
        state.touchStep(from.run, from.step);
      }
      return { id: existing.id };
    }
  }

  const { number } = state.sql.get<{ number: number }>(
    "SELECT COALESCE(MAX(number), 0) + 1 AS number FROM inputs WHERE run_id = ?",
    from.runId,
  )!;
  state.sql.run(
    `INSERT INTO inputs (run_id, number, workspace_id, key, details, submitters, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?)`,
    from.runId,
    number,
    workspaceId,
    request.key,
    JSON.stringify(details),
    JSON.stringify([submitter]),
    state.now(),
  );
  state.touchStep(from.run, from.step);
  // It's listed from now, though nothing's waiting on it yet.
  touchWorkspace(state, workspaceId);
  return { id: inputId(from.run, number) };
}

function touchWorkspace(state: State, workspaceId: number): void {
  const workspace = state.workspaces.get(workspaceId);
  if (workspace) state.topics.touch(`workspaces/${workspace.externalId}/inputs`);
}

// What `select` reports for an input. Null while it's unanswered.
export function inputOutcome(state: State, id: string): Stored | null {
  const input = readInput(state, id);
  if (!input) return { status: "not_found" };
  const { response } = input;
  if (!response) return null;
  if (response.type === "value") {
    return { status: "ok", value: ["raw", response["value"] ?? null, []] };
  }
  return { status: response.type };
}

// An execution is waiting on the input, or has read it. Recorded once, and it
// keeps the input active for as long as the execution is unfinished.
export function recordInputDependency(state: State, key: Key, input: Input): void {
  recordDependency(state, key, input.id, {
    type: "input",
    inputId: input.id,
    title: input.details.title,
  });
  // Already answered, and archived: nothing will change it for anyone to see.
  if (input.cold) return;
  const execution = `${key.run}:${key.step}:${key.attempt}`;
  if (input.dependents.includes(execution)) return;
  input.dependents.push(execution);
  state.sql.run(
    "UPDATE inputs SET dependents = ? WHERE run_id = ? AND number = ?",
    JSON.stringify(input.dependents),
    input.runId,
    input.number,
  );
  touchInput(state, input);
}

export type RespondResult = "ok" | "not_found" | "already_responded" | { invalid: string };

export function respondInput(state: State, id: string, value: Json): RespondResult {
  const input = findInput(state, id);
  if (!input) return "not_found";
  if (input.response) return "already_responded";
  if (input.details.schema !== null) {
    const problem = validate(value, JSON.parse(input.details.schema) as Json);
    if (problem) return { invalid: problem };
  }
  answer(state, input, { type: "value", value, createdAt: state.now(), createdBy: actor(state) });
  return "ok";
}

// Dismissing or cancelling an input answers it with that, so that whatever was
// waiting on it carries on.
export function closeInput(
  state: State,
  id: string,
  type: "dismissed" | "cancelled",
): "ok" | "not_found" | "already_responded" {
  const input = findInput(state, id);
  if (!input) return "not_found";
  if (input.response) return "already_responded";
  answer(state, input, { type, createdAt: state.now(), createdBy: actor(state) });
  return "ok";
}

function answer(state: State, input: Input, response: Response): void {
  state.sql.run(
    "UPDATE inputs SET response = ? WHERE run_id = ? AND number = ?",
    JSON.stringify(response),
    input.runId,
    input.number,
  );
  input.response = response;
  touchInput(state, input);
  resolved(state, input.id);
}

// Everything that shows the input: its own topic, its workspace's list, and the
// steps that asked it or waited on it.
function touchInput(state: State, input: Input): void {
  state.topics.touch(`inputs/${input.id}`);
  touchWorkspace(state, input.workspaceId);
  for (const [step] of input.submitters) state.touchStep(input.run, step);
  for (const dependent of input.dependents) {
    const { run, step } = parseExecutionId(dependent);
    state.touchStep(run, step);
  }
}

// An execution has finished, so the inputs it depended on may have stopped being
// active.
export function touchDependedInputs(state: State, key: Key): void {
  for (const { dependency } of state.sql.all<{ dependency: string }>(
    `SELECT dependency FROM execution_dependencies
     WHERE run_id = ? AND step = ? AND attempt = ? AND json_extract(detail, '$.type') = 'input'`,
    key.runId,
    key.step,
    key.attempt,
  )) {
    const input = findInput(state, dependency);
    if (input && !input.response) touchInput(state, input);
  }
}

// Whether anything unfinished is waiting on it. Dependents carry over to a
// suspended execution's successor, so a suspension doesn't interrupt this.
function active(state: State, input: Input): boolean {
  if (input.response) return false;
  return input.dependents.some((id) => {
    const key = executionKey(state, id);
    const row =
      key &&
      state.sql.get<{ completed_at: number | null }>(
        "SELECT completed_at FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
        key.runId,
        key.step,
        key.attempt,
      );
    return !!row && row.completed_at === null;
  });
}

export function responseValue(response: Response | null): Json {
  if (!response) return null;
  const value: Stored = { type: response.type, createdAt: response.createdAt };
  if (response["value"] !== undefined && response["value"] !== null) {
    value["value"] = response["value"];
  }
  if (response["createdBy"]) value["createdBy"] = response["createdBy"];
  return value;
}

// What the API and the input's topic show of it.
export function inputValue(state: State, id: string, withActive: boolean): Json | undefined {
  const input = readInput(state, id);
  if (!input) return undefined;
  const { details } = input;
  const value: Stored = {
    key: input.key,
    template: details.template,
    placeholders: details.placeholders,
    schema: details.schema,
    initial: details.initial,
    title: details.title,
    actions: details.actions,
    requires: details.requires,
    createdAt: input.createdAt,
    response: responseValue(input.response),
  };
  if (withActive) value["active"] = active(state, input);
  return value;
}

// How many inputs a workspace lists besides those that are being waited on.
const MAX_RECENT_INPUTS = 50;

// When an input was last of interest: when it was answered, or else asked.
const settledAt = (input: Input) => input.response?.createdAt ?? input.createdAt;

// The inputs asked in a workspace: every unanswered one that something
// unfinished is waiting on, which are the ones to be answered, and then the
// most recent of the rest. Those are the answered ones (without their values,
// which the input's own topic has), by when they were answered, and the
// unanswered ones that nothing's waiting on: not yet, or not any more, as
// what asked has ended without an answer. An input is its own workspace's,
// wherever what's waiting on it is running.
//
// The waited-on ones are found from the unfinished executions, so they follow
// active work, and the rest from the workspace's own, a bounded number at a
// time, so the cost of neither grows with history.
export function workspaceInputs(state: State, workspace: string): Json | undefined {
  const id = liveWorkspaceId(state, workspace);
  if (id === undefined) return undefined;
  const value: { [id: string]: Json } = {};
  const put = (input: Input, active: boolean) => {
    const { response } = input;
    value[input.id] = {
      runId: input.run,
      createdAt: input.createdAt,
      title: input.details.title,
      requires: input.details.requires,
      active,
      response: response && {
        type: response.type,
        createdAt: response.createdAt,
        createdBy: response["createdBy"] ?? null,
      },
    };
  };
  for (const { dependency } of state.sql.all<{ dependency: string }>(
    `SELECT DISTINCT d.dependency FROM executions e
     JOIN execution_dependencies d
       ON d.run_id = e.run_id AND d.step = e.step AND d.attempt = e.attempt
     WHERE e.completed_at IS NULL AND json_extract(d.detail, '$.type') = 'input'`,
  )) {
    const input = findInput(state, dependency);
    if (!input || input.response || input.workspaceId !== id) continue;
    put(input, true);
  }
  const waited = Object.keys(value).length;
  const select = `SELECT i.*, r.external_id AS run FROM inputs i JOIN runs r ON r.id = i.run_id`;
  const answered = state.sql.all<Row>(
    `${select} WHERE i.workspace_id = ? AND i.response IS NOT NULL
     ORDER BY json_extract(i.response, '$.createdAt') DESC LIMIT ?`,
    id,
    MAX_RECENT_INPUTS,
  );
  // As many again as are waited on, since those are among them.
  const unanswered = state.sql.all<Row>(
    `${select} WHERE i.workspace_id = ? AND i.response IS NULL
     ORDER BY i.created_at DESC LIMIT ?`,
    id,
    MAX_RECENT_INPUTS + waited,
  );
  const rest = [...answered, ...unanswered]
    .map((row) => fromRow(row))
    .filter((input) => !Object.hasOwn(value, input.id))
    .sort((a, b) => settledAt(b) - settledAt(a) || b.number - a.number)
    .slice(0, MAX_RECENT_INPUTS);
  for (const input of rest) put(input, false);
  return value;
}
