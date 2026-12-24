// The run topics, each a view of a run's model. The run topic is the skeleton:
// the tree from the initial step, with the latest attempt of each step expanded,
// the others summarised, and each group collapsed to its first member plus counts
// of the rest. The execution topic opens what that leaves out for one execution,
// the group topic lists a group's members, and the steps topic is every step's
// structure, for the pages that show a whole run.

import { parsePrincipal } from "./auth.ts";
import { catalogWaitPending, publishedBy } from "./catalog.ts";
import { type AttemptCheckpoints, transition } from "./checkpoints.ts";
import { sessionOrigins } from "./fleet.ts";
import { readInput, runInputs } from "./inputs.ts";
import { outcome } from "./lifecycle.ts";
import {
  type Attempt,
  type Changes,
  Projection,
  RunModel,
  type Selection,
  attemptKey,
  samePins,
  selection,
} from "./runview.ts";
import type { ExecutionRow, StepRow as StepColumns } from "./runrows.ts";
import type { RunOptions, State, StepOptions } from "./state.ts";
import { runStreams } from "./streams.ts";
import type { Json, TopicSource } from "./topics.ts";
import { type Stored, argumentReferences } from "./values.ts";

// As the topics show keys: enough to tell two apart at a glance.
const shortKey = (key: string | null | undefined) => key?.slice(0, 10) ?? null;

// The steps that touches name, for a run's topics.
function touchedSteps(run: string, touched: Set<string>): number[] {
  const numbers: number[] = [];
  for (const key of touched) {
    const [prefix, number] = key.split(":");
    if (prefix === run && number !== undefined) numbers.push(Number(number));
  }
  return numbers;
}

const stepKeys = (model: RunModel, numbers: Iterable<number>) =>
  new Set([...numbers].map((n) => model.stepId(n)));

// Steps a projection shows that may have changed, have come into view, or left it.
function projectionKeys(projection: Projection, changes: Changes): Set<string> {
  const { added, removed } = projection.revisit(changes);
  const numbers = new Set([...changes.dirty].filter((n) => projection.visible.has(n)));
  for (const n of added) numbers.add(n);
  for (const n of removed) numbers.add(n);
  return stepKeys(projection.model, numbers);
}

function stepOf(key: string): number {
  return Number(key.split(":")[1]);
}

export function runSource(state: State, workspace: string, run: string): TopicSource {
  let projection: Projection;
  return {
    root: ["steps"],
    group: run,
    full: () => {
      const model = RunModel.load(state, run, workspace);
      if (!model) return undefined;
      projection = new Projection(model, model.initial);
      const row = model.rows.info();
      const options = JSON.parse(row.options) as RunOptions;
      return {
        createdAt: row.created_at,
        createdBy: (options.createdBy as unknown as Json) ?? null,
        parent: options.parent ?? null,
        requires: options.requires ?? {},
        steps: stepsValue(state, projection),
      };
    },
    affected: (touched) =>
      projectionKeys(projection, projection.model.apply(touchedSteps(run, touched))),
    part: (key) => stepsValue(state, projection, stepOf(key))[key],
  };
}

export function executionSource(
  state: State,
  workspace: string,
  run: string,
  execution: string,
): TopicSource {
  let projection: Projection;
  let selected: Selection;
  return {
    root: ["steps"],
    group: run,
    full: () => {
      const model = RunModel.load(state, run, workspace);
      const found = model && selection(model, execution);
      if (!model || !found) return undefined;
      selected = found;
      projection = new Projection(model, found.root, found.pins);
      const root = found.root === null ? undefined : projection.expanded(found.root);
      return {
        root: root?.id ?? null,
        parent: found.parent,
        steps: stepsValue(state, projection),
      };
    },
    // A change on the pinned path, like a new attempt above the root, can move
    // where the view leaves the default one, and then it's rebuilt.
    affected: (touched) => {
      const { model } = projection;
      const changes = model.apply(touchedSteps(run, touched));
      const path = selected.pins.steps;
      const touches =
        [...changes.attempts].some((n) => path.has(n)) ||
        changes.links.some(
          (link) => path.has(link.step) || path.has(model.attemptAt(link.parent)?.step ?? -1),
        );
      if (touches) {
        const next = selection(model, execution);
        if (
          !next ||
          next.root !== selected.root ||
          !samePins(next.pins, selected.pins) ||
          JSON.stringify(next.parent) !== JSON.stringify(selected.parent)
        ) {
          return "all";
        }
      }
      return projectionKeys(projection, changes);
    },
    part: (key) => stepsValue(state, projection, stepOf(key))[key],
  };
}

export function stepsSource(state: State, workspace: string, run: string): TopicSource {
  let model: RunModel;
  return {
    root: ["steps"],
    group: run,
    full: () => {
      const loaded = RunModel.load(state, run, workspace);
      if (!loaded) return undefined;
      model = loaded;
      const steps: { [key: string]: Json } = {};
      for (const number of model.steps.keys()) {
        const value = structureValue(model, number);
        if (value) steps[model.stepId(number)] = value;
      }
      return { steps };
    },
    affected: (touched) => stepKeys(model, model.apply(touchedSteps(run, touched)).dirty),
    part: (key) => structureValue(model, stepOf(key)),
  };
}

export function groupSource(
  state: State,
  workspace: string,
  run: string,
  execution: string,
  group: string,
): TopicSource {
  let model: RunModel;
  const groupId = Number(group);
  const parent = attemptKey(Number(execution.split(":")[1]), Number(execution.split(":")[2]));
  const isMember = (step: number) => model.groupId(parent, step) === groupId;
  return {
    root: ["members"],
    group: run,
    full: () => {
      if (!/^\d+$/.test(group) || execution.split(":")[0] !== run) return undefined;
      const loaded = RunModel.load(state, run, workspace);
      const opened = loaded?.attemptAt(parent)?.groups[group];
      if (!loaded || !opened) return undefined;
      model = loaded;
      const steps = (model.children.get(parent) ?? [])
        .filter((link) => link.groupId === groupId)
        .map((link) => link.step);
      const args = new Map<number, string>();
      for (const row of model.rows.steps()) {
        if (isMember(row.number)) args.set(row.number, row.arguments);
      }
      const members: { [key: string]: Json } = {};
      for (const step of steps) members[model.stepId(step)] = memberValue(model, step, args.get(step)!);
      return {
        name: opened[0],
        concurrency: opened[1],
        members,
        order: steps.map((step) => model.stepId(step)),
      };
    },
    // A new member or a renamed group changes the order or the name, so it's
    // rebuilt; otherwise a member changes by key.
    affected: (touched) => {
      const changes = model.apply(touchedSteps(run, touched));
      if (
        changes.groups.has(parent) ||
        changes.links.some((link) => link.parent === parent && link.groupId === groupId)
      ) {
        return "all";
      }
      const steps = [...changes.branches, ...changes.attempts].filter(isMember);
      return stepKeys(model, steps);
    },
    part: (key) => {
      const step = stepOf(key);
      if (!isMember(step)) return undefined;
      const [row] = model.rows.steps(step);
      return row && memberValue(model, step, row.arguments);
    },
  };
}

// A member is listed with its latest attempt, which is what selecting it opens,
// and with its arguments, which are how it's labelled.
function memberValue(model: RunModel, number: number, args: string): Json {
  const step = model.steps.get(number)!;
  return {
    stepId: model.stepId(number),
    attempt: model.latest(number)?.attempt ?? null,
    module: step.module,
    target: step.target,
    arguments: JSON.parse(args) as Json,
    status: model.branch.get(number) ?? null,
    createdAt: step.createdAt,
  };
}

const childValue = (model: RunModel, link: { step: number; attempt: number; groupId: number | null }) => ({
  stepId: model.stepId(link.step),
  attempt: link.attempt,
  groupId: link.groupId,
});

// Every attempt of a step summarised, with all its children, and nothing else.
function structureValue(model: RunModel, number: number): Json | undefined {
  const step = model.steps.get(number);
  if (!step || step.attempts.size === 0) return undefined;
  const attempts: { [attempt: string]: Json } = {};
  for (const attempt of step.attempts.values()) {
    attempts[attempt.attempt] = {
      ...attempt.summary,
      children: (model.children.get(attempt.key) ?? []).map((link) => childValue(model, link)),
    };
  }
  return {
    stepNumber: number,
    module: step.module,
    target: step.target,
    type: step.type,
    parentId: step.parentStep === null ? null : `${model.run}:${step.parentStep}:${step.parentAttempt}`,
    createdAt: step.createdAt,
    attempts,
  };
}

// An attempt's dependencies: the arguments it was told to wait for, and whatever
// it's read. Something is only outstanding for an attempt that's being held back,
// and an any-of wait is outstanding until one of them lands, so `waits` having
// anything in it is what matters. What it names may have moved on to a retry.
function dependenciesOf(
  state: State,
  step: StepColumns,
  recorded: Map<string, Stored> | undefined,
  waits: Set<string> | undefined,
): Json {
  const value: { [id: string]: Json } = {};
  const pending = (id: string) => !!waits && (waits.has(id) || !outcome(state, id));
  const { waitFor } = JSON.parse(step.options) as StepOptions;
  const args = JSON.parse(step.arguments) as Stored[];
  for (const reference of argumentReferences(args, waitFor)) {
    const executionId = reference["executionId"] as string;
    const { module, target } = reference;
    value[executionId] = {
      type: "result",
      execution: { executionId, module: module ?? null, target: target ?? null },
      pending: pending(executionId),
    };
  }
  for (const [id, detail] of recorded ?? []) {
    if (detail["type"] === "stream") {
      // Waited on as a sequence of it, which is outstanding until it's there.
      const waiting = !!waits && [...waits].some((w) => w.startsWith(`${id}@`));
      value[id] = { ...detail, pending: waiting };
    } else if (detail["type"] === "catalog") {
      // A version read is never outstanding. A wait is until what it's for lands.
      const waiting = detail["version"] === null && !!waits && catalogWaitPending(id, waits);
      value[id] = { ...detail, pending: waiting };
    } else if (detail["type"] === "input") {
      const status = readInput(state, id)?.response?.type ?? null;
      value[id] = { ...detail, status, pending: pending(id) };
    } else {
      value[id] = { ...detail, pending: pending(id) };
    }
  }
  return value;
}

// The steps a projection shows, or one of them, loaded in a constant number of
// queries: a large run can't afford a query per step. Only the expanded attempt
// of each has its detail read.
function stepsValue(state: State, projection: Projection, number?: number): { [key: string]: Json } {
  const { model } = projection;
  const { rows, run } = model;
  const values: { [key: string]: Json } = {};
  if (number !== undefined && !projection.visible.has(number)) return values;
  const one = number !== undefined;

  const expanded = new Map<number, Attempt>();
  for (const n of one ? [number] : projection.visible) {
    const attempt = projection.expanded(n);
    if (attempt) expanded.set(n, attempt);
  }
  const isExpanded = (step: number, attempt: number) => expanded.get(step)?.attempt === attempt;

  // Every attempt, shown or not, since what an attempt was handed can come from
  // one in a workspace this view doesn't show.
  const checkpointed = new Map<number, AttemptCheckpoints[]>();
  const details = new Map<number, ExecutionRow>();
  for (const row of rows.executions(number)) {
    if (!expanded.has(row.step)) continue;
    if (!checkpointed.has(row.step)) checkpointed.set(row.step, []);
    checkpointed.get(row.step)!.push({
      attempt: row.attempt,
      workspaceId: row.workspace_id,
      checkpoints: row.checkpoints,
    });
    if (isExpanded(row.step, row.attempt)) details.set(row.step, row);
  }
  // Where each ran. (A bundle keeps the session by the number it had here.)
  const origins = sessionOrigins(
    state,
    [...details.values()].flatMap((row) => (row.session_id == null ? [] : [row.session_id])),
  );

  const recorded = new Map<number, Map<string, Stored>>();
  for (const row of rows.dependencies(number)) {
    if (!isExpanded(row.step, row.attempt)) continue;
    if (!recorded.has(row.step)) recorded.set(row.step, new Map());
    recorded.get(row.step)!.set(row.dependency, JSON.parse(row.detail) as Stored);
  }

  const waits = new Map<number, Set<string>>();
  for (const row of rows.waits(number)) {
    if (!isExpanded(row.step, row.attempt)) continue;
    if (!waits.has(row.step)) waits.set(row.step, new Set());
    waits.get(row.step)!.add(row.dependency);
  }

  const streams = runStreams(rows, model.shown, number);

  // What each attempt asked, and whether it's been answered.
  const asked = new Map<number, { [id: string]: Json }>();
  for (const input of runInputs(rows)) {
    for (const [step, attempt] of input.submitters) {
      if (!isExpanded(step, attempt)) continue;
      if (!asked.has(step)) asked.set(step, {});
      asked.get(step)![input.id] = {
        title: input.details.title,
        status: input.response?.type ?? null,
      };
    }
  }

  for (const step of rows.steps(number)) {
    const attempt = expanded.get(step.number);
    const row = details.get(step.number);
    if (!attempt || !row) continue;
    const options = JSON.parse(step.options) as StepOptions;
    const attempts: { [attempt: string]: Json } = {};
    for (const a of model.steps.get(step.number)!.attempts.values()) attempts[a.attempt] = a.summary;
    const groups: { [id: string]: Json } = {};
    for (const [id, [name, concurrency]] of Object.entries(attempt.groups)) {
      groups[id] = { name, concurrency, members: model.members(attempt.key, Number(id)) };
    }
    const execution = {
      ...attempt.summary,
      assets: row.assets ? (JSON.parse(row.assets) as Json) : {},
      checkpoints: transition(checkpointed.get(step.number) ?? [], state.chain(row.workspace_id), {
        attempt: row.attempt,
        workspaceId: row.workspace_id,
        checkpoints: row.checkpoints,
      }),
      children: projection.shownChildren(attempt).map((link) => childValue(model, link)),
      createdBy: parsePrincipal(row.created_by),
      dependencies: dependenciesOf(
        state,
        step,
        recorded.get(step.number),
        row.completed_at === null ? waits.get(step.number) : undefined,
      ),
      groups,
      inputs: asked.get(step.number) ?? {},
      metrics: row.metrics ? (JSON.parse(row.metrics) as Json) : {},
      published: publishedBy(state, row.published),
      result: row.result ? (JSON.parse(row.result) as Json) : null,
      resultAt: row.result_at,
      // The session it was given to, and the pool's worker that was, if it
      // was one. Null until it's given to one.
      session: (row.session_id != null && origins.get(row.session_id)) || null,
    };
    values[model.stepId(step.number)] = {
      arguments: JSON.parse(step.arguments) as Json,
      attempts,
      cacheConfig: (options.cache as unknown as Json) ?? null,
      cacheKey: shortKey(options.cacheKey),
      concurrency: options.concurrency
        ? { limit: options.concurrency.limit, key: shortKey(options.concurrency.key) }
        : null,
      createdAt: step.created_at,
      executions: { [attempt.attempt]: execution },
      group: options.group ? { limit: options.group.limit, key: options.group.key } : null,
      memoKey: shortKey(step.memo_key),
      module: step.module,
      parentId:
        step.parent_step === null ? null : `${run}:${step.parent_step}:${step.parent_attempt}`,
      recurrent: options.recurrent === true,
      requires: options.requires ?? {},
      retries: (options.retries as unknown as Json) ?? null,
      stepNumber: step.number,
      streams: streams.get(step.number) ?? {},
      target: step.target,
      timeoutMs: options.timeoutMs ?? 0,
      type: step.type,
    };
  }
  return values;
}
