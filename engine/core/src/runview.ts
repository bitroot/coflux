// A run's structure, held for its topics: steps, their attempts and status, the
// links from attempts to the steps they submitted or memo-hit, and groups. It's
// what deciding what a view shows takes, and rolling statuses up a branch, but
// none of the detail, which is read from SQL for only what's shown. It's built
// whole when a topic starts, and then kept up to date a step at a time from what's
// touched, so that an event costs the depth of the tree rather than the size of
// the run. Losing it loses nothing: a topic without one builds it again.

import type { State } from "./state.ts";
import type { Json } from "./topics.ts";

// What a branch can be, as the topics count them.
export const BRANCH_STATUSES = [
  "assigning",
  "running",
  "completed",
  "errored",
  "aborted",
  "suspended",
] as const;

// Anything still going wins, then anything that went wrong; otherwise it's done.
const BRANCH_PRIORITY = ["running", "assigning", "errored", "aborted", "suspended"];

const COMPLETION_STATUS: Record<string, string> = {
  succeeded: "completed",
  recurred: "completed",
  stream_errored: "completed",
  stream_timeout: "completed",
  errored: "errored",
  abandoned: "aborted",
  cancelled: "aborted",
  crashed: "aborted",
  timeout: "aborted",
  suspended: "suspended",
  deferred: "deferred",
  cached: "deferred",
  spawned: "deferred",
};

export interface Link {
  step: number;
  attempt: number;
  groupId: number | null;
}

export interface Attempt {
  step: number;
  attempt: number;
  // `step:attempt`, which is how links and counts refer to it.
  key: string;
  id: string;
  createdAt: number;
  assignedAt: number | null;
  completionKind: string | null;
  // What the topics show of an attempt that isn't expanded.
  summary: { [key: string]: Json };
  links: string | null;
  // Group id -> [name, concurrency].
  groups: { [id: string]: [string | null, number] };
  groupsJson: string | null;
}

export interface Step {
  number: number;
  module: string;
  target: string;
  type: string;
  parentStep: number | null;
  parentAttempt: number | null;
  groupId: number | null;
  createdAt: number;
  attempts: Map<number, Attempt>;
}

// What applying a batch of touches did. `dirty` steps may show differently,
// `branches` changed status, `attempts` gained one, and `links` are new.
export interface Changes {
  dirty: Set<number>;
  branches: Set<number>;
  attempts: Set<number>;
  links: { parent: string; step: number; groupId: number | null }[];
  // Attempts whose groups changed.
  groups: Set<string>;
}

interface StepRow {
  number: number;
  module: string;
  target: string;
  type: string;
  parent_step: number | null;
  parent_attempt: number | null;
  group_id: number | null;
  created_at: number;
}

interface AttemptRow {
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

const STEP_COLUMNS = `number, module, target, type, parent_step, parent_attempt, created_at,
  json_extract(options, '$.groupId') AS group_id`;

const ATTEMPT_COLUMNS = `e.step, e.attempt, w.external_id AS workspace, e.created_at,
  e.execute_after, e.assigned_at, e.completion_kind, e.completed_at, e.successor, e.links,
  e.groups, json_extract(e.result, '$.execution.executionId') AS handoff`;

const emptyChanges = (): Changes => ({
  dirty: new Set(),
  branches: new Set(),
  attempts: new Set(),
  links: [],
  groups: new Set(),
});

export const attemptKey = (step: number, attempt: number) => `${step}:${attempt}`;
const groupKey = (parent: string, groupId: number) => `${parent}|${groupId}`;

function ownStatus(attempt: Attempt): string {
  if (attempt.completionKind !== null) {
    return COMPLETION_STATUS[attempt.completionKind] ?? "completed";
  }
  return attempt.assignedAt === null ? "assigning" : "running";
}

function combine(own: string, children: Iterable<string>): string {
  const statuses = new Set(children);
  return BRANCH_PRIORITY.find((s) => s === own || statuses.has(s)) ?? "completed";
}

function shift(counts: Map<string, Map<string, number>>, key: string, from?: string, to?: string) {
  let map = counts.get(key);
  if (!map) counts.set(key, (map = new Map()));
  if (from !== undefined) map.set(from, (map.get(from) ?? 0) - 1);
  if (to !== undefined) map.set(to, (map.get(to) ?? 0) + 1);
}

export class RunModel {
  readonly steps = new Map<number, Step>();
  // Attempt key -> the steps it links to, in the order they were linked.
  readonly children = new Map<string, Link[]>();
  readonly childIndex = new Map<string, Map<number, number | null>>();
  // Step -> the attempts that link to it.
  readonly parents = new Map<number, string[]>();
  // Attempt and group -> the group's first member.
  readonly groupFirst = new Map<string, number>();
  readonly branch = new Map<number, string>();
  // Attempt key (and group) -> how many of its children are in each branch status.
  readonly counts = new Map<string, Map<string, number>>();
  readonly groupCounts = new Map<string, Map<string, number>>();
  initial: number | null = null;
  private changes = emptyChanges();

  private constructor(
    private readonly state: State,
    readonly runId: number,
    readonly run: string,
    // A run shows the workspace it started in, plus the one it's viewed from, so
    // that a re-run in a derived workspace doesn't appear in its base.
    readonly shown: Set<string>,
  ) {}

  static load(state: State, run: string, workspace: string): RunModel | undefined {
    const row = state.sql.get<{ id: number }>("SELECT id FROM runs WHERE external_id = ?", run);
    if (!row) return undefined;
    const origin = state.sql.get<{ external_id: string }>(
      `SELECT w.external_id FROM executions e
       JOIN workspaces w ON w.id = e.workspace_id
       WHERE e.run_id = ? AND e.step = 1 AND e.attempt = 1`,
      row.id,
    );
    const shown = new Set([workspace, ...(origin ? [origin.external_id] : [])]);
    const model = new RunModel(state, row.id, run, shown);
    model.build();
    return model;
  }

  private build(): void {
    const { sql } = this.state;
    for (const row of sql.all<StepRow>(
      `SELECT ${STEP_COLUMNS} FROM steps WHERE run_id = ? ORDER BY number`,
      this.runId,
    )) {
      this.steps.set(row.number, this.stepFrom(row));
    }
    for (const row of sql.all<AttemptRow>(
      `SELECT ${ATTEMPT_COLUMNS} FROM executions e
       JOIN workspaces w ON w.id = e.workspace_id
       WHERE e.run_id = ? ORDER BY e.step, e.attempt`,
      this.runId,
    )) {
      if (!this.shown.has(row.workspace)) continue;
      const attempt = this.attemptFrom(row);
      this.steps.get(row.step)?.attempts.set(row.attempt, attempt);
    }
    for (const step of this.steps.values()) {
      if (step.parentStep !== null) {
        this.link(attemptKey(step.parentStep, step.parentAttempt!), step.number, 1, step.groupId);
      }
    }
    for (const step of this.steps.values()) {
      for (const attempt of step.attempts.values()) {
        for (const [linked, a, groupId] of parseLinks(attempt.links)) {
          this.link(attempt.key, linked, a, groupId);
        }
      }
    }
    this.initial = this.steps.has(1) ? 1 : null;

    // Branch statuses, children first, then what each parent counts.
    const visiting = new Set<number>();
    const compute = (number: number): string | undefined => {
      if (this.branch.has(number) || visiting.has(number)) return this.branch.get(number);
      const latest = this.latest(number);
      if (!latest) return undefined;
      visiting.add(number);
      const statuses: string[] = [];
      for (const link of this.children.get(latest.key) ?? []) {
        const status = compute(link.step);
        if (status !== undefined) statuses.push(status);
      }
      const status = combine(ownStatus(latest), statuses);
      this.branch.set(number, status);
      return status;
    };
    for (const number of this.steps.keys()) compute(number);
    for (const [parent, links] of this.children) {
      for (const link of links) {
        const status = this.branch.get(link.step);
        if (status !== undefined) this.move(parent, link.groupId, undefined, status);
      }
    }
    this.changes = emptyChanges();
  }

  private stepFrom(row: StepRow): Step {
    return {
      number: row.number,
      module: row.module,
      target: row.target,
      type: row.type,
      parentStep: row.parent_step,
      parentAttempt: row.parent_attempt,
      groupId: row.group_id,
      createdAt: row.created_at,
      attempts: new Map(),
    };
  }

  private attemptFrom(row: AttemptRow): Attempt {
    const successor =
      row.successor !== null
        ? `${this.run}:${row.step}:${row.successor}`
        : (row.handoff ?? null);
    return {
      step: row.step,
      attempt: row.attempt,
      key: attemptKey(row.step, row.attempt),
      id: `${this.run}:${row.step}:${row.attempt}`,
      createdAt: row.created_at,
      assignedAt: row.assigned_at,
      completionKind: row.completion_kind,
      summary: {
        assignedAt: row.assigned_at,
        completedAt: row.completed_at,
        completion: row.completion_kind
          ? {
              kind: row.completion_kind,
              successor: successor && { type: "execution", id: successor },
            }
          : null,
        createdAt: row.created_at,
        executeAfter: row.execute_after,
        executionId: `${this.run}:${row.step}:${row.attempt}`,
        workspaceId: row.workspace,
      },
      links: row.links,
      groups: row.groups ? (JSON.parse(row.groups) as Attempt["groups"]) : {},
      groupsJson: row.groups,
    };
  }

  // Reads what's changed about some steps from SQL, and rolls it up.
  apply(numbers: Iterable<number>): Changes {
    this.changes = emptyChanges();
    for (const number of numbers) this.refresh(number);
    return this.changes;
  }

  private refresh(number: number): void {
    const { sql } = this.state;
    const row = sql.get<StepRow>(
      `SELECT ${STEP_COLUMNS} FROM steps WHERE run_id = ? AND number = ?`,
      this.runId,
      number,
    );
    if (!row) return;
    let step = this.steps.get(number);
    if (!step) {
      step = this.stepFrom(row);
      this.steps.set(number, step);
      if (number === 1) this.initial = 1;
      if (step.parentStep !== null) {
        this.link(attemptKey(step.parentStep, step.parentAttempt!), number, 1, step.groupId);
      }
    }
    this.changes.dirty.add(number);
    for (const attemptRow of sql.all<AttemptRow>(
      `SELECT ${ATTEMPT_COLUMNS} FROM executions e
       JOIN workspaces w ON w.id = e.workspace_id
       WHERE e.run_id = ? AND e.step = ? ORDER BY e.attempt`,
      this.runId,
      number,
    )) {
      if (!this.shown.has(attemptRow.workspace)) continue;
      const attempt = this.attemptFrom(attemptRow);
      const existing = step.attempts.get(attempt.attempt);
      if (!existing) this.changes.attempts.add(number);
      else if (existing.groupsJson !== attempt.groupsJson) this.changes.groups.add(attempt.key);
      step.attempts.set(attempt.attempt, attempt);
      if (attempt.links !== existing?.links) {
        for (const [linked, a, groupId] of parseLinks(attempt.links)) {
          this.link(attempt.key, linked, a, groupId);
        }
      }
    }
    this.recompute(number, new Set());
  }

  // A link is kept once per attempt and step: an attempt that memo-hits a step it
  // already links to doesn't get a second entry.
  private link(parent: string, step: number, attempt: number, groupId: number | null): void {
    let index = this.childIndex.get(parent);
    if (!index) this.childIndex.set(parent, (index = new Map()));
    if (index.has(step)) return;
    index.set(step, groupId);
    const links = this.children.get(parent);
    const link = { step, attempt, groupId };
    if (links) links.push(link);
    else this.children.set(parent, [link]);
    const parents = this.parents.get(step);
    if (parents) parents.push(parent);
    else this.parents.set(step, [parent]);
    if (groupId !== null) {
      const key = groupKey(parent, groupId);
      if (!this.groupFirst.has(key)) this.groupFirst.set(key, step);
    }
    this.changes.links.push({ parent, step, groupId });
    const owner = this.attemptAt(parent);
    if (owner) this.changes.dirty.add(owner.step);
    const status = this.branch.get(step);
    if (status === undefined) return;
    this.move(parent, groupId, undefined, status);
    if (owner && this.latest(owner.step) === owner) this.recompute(owner.step, new Set());
  }

  private move(parent: string, groupId: number | null, from?: string, to?: string): void {
    shift(this.counts, parent, from, to);
    if (groupId !== null) shift(this.groupCounts, groupKey(parent, groupId), from, to);
  }

  // A step's status follows from its latest attempt's own and the counts of its
  // children's, so nothing is walked. A change moves the counts on each attempt
  // that links to it, and carries on up from those that are their step's latest.
  private recompute(number: number, visited: Set<number>): void {
    const latest = this.latest(number);
    if (!latest) return;
    const counts = this.counts.get(latest.key);
    const statuses = counts ? [...counts].filter(([, n]) => n > 0).map(([s]) => s) : [];
    const status = combine(ownStatus(latest), statuses);
    const previous = this.branch.get(number);
    if (status === previous) return;
    this.branch.set(number, status);
    this.changes.branches.add(number);
    visited.add(number);
    for (const parent of this.parents.get(number) ?? []) {
      const groupId = this.childIndex.get(parent)!.get(number)!;
      this.move(parent, groupId, previous, status);
      const owner = this.attemptAt(parent);
      if (!owner) continue;
      // A group's summary is shown with the attempt that opened it.
      if (groupId !== null) this.changes.dirty.add(owner.step);
      if (this.latest(owner.step) === owner && !visited.has(owner.step)) {
        this.recompute(owner.step, visited);
      }
    }
  }

  attemptAt(key: string): Attempt | undefined {
    const [step, attempt] = key.split(":");
    return this.steps.get(Number(step))?.attempts.get(Number(attempt));
  }

  latest(number: number): Attempt | undefined {
    let latest: Attempt | undefined;
    for (const attempt of this.steps.get(number)?.attempts.values() ?? []) {
      if (!latest || attempt.attempt > latest.attempt) latest = attempt;
    }
    return latest;
  }

  groupId(parent: string, step: number): number | null | undefined {
    return this.childIndex.get(parent)?.get(step);
  }

  firstMember(parent: string, groupId: number): number | undefined {
    return this.groupFirst.get(groupKey(parent, groupId));
  }

  members(parent: string, groupId: number): { [status: string]: Json } {
    const counts = this.groupCounts.get(groupKey(parent, groupId));
    const byStatus: { [status: string]: number } = {};
    let total = 0;
    for (const status of BRANCH_STATUSES) {
      const n = counts?.get(status) ?? 0;
      byStatus[status] = n;
      total += n;
    }
    return { total, byStatus };
  }

  // The parent a step is reached through when it's opened: the one created most
  // recently, as the graph does.
  mostRecentParent(number: number): Attempt | undefined {
    let best: Attempt | undefined;
    for (const key of this.parents.get(number) ?? []) {
      const parent = this.attemptAt(key);
      if (parent && (!best || parent.createdAt > best.createdAt)) best = parent;
    }
    return best;
  }

  stepId(number: number): string {
    return `${this.run}:${number}`;
  }
}

function parseLinks(links: string | null): [number, number, number | null][] {
  return links ? (JSON.parse(links) as [number, number, number | null][]) : [];
}

export interface Pins {
  steps: Map<number, number>;
  // `attempt|group` -> step
  groups: Map<string, number>;
}

export const noPins = (): Pins => ({ steps: new Map(), groups: new Map() });

// What a view shows of a model: from a root step, one attempt of each step
// expanded (pinned, else the latest), with its ungrouped children and one
// member of each group (pinned, else the first). A step only reachable through
// an attempt that isn't expanded isn't shown.
export class Projection {
  visible = new Set<number>();

  constructor(
    readonly model: RunModel,
    readonly root: number | null,
    readonly pins: Pins = noPins(),
  ) {
    this.visible = this.reach();
  }

  expanded(number: number): Attempt | undefined {
    const pinned = this.pins.steps.get(number);
    if (pinned !== undefined) return this.model.steps.get(number)?.attempts.get(pinned);
    return this.model.latest(number);
  }

  chosen(parent: string, groupId: number): number | undefined {
    return this.pins.groups.get(groupKey(parent, groupId)) ?? this.model.firstMember(parent, groupId);
  }

  shownChildren(attempt: Attempt): Link[] {
    return (this.model.children.get(attempt.key) ?? []).filter(
      (link) => link.groupId === null || this.chosen(attempt.key, link.groupId) === link.step,
    );
  }

  private linkShown(parent: string, step: number, groupId: number | null): boolean {
    const owner = this.model.attemptAt(parent);
    if (!owner || this.expanded(owner.step) !== owner) return false;
    return groupId === null || this.chosen(parent, groupId) === step;
  }

  private reach(from = this.root, seen = new Set<number>()): Set<number> {
    const added = new Set<number>();
    const visit = (number: number) => {
      if (seen.has(number) || !this.model.steps.has(number)) return;
      const attempt = this.expanded(number);
      if (!attempt) return;
      seen.add(number);
      added.add(number);
      for (const link of this.shownChildren(attempt)) visit(link.step);
    };
    if (from !== null) visit(from);
    return added;
  }

  // Which steps come into view or leave it. In full only when a shown step has a
  // new attempt, which can swap the subtree shown; anything else can only add.
  revisit(changes: Changes): { added: Set<number>; removed: Set<number> } {
    const before = this.visible;
    if ([...changes.attempts].some((n) => before.has(n))) {
      const now = this.reach();
      this.visible = now;
      return {
        added: new Set([...now].filter((n) => !before.has(n))),
        removed: new Set([...before].filter((n) => !now.has(n))),
      };
    }
    const added = new Set<number>();
    const through = (parent: string, step: number, groupId: number | null) => {
      const owner = this.model.attemptAt(parent);
      if (!owner || !this.visible.has(owner.step) || this.visible.has(step)) return;
      if (!this.linkShown(parent, step, groupId)) return;
      for (const n of this.reach(step, this.visible)) {
        this.visible.add(n);
        added.add(n);
      }
    };
    for (const { parent, step, groupId } of changes.links) through(parent, step, groupId);
    for (const step of changes.attempts) {
      for (const parent of this.model.parents.get(step) ?? []) {
        through(parent, step, this.model.groupId(parent, step) ?? null);
      }
    }
    return { added, removed: new Set() };
  }
}

export interface Selection {
  // The step at which the pinned path leaves the default view, if it does.
  root: number | null;
  // The hop from the default view into that root.
  parent: { executionId: string; groupId: number | null } | null;
  pins: Pins;
}

// What pinning an execution changes about the default view. Walks up from it
// through the most recent parent at each hop, and finds the topmost place the
// path leaves the default: an attempt that isn't its step's latest, or a group
// member that isn't the group's first. Undefined for an execution not shown.
export function selection(model: RunModel, executionId: string): Selection | undefined {
  const [run, s, a] = executionId.split(":");
  if (run !== model.run) return undefined;
  const execution = model.steps.get(Number(s))?.attempts.get(Number(a));
  if (!execution) return undefined;

  const hops: { parent: Attempt; groupId: number | null; step: number }[] = [];
  const seen = new Set([execution.step]);
  for (let step = execution.step; ; ) {
    const parent = model.mostRecentParent(step);
    if (!parent || seen.has(parent.step)) break;
    hops.unshift({ parent, groupId: model.groupId(parent.key, step) ?? null, step });
    seen.add(parent.step);
    step = parent.step;
  }

  const pins = noPins();
  pins.steps.set(execution.step, execution.attempt);
  for (const { parent, groupId, step } of hops) {
    pins.steps.set(parent.step, parent.attempt);
    if (groupId !== null) pins.groups.set(groupKey(parent.key, groupId), step);
  }

  let above: Selection["parent"] = null;
  for (const { parent, groupId, step } of hops) {
    if (model.latest(parent.step) !== parent) return { root: parent.step, parent: above, pins };
    if (groupId !== null && model.firstMember(parent.key, groupId) !== step) {
      return { root: step, parent: { executionId: parent.id, groupId }, pins };
    }
    above = { executionId: parent.id, groupId };
  }
  if (model.latest(execution.step) !== execution) {
    return { root: execution.step, parent: above, pins };
  }
  return { root: null, parent: null, pins };
}

export function samePins(a: Pins, b: Pins): boolean {
  const same = <K, V>(x: Map<K, V>, y: Map<K, V>) =>
    x.size === y.size && [...x].every(([k, v]) => y.get(k) === v);
  return same(a.steps, b.steps) && same(a.groups, b.groups);
}
