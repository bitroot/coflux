// Concurrency limits: how many executions sharing a key may run at once, under a
// target's limit and under a group's. An execution holds a permit for each key
// it declares from being assigned until it completes, so who holds what follows
// from the active executions: it's rebuilt on load, and never stored to drift.
//
// What's waiting on a permit is taken out of its queue and indexed by the key
// it's waiting on, so a permit coming free looks only at what wants it. One
// that's let back in is promised its permits, so that what's behind it doesn't
// take them while it waits for a worker, and so that nothing else is let in on
// the same permit. Promises and the waiting lists are rebuilt by the scheduler
// from the queues, which is where everything unassigned starts after a load.

import type { Gate, Queued, State } from "./state.ts";
import type { Json } from "./topics.ts";

interface Requirement {
  type: "concurrency" | "group";
  // The key within its workspace: limits are counted per workspace, as each is
  // scheduled on its own, and inheriting from a base only shares results.
  scope: string;
  gate: Gate;
}

export const executionId = (q: Queued) => `${q.runExternalId}:${q.step}:${q.attempt}`;

function requirements(q: Pick<Queued, "workspaceId" | "options">): Requirement[] {
  const found: Requirement[] = [];
  const add = (type: Requirement["type"], gate: Gate | undefined) => {
    if (gate && gate.limit > 0) found.push({ type, scope: `${q.workspaceId}\0${gate.key}`, gate });
  };
  add("concurrency", q.options.concurrency);
  add("group", q.options.group);
  return found;
}

const count = (map: Map<string, Set<string>>, scope: string) => map.get(scope)?.size ?? 0;

function room(state: State, r: Requirement): boolean {
  return count(state.permits, r.scope) + count(state.promised, r.scope) < r.gate.limit;
}

function addTo(map: Map<string, Set<string>>, scope: string, id: string): void {
  let ids = map.get(scope);
  if (!ids) map.set(scope, (ids = new Set()));
  ids.add(id);
}

function removeFrom(map: Map<string, Set<string>>, scope: string, id: string): void {
  const ids = map.get(scope);
  ids?.delete(id);
  if (ids?.size === 0) map.delete(scope);
}

// Whether the execution at the head of a queue has to wait for a permit, which
// is then where it waits.
export function holdBack(state: State, q: Queued): boolean {
  if (state.promises.has(executionId(q))) return false;
  const blocked = requirements(q).find((r) => !room(state, r));
  if (!blocked) return false;
  wait(state, q, blocked.scope);
  return true;
}

// In the order they were created, so that a retry doesn't jump ahead of what
// was already waiting.
function wait(state: State, q: Queued, scope: string): void {
  let list = state.gated.get(scope);
  if (!list) state.gated.set(scope, (list = []));
  let index = list.length;
  while (index > 0 && state.before(q, list[index - 1]!)) index--;
  list.splice(index, 0, q);
  state.parked.set(executionId(q), scope);
}

// An execution that's been given to a worker holds its permits.
export function hold(state: State, q: Queued): void {
  const id = executionId(q);
  unpromise(state, id);
  const scopes = requirements(q).map((r) => r.scope);
  if (scopes.length === 0) return;
  for (const scope of scopes) addTo(state.permits, scope, id);
  state.holding.set(id, scopes);
}

// It's finished, or will never start: whatever it held or was promised is free.
export function relinquish(state: State, id: string): void {
  const scopes = state.holding.get(id);
  if (scopes) {
    state.holding.delete(id);
    for (const scope of scopes) removeFrom(state.permits, scope, id);
    for (const scope of scopes) pull(state, scope);
  }
  for (const scope of unpromise(state, id)) pull(state, scope);
}

// Taken out of the running before it started, wherever it was waiting.
export function withdraw(state: State, id: string): void {
  const scope = state.parked.get(id);
  if (scope !== undefined) {
    state.parked.delete(id);
    const list = state.gated.get(scope)!;
    list.splice(
      list.findIndex((q) => executionId(q) === id),
      1,
    );
    if (list.length === 0) state.gated.delete(scope);
  }
  relinquish(state, id);
}

function unpromise(state: State, id: string): string[] {
  const scopes = state.promises.get(id) ?? [];
  state.promises.delete(id);
  for (const scope of scopes) removeFrom(state.promised, scope, id);
  return scopes;
}

// Lets in what's waiting on a key, for as long as there's room under it. One
// that still lacks room under another key waits on that one instead.
function pull(state: State, scope: string): void {
  const list = state.gated.get(scope);
  while (list && list.length > 0) {
    const q = list[0]!;
    const own = requirements(q).find((r) => r.scope === scope);
    if (own && !room(state, own)) break;
    list.shift();
    const id = executionId(q);
    state.parked.delete(id);
    const blocked = requirements(q).find((r) => !room(state, r));
    if (blocked) {
      wait(state, q, blocked.scope);
      continue;
    }
    const scopes = requirements(q).map((r) => r.scope);
    for (const s of scopes) addTo(state.promised, s, id);
    state.promises.set(id, scopes);
    state.requeue(q);
  }
  if (list?.length === 0) state.gated.delete(scope);
}

// Why an unassigned execution that's ready isn't running, as the queue shows it:
// each limit it has no room under, with what's holding it.
export function gatesFor(
  state: State,
  id: string,
  q: Pick<Queued, "workspaceId" | "options">,
): Json[] {
  if (state.promises.has(id)) return [];
  return requirements(q)
    .filter((r) => !room(state, r))
    .map((r): Json => {
      const holders = [...(state.permits.get(r.scope) ?? [])];
      if (r.type === "concurrency") {
        return { type: "concurrency", key: r.gate.key.slice(0, 10), limit: r.gate.limit, holders };
      }
      // Readable as it stands, "<parent execution>/<group>", so it's shown whole
      // and split into its parts.
      const split = r.gate.key.lastIndexOf("/");
      return {
        type: "group",
        key: r.gate.key,
        parent: r.gate.key.slice(0, split),
        group: Number(r.gate.key.slice(split + 1)),
        limit: r.gate.limit,
        holders,
      };
    });
}
