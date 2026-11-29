// The most of each thing a project may have, where its host sets a limit
// (`EngineConfig.limits`). Each is looked at where one more is about to be
// added, and what's refused is told which limit it was, and what it is.

import type { Limits, State } from "./state.ts";

export type Exceeded = { limit: keyof Limits; max: number };

// The limit, if there is one and it's been reached.
export function exceeded(state: State, limit: keyof Limits, count: number): Exceeded | null {
  const max = state.config.limits?.[limit];
  return max !== undefined && count >= max ? { limit, max } : null;
}

// How many executions are waiting to be given to a worker: those that are
// ready, those whose time hasn't come, and those a concurrency limit is
// holding back. Not those waiting on something else.
function waiting(state: State): number {
  let count = state.delayed.length;
  for (const queue of state.queues.values()) count += queue.length;
  for (const list of state.gated.values()) count += list.length;
  return count;
}

// Whether as much is waiting as may be, for something that would add to it.
export function queueFull(state: State): Exceeded | null {
  if (state.config.limits?.queued === undefined) return null;
  return exceeded(state, "queued", waiting(state));
}
