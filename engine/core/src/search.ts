// Target search for a workspace: the workflows its manifests register, and the
// targets that have run there, each with its latest execution. Worked out per
// query rather than kept as an index, as it's asked for rarely, and an index would
// have to be rebuilt after every wake.

import type { State } from "./state.ts";
import type { Json } from "./topics.ts";

// How far back to look for targets that have run. Bounded so a query costs the
// same however much history there is; anything registered is found regardless.
const RECENT_STEPS = 20_000;
const MAX_MATCHES = 20;

type Latest = { runId: number; run: string; step: number } | null;
type Target = { type: string; latest: Latest };

function targets(state: State, workspaceId: number): Map<string, Map<string, Target>> {
  const found = new Map<string, Map<string, Target>>();
  const put = (module: string, name: string, target: Target) => {
    let byName = found.get(module);
    if (!byName) found.set(module, (byName = new Map()));
    if (!byName.has(name)) byName.set(name, target);
  };

  // Newest first, so the first sighting of a target is its latest execution.
  for (const row of state.sql.all<{
    run_id: number;
    run: string;
    step: number;
    module: string;
    target: string;
    type: string;
  }>(
    `SELECT r.id AS run_id, r.external_id AS run, s.number AS step, s.module, s.target, s.type
     FROM runs r JOIN steps s ON s.run_id = r.id
     WHERE r.workspace_id = ?
     ORDER BY r.id DESC, s.number DESC
     LIMIT ?`,
    workspaceId,
    RECENT_STEPS,
  )) {
    put(row.module, row.target, {
      type: row.type,
      latest: { runId: row.run_id, run: row.run, step: row.step },
    });
  }

  // A registered workflow that has already run keeps its latest execution.
  for (const { module, targets } of state.sql.all<{ module: string; targets: string }>(
    "SELECT module, targets FROM manifests WHERE workspace_id = ?",
    workspaceId,
  )) {
    for (const name of Object.keys(JSON.parse(targets) as object)) {
      put(module, name, { type: "workflow", latest: null });
    }
  }
  return found;
}

// How well a query word matches the start of a candidate word: the fraction of
// it the query covers.
const scorePart = (candidate: string, query: string) =>
  candidate.startsWith(query) ? query.length / candidate.length : 0;

// Every query word has to match some part of the candidate, so the score is the
// product of each word's best match.
const score = (parts: string[], query: string[]) =>
  query.reduce((product, q) => product * Math.max(...parts.map((p) => scorePart(p, q))), 1);

export function search(state: State, workspaceId: number, query: string): Json[] {
  const words = query.split(/\s+/).filter(Boolean);
  if (words.length === 0) return [];

  const candidates: { parts: string[]; match: () => Json }[] = [];
  for (const [module, byName] of targets(state, workspaceId)) {
    const moduleParts = [module, ...module.split(/[_.]/)];
    for (const [name, target] of byName) {
      const parts = [...new Set([...moduleParts, name, ...name.split("_")].filter(Boolean))];
      candidates.push({
        parts,
        match: () => ({
          type: target.type,
          module,
          name,
          run: target.latest && {
            runId: target.latest.run,
            stepId: `${target.latest.run}:${target.latest.step}`,
            stepNumber: target.latest.step,
            attempt: latestAttempt(state, target.latest),
          },
        }),
      });
    }
    candidates.push({ parts: moduleParts, match: () => ({ type: "module", name: module }) });
  }

  return candidates
    .map((candidate) => ({ candidate, score: score(candidate.parts, words) }))
    .filter(({ score }) => score > 0)
    .sort((a, b) => b.score - a.score)
    .slice(0, MAX_MATCHES)
    .map(({ candidate, score }) => ({ ...(candidate.match() as object), score }));
}

function latestAttempt(state: State, latest: NonNullable<Latest>): number {
  return state.sql.get<{ attempt: number }>(
    "SELECT MAX(attempt) AS attempt FROM executions WHERE run_id = ? AND step = ?",
    latest.runId,
    latest.step,
  )!.attempt;
}
