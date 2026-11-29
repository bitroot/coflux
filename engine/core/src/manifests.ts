// The modules registered in each workspace, and the targets each defines, as
// workers register them. Each change is a version (see the schema), and what's
// registered is each module's latest, unless that's a removal.

import { principalJson } from "./auth.ts";
import type { State } from "./state.ts";

// Cross, so that it seeks each module's latest version, not scans them all.
const LATEST = `
  CROSS JOIN manifest_versions v ON v.workspace_id = m.workspace_id AND v.module = m.module
    AND v.version = (SELECT MAX(version) FROM manifest_versions
      WHERE workspace_id = m.workspace_id AND module = m.module)`;

// The workspace's modules, with their targets as JSON.
export function manifests(state: State, workspaceId: number): { module: string; targets: string }[] {
  return state.sql.all<{ module: string; targets: string }>(
    `SELECT m.module, v.targets FROM manifests m ${LATEST}
     WHERE m.workspace_id = ? AND v.targets IS NOT NULL ORDER BY m.module`,
    workspaceId,
  );
}

export function manifest(state: State, workspaceId: number, module: string): string | undefined {
  return (
    state.sql.get<{ targets: string | null }>(
      `SELECT v.targets FROM manifests m ${LATEST} WHERE m.workspace_id = ? AND m.module = ?`,
      workspaceId,
      module,
    )?.targets ?? undefined
  );
}

// A module's targets, or null to remove it. Unless it changes something, it's
// not a version: workers register what they have every time they start.
export function saveManifest(
  state: State,
  workspaceId: number,
  module: string,
  targets: string | null,
): boolean {
  if ((manifest(state, workspaceId, module) ?? null) === targets) return false;
  const now = state.now();
  state.sql.run(
    `INSERT INTO manifests (workspace_id, module, created_at) VALUES (?, ?, ?)
     ON CONFLICT DO NOTHING`,
    workspaceId,
    module,
    now,
  );
  state.sql.run(
    `INSERT INTO manifest_versions (workspace_id, module, version, targets, created_at, created_by)
     VALUES (?, ?, (SELECT COALESCE(MAX(version), 0) + 1 FROM manifest_versions
       WHERE workspace_id = ? AND module = ?), ?, ?, ?)`,
    workspaceId,
    module,
    workspaceId,
    module,
    targets,
    now,
    principalJson(state.actor),
  );
  return true;
}
