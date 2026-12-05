// One epoch's database, decoded into the engine's forms. Ids in an epoch are its
// own: a run copied into a later epoch has different ones there. Anything that
// crosses epochs does so by external id.

import { OldDb } from "./old.ts";

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export type Obj = { [key: string]: Json };
export type Tags = { [key: string]: string[] | true };
export type Principal = { type: "user" | "token"; externalId: string };

export interface AssetSummary {
  [key: string]: Json;
  name: string | null;
  totalCount: number;
  totalSize: number;
  entry: Json;
}

export interface Asset {
  externalId: string;
  name: string | null;
  entries: { [path: string]: [string, number, Json] };
  totalCount: number;
  totalSize: number;
}

export interface ExecutionRef {
  executionId: string;
  module: string | null;
  target: string | null;
}

const parse = (text: string | null): Json => (text === null ? null : (JSON.parse(text) as Json));

const textOf = (value: unknown): string =>
  value instanceof Uint8Array ? Buffer.from(value).toString("utf8") : String(value);

export class Epoch {
  readonly db: OldDb;
  private readonly tagSets = new Map<number, Tags>();
  private readonly principals = new Map<number, Principal | null>();
  private readonly values = new Map<number, Obj>();
  private readonly errors = new Map<number, Obj>();
  private readonly assets = new Map<number, Asset>();
  private readonly assetIds = new Map<string, number>();
  private readonly refs = new Map<number, ExecutionRef>();
  private readonly executions = new Map<number, { run: string; step: number; attempt: number }>();
  private readonly workspaces = new Map<number, string>();
  // The project's other epochs, newest first, for a step whose run isn't in
  // this one. Set once they're all open.
  others: Epoch[] = [];

  constructor(path: string) {
    this.db = new OldDb(path);
    for (const { id, external_id } of this.db.all<{ id: number; external_id: string }>(
      "SELECT id, external_id FROM workspaces",
    )) {
      this.workspaces.set(id, external_id);
    }
  }

  workspace(id: number): string {
    return this.workspaces.get(id)!;
  }

  tagSet(id: number | null): Tags {
    if (id === null) return {};
    let tags = this.tagSets.get(id);
    if (!tags) {
      tags = {};
      for (const { key, value } of this.db.all<{ key: string; value: string }>(
        "SELECT key, value FROM tag_set_items WHERE tag_set_id = ? ORDER BY rowid",
        id,
      )) {
        // An empty value is how a tag with no values was kept: a step dropping
        // one it would otherwise inherit.
        const values = (tags[key] ??= []);
        if (value !== "" && values !== true) values.push(value);
      }
      // A lone "true" is how a tag with any value was kept (`True` in Python,
      // or a bare key from the CLI).
      for (const [key, values] of Object.entries(tags)) {
        if (values !== true && values.length === 1 && values[0] === "true") tags[key] = true;
      }
      this.tagSets.set(id, tags);
    }
    return tags;
  }

  // 0.12.0 named a token by its row, which later moved to the admin store and
  // became an external id.
  principal(id: number | null): Principal | null {
    if (id === null) return null;
    if (!this.principals.has(id)) {
      const tokenColumn = this.db.columns("principals").has("token_external_id")
        ? "p.token_external_id"
        : "(SELECT t.external_id FROM tokens t WHERE t.id = p.token_id)";
      const row = this.db.get<{ user: string | null; token: string | null }>(
        `SELECT p.user_external_id AS user, ${tokenColumn} AS token
         FROM principals p WHERE p.id = ?`,
        id,
      );
      this.principals.set(
        id,
        row?.user
          ? { type: "user", externalId: row.user }
          : row?.token
            ? { type: "token", externalId: row.token }
            : null,
      );
    }
    return this.principals.get(id)!;
  }

  // An execution, by its id in this epoch.
  execution(id: number): { run: string; step: number; attempt: number } | undefined {
    let found = this.executions.get(id);
    if (!found) {
      found = this.db.get<{ run: string; step: number; attempt: number }>(
        `SELECT r.external_id AS run, s.number AS step, e.attempt
         FROM executions e JOIN steps s ON s.id = e.step_id JOIN runs r ON r.id = s.run_id
         WHERE e.id = ?`,
        id,
      );
      if (found) this.executions.set(id, found);
    }
    return found;
  }

  // The step's module and target, from this epoch, or the newest other one
  // that has its run.
  target(run: string, step: number): { module: string; target: string } | undefined {
    for (const epoch of [this, ...this.others]) {
      const found = epoch.db.get<{ module: string; target: string }>(
        `SELECT s.module, s.target FROM steps s JOIN runs r ON r.id = s.run_id
         WHERE r.external_id = ? AND s.number = ?`,
        run,
        step,
      );
      if (found) return found;
    }
    return undefined;
  }

  ref(id: number): ExecutionRef {
    let found = this.refs.get(id);
    if (!found) {
      const row = this.db.get<{
        run: string;
        step: number;
        attempt: number;
        module: string | null;
        target: string | null;
      }>(
        `SELECT run_external_id AS run, step_number AS step, attempt, module, target
         FROM execution_refs WHERE id = ?`,
        id,
      )!;
      const known = row.module === null ? this.target(row.run, row.step) : undefined;
      found = {
        executionId: `${row.run}:${row.step}:${row.attempt}`,
        module: row.module ?? known?.module ?? null,
        target: row.target ?? known?.target ?? null,
      };
      this.refs.set(id, found);
    }
    return found;
  }

  // An execution in this epoch as a reference, with what it ran.
  executionRef(id: number): ExecutionRef | null {
    const execution = this.execution(id);
    if (!execution) return null;
    const known = this.target(execution.run, execution.step);
    return {
      executionId: `${execution.run}:${execution.step}:${execution.attempt}`,
      module: known?.module ?? null,
      target: known?.target ?? null,
    };
  }

  asset(id: number): Asset {
    let found = this.assets.get(id);
    if (!found) {
      const row = this.db.get<{ external_id: string; name: string | null }>(
        "SELECT external_id, name FROM assets WHERE id = ?",
        id,
      )!;
      const entries: Asset["entries"] = {};
      let totalSize = 0;
      for (const entry of this.db.all<{ entry_id: number; path: string; key: string; size: number }>(
        `SELECT e.entry_id, e.path, b.key, b.size FROM asset_entries e
         JOIN blobs b ON b.id = e.blob_id WHERE e.asset_id = ? ORDER BY e.path`,
        id,
      )) {
        const metadata: Obj = {};
        for (const { key, value } of this.db.all<{ key: string; value: string }>(
          "SELECT key, value FROM asset_entry_metadata WHERE asset_entry_id = ?",
          entry.entry_id,
        )) {
          metadata[key] = parse(value);
        }
        entries[entry.path] = [entry.key, entry.size, metadata];
        totalSize += entry.size;
      }
      found = {
        externalId: row.external_id,
        name: row.name,
        entries,
        totalCount: Object.keys(entries).length,
        totalSize,
      };
      this.assets.set(id, found);
    }
    return found;
  }

  assetByExternalId(externalId: string): Asset | null {
    let id = this.assetIds.get(externalId);
    if (id === undefined) {
      const row = this.db.get<{ id: number }>("SELECT id FROM assets WHERE external_id = ?", externalId);
      if (!row) return null;
      id = row.id;
      this.assetIds.set(externalId, id);
    }
    return this.asset(id);
  }

  // A value in the engine's stored form, which is what the run topic shows.
  value(id: number): Obj {
    let found = this.values.get(id);
    if (!found) {
      found = this.loadValue(id);
      this.values.set(id, found);
    }
    return found;
  }

  private loadValue(id: number): Obj {
    const row = this.db.get<{ content: unknown; key: string | null; size: number | null }>(
      `SELECT v.content, b.key, b.size FROM values_ v LEFT JOIN blobs b ON b.id = v.blob_id
       WHERE v.id = ?`,
      id,
    )!;
    const inputColumn = this.db.columns("value_references").has("input_id") ? "input_id" : "NULL";
    const references = this.db
      .all<{
        fragment_id: number | null;
        execution_ref_id: number | null;
        asset_id: number | null;
        input_id: number | null;
      }>(
        `SELECT fragment_id, execution_ref_id, asset_id, ${inputColumn} AS input_id
         FROM value_references WHERE value_id = ? ORDER BY position`,
        id,
      )
      .map((r): Json => {
        if (r.fragment_id !== null) return this.fragment(r.fragment_id);
        if (r.execution_ref_id !== null) return { type: "execution", ...this.ref(r.execution_ref_id) };
        if (r.asset_id !== null) {
          const asset = this.asset(r.asset_id);
          return { type: "asset", assetId: asset.externalId, asset: summarise(asset) };
        }
        const input = this.db.get<{ run: string; number: number }>(
          `SELECT r.external_id AS run, i.number FROM inputs i JOIN runs r ON r.id = i.run_id
           WHERE i.id = ?`,
          r.input_id!,
        )!;
        return { type: "input", inputId: `${input.run}/i${input.number}` };
      });
    return row.key === null
      ? { type: "raw", data: parse(textOf(row.content)), references }
      : { type: "blob", key: row.key, size: row.size, references };
  }

  private fragment(id: number): Json {
    const row = this.db.get<{ format: string; key: string; size: number }>(
      `SELECT ff.name AS format, b.key, b.size FROM fragments f
       JOIN fragment_formats ff ON ff.id = f.format_id JOIN blobs b ON b.id = f.blob_id
       WHERE f.id = ?`,
      id,
    )!;
    const metadata: Obj = {};
    for (const { key, value } of this.db.all<{ key: string; value: string }>(
      "SELECT key, value FROM fragment_metadata WHERE fragment_id = ?",
      id,
    )) {
      metadata[key] = parse(value);
    }
    return { type: "fragment", format: row.format, blobKey: row.key, size: row.size, metadata };
  }

  // Values, errors and the rest are mostly one run's, so they're let go
  // between batches rather than held for a whole epoch.
  forget(): void {
    this.values.clear();
    this.errors.clear();
    this.assets.clear();
    this.assetIds.clear();
    this.refs.clear();
    this.executions.clear();
  }

  error(id: number): Obj {
    let found = this.errors.get(id);
    if (!found) {
      const row = this.db.get<{ type: string; message: string }>(
        "SELECT type, message FROM errors WHERE id = ?",
        id,
      )!;
      const frames = this.db.all<{ file: string; line: number; name: string | null; code: string | null }>(
        "SELECT file, line, name, code FROM error_frames WHERE error_id = ? ORDER BY depth",
        id,
      );
      found = { type: row.type, message: row.message, frames };
      this.errors.set(id, found);
    }
    return found;
  }

  close(): void {
    this.db.close();
  }
}

export function summarise(asset: Asset): AssetSummary {
  let entry: Json = null;
  if (asset.totalCount === 1) {
    const [[path, [blobKey, size, metadata]]] = Object.entries(asset.entries) as [
      [string, [string, number, Json]],
    ];
    entry = { path, blobKey, size, metadata };
  }
  return { name: asset.name, totalCount: asset.totalCount, totalSize: asset.totalSize, entry };
}
