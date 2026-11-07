// Assets: named sets of blobs. Stored whole in one row, and identified by their
// contents, so that the same files make the same asset whoever puts them.

import { sha256 } from "./hash.ts";
import type { Host } from "./host.ts";
import type { State } from "./state.ts";
import type { Json } from "./topics.ts";

export type AssetEntries = { [path: string]: [string, number, Json] };

export interface AssetSummary {
  [key: string]: Json;
  name: string | null;
  totalCount: number;
  totalSize: number;
  entry: Json;
}

interface AssetRow {
  name: string | null;
  entries: string;
  total_count: number;
  total_size: number;
}

const ID_CHARS = "bcdfghjklmnpqrstvwxyzBCDFGHJKLMNPQRSTVWXYZ23456789";
const ID_LENGTH = 16;

function sortKeys(value: Json): Json {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return value;
  return Object.fromEntries(Object.keys(value).sort().map((key) => [key, value[key]!]));
}

// 16 of 50 characters is 90 bits, which is enough for ids that only need to not
// collide with others in one project.
function assetId(name: string | null, entries: AssetEntries): string {
  const content = Object.keys(entries)
    .sort()
    .map((path) => {
      const [blobKey, , metadata] = entries[path]!;
      return [path, blobKey, sortKeys(metadata)];
    });
  const hash = sha256(JSON.stringify([name, content]));
  let id = "A";
  for (let i = 0; i < ID_LENGTH; i++) {
    id += ID_CHARS[Number.parseInt(hash.slice(i * 2, i * 2 + 2), 16) % ID_CHARS.length];
  }
  return id;
}

function summarise(row: AssetRow): AssetSummary {
  let entry: Json = null;
  if (row.total_count === 1) {
    const [[path, [blobKey, size, metadata]]] = Object.entries(
      JSON.parse(row.entries) as AssetEntries,
    ) as [[string, [string, number, Json]]];
    entry = { path, blobKey, size, metadata };
  }
  return {
    name: row.name,
    totalCount: row.total_count,
    totalSize: row.total_size,
    entry,
  };
}

export function assetSummary(sql: Host["sql"], id: string): AssetSummary | null {
  const row = sql.get<AssetRow>(
    "SELECT name, entries, total_count, total_size FROM assets WHERE external_id = ?",
    id,
  );
  return row ? summarise(row) : null;
}

export function assetExists(state: State, id: string): boolean {
  return !!state.sql.get("SELECT 1 AS found FROM assets WHERE external_id = ?", id);
}

export function getAsset(
  state: State,
  id: string,
): { name: string | null; entries: AssetEntries } | null {
  const row = state.sql.get<AssetRow>(
    "SELECT name, entries, total_count, total_size FROM assets WHERE external_id = ?",
    id,
  );
  return row ? { name: row.name, entries: JSON.parse(row.entries) as AssetEntries } : null;
}

export function putAsset(
  state: State,
  name: string | null,
  entries: AssetEntries,
): { id: string; summary: AssetSummary } {
  const id = assetId(name, entries);
  const sizes = Object.values(entries).map(([, size]) => size);
  const row: AssetRow = {
    name,
    entries: JSON.stringify(entries),
    total_count: sizes.length,
    total_size: sizes.reduce((total, size) => total + size, 0),
  };
  state.sql.run(
    `INSERT INTO assets (external_id, name, entries, total_count, total_size, created_at)
     VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
    id,
    row.name,
    row.entries,
    row.total_count,
    row.total_size,
    state.now(),
  );
  return { id, summary: summarise(row) };
}
