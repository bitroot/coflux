// Cold storage: settled runs move out of SQLite into an object store, so that a
// project's database stays small. Deleting rows costs as much as writing them,
// and storage is cheap, so runs only go once the database passes a threshold,
// oldest first, and only once they're past the idempotency window and nothing
// live refers to them.
//
// A run goes in two steps, so that a crash between them loses nothing:
//
// 1. Every row of its history, from every run-history table, is put as one
//    bundle, keyed by the run's external id. The digest of the bundle is noted
//    on the run's row.
// 2. Once the put is confirmed, the bundle is built again. If it's unchanged,
//    and the run is still settled, the history is deleted and the run marked
//    archived. Otherwise the note is cleared, and it's left for another time.
//
// A put whose confirmation never comes leaves the note, and the run hot, for
// the next pass to put again. Puts can be repeated, so that's safe.
//
// What stays: the run's own row, as its summary (and its id, which is never
// reused, so a run brought back gets the same one); cache entries; the catalog;
// and assets, which are content-addressed and shared between runs, so deleting
// one would need to know nothing hot still refers to it. Everything else that
// names a run from outside it does so by external id.
//
// Reading an archived run uses its bundle, fetched and held in a small cache:
// see `runrows.ts`. That includes an outcome, for `select` or a dependency,
// which never holds anything back, since the run is settled. Writing to one
// brings it back first, by importing the bundle. Both need the bundle in memory before the operation starts, since an
// operation can't wait: the engine holds messages until it's fetched, and the
// host fetches what an HTTP request needs before making it.

import { sha256 } from "./hash.ts";
import type { SqlRow, SqlValue } from "./host.ts";
import { runResult } from "./lifecycle.ts";
import type { State } from "./state.ts";

// Runs this new are never archived, as their idempotency keys are still live.
export const IDEMPOTENCY_WINDOW_MS = 24 * 60 * 60 * 1000;

export const DEFAULT_ARCHIVE_THRESHOLD = 6 * 1024 ** 3;
// How often the database's size is looked at, by operations that might have
// grown it. Only a pass to archive anything needs the timer.
export const SIZE_CHECK_INTERVAL_MS = 5 * 60 * 1000;
// How soon another pass follows one that found something to do.
export const PASS_INTERVAL_MS = 1000;

// What one operation examines and puts at most, to keep it short: the project
// does nothing else meanwhile. Runs examined include those already archived.
const PASS_SCAN = 200;
const PASS_RUNS = 50;
const PASS_BYTES = 8 * 1024 * 1024;

// The most a run's bundle may be, by the size of its JSON. A bigger run stays
// hot: building, putting and reading back its bundle each hold all of it in
// memory, and the project does nothing else meanwhile. It's read a page at a
// time, so finding one too big costs no more than this.
const MAX_BUNDLE_BYTES = 8 * 1024 * 1024;
const BUNDLE_PAGE = 100;
// What `archiving` holds for a run found too big, so that later walks pass over
// it rather than reading it again. A digest is never this.
const OVERSIZE = "oversize";

// How much of fetched bundles is kept, by the size of their JSON, which they
// take several times over once parsed.
const CACHE_BYTES = 16 * 1024 * 1024;
// A fetch that hasn't come back in this long is asked for again.
const FETCH_RETRY_MS = 30_000;

const MAX_PARAMS = 100;

// The run-history tables, in the order they're imported: a step before its
// executions. Each is read in primary key order.
const TABLES = [
  { name: "steps", order: "number" },
  { name: "executions", order: "step, attempt" },
  { name: "execution_dependencies", order: "step, attempt, dependency" },
  { name: "execution_waits", order: "step, attempt, dependency" },
  { name: "inputs", order: "number" },
  { name: "streams", order: "step, idx" },
  { name: "stream_items", order: "step, idx, sequence" },
  { name: "stream_subscriptions", order: "step, attempt, subscription" },
];

interface Table {
  columns: string[];
  rows: SqlValue[][];
}

interface BundleData {
  version: 1;
  run: string;
  tables: { [name: string]: Table };
}

interface Summary {
  digest: string;
  // The type of the run's final result, for the workflow topic.
  outcome: string | null;
}

export class Bundle {
  private readonly objects = new Map<string, SqlRow[]>();

  constructor(
    readonly data: BundleData,
    readonly digest: string,
    readonly size: number,
  ) {}

  // A table's rows as SQL would give them, with the run's id.
  rows(table: string, runId: number): SqlRow[] {
    let rows = this.objects.get(table);
    if (!rows) {
      const { columns, rows: values } = this.data.tables[table] ?? { columns: [], rows: [] };
      rows = values.map((row) => {
        const object: SqlRow = { run_id: runId };
        columns.forEach((column, i) => (object[column] = row[i]!));
        return object;
      });
      this.objects.set(table, rows);
    }
    return rows;
  }
}

// Recently used bundles. Losing it only means fetching them again.
export class Bundles {
  private readonly entries = new Map<string, Bundle>();
  private bytes = 0;

  get(run: string): Bundle | undefined {
    const bundle = this.entries.get(run);
    if (bundle) {
      this.entries.delete(run);
      this.entries.set(run, bundle);
    }
    return bundle;
  }

  put(run: string, bundle: Bundle): void {
    this.delete(run);
    this.entries.set(run, bundle);
    this.bytes += bundle.size;
    for (const [oldest, evicted] of this.entries) {
      if (this.bytes <= CACHE_BYTES || this.entries.size <= 1) break;
      this.entries.delete(oldest);
      this.bytes -= evicted.size;
    }
  }

  delete(run: string): void {
    const bundle = this.entries.get(run);
    if (!bundle) return;
    this.entries.delete(run);
    this.bytes -= bundle.size;
  }
}

const summary = (archived: string) => JSON.parse(archived) as Summary;

// How an archived run ended, from its summary.
export const archivedOutcome = (archived: string) => summary(archived).outcome;

// The bundle for an archived run, if it's loaded and is the one archived.
export function loadedBundle(state: State, run: string, archived: string): Bundle | undefined {
  const bundle = state.bundles.get(run);
  return bundle?.digest === summary(archived).digest ? bundle : undefined;
}

// Building

// The bundle, or null if it would be over the limit. What's read is counted as
// it goes, roughly, so that a run far over it is given up on early.
function bundleOf(state: State, runId: number, run: string): string | null {
  const tables: { [name: string]: Table } = {};
  let bytes = 0;
  for (const { name, order } of TABLES) {
    let table: Table | undefined;
    for (let offset = 0; ; offset += BUNDLE_PAGE) {
      const rows = state.sql.all<SqlRow>(
        `SELECT * FROM ${name} WHERE run_id = ? ORDER BY ${order} LIMIT ? OFFSET ?`,
        runId,
        BUNDLE_PAGE,
        offset,
      );
      if (rows.length > 0 && !table) {
        table = { columns: Object.keys(rows[0]!).filter((column) => column !== "run_id"), rows: [] };
      }
      for (const row of rows) {
        const values = table!.columns.map((column) => row[column]!);
        for (const value of values) bytes += typeof value === "string" ? value.length : 8;
        if (bytes > MAX_BUNDLE_BYTES) return null;
        table!.rows.push(values);
      }
      if (rows.length < BUNDLE_PAGE) break;
    }
    if (table) tables[name] = table;
  }
  const data: BundleData = { version: 1, run, tables };
  const body = JSON.stringify(data);
  return body.length > MAX_BUNDLE_BYTES ? null : body;
}

// The runs that something live names, from memory: parked calls and stream
// subscriptions, and whoever's making them. Memory has all of these, as they're
// loaded from SQL on every wake.
function liveRuns(state: State): Set<string> {
  const runs = new Set<string>();
  const add = (id: string) => runs.add(id.split(/[:/]/)[0]!);
  for (const id of state.waiting.keys()) add(id);
  for (const id of state.callers.keys()) add(id);
  for (const id of state.subscribers.keys()) add(id);
  for (const id of state.subscriptions.keys()) add(id);
  for (const id of state.streamWaiting.keys()) add(id);
  return runs;
}

const waitedOn = `SELECT 1 AS found FROM execution_waits
  WHERE dependency >= ? AND dependency < ? LIMIT 1`;

// Nothing of it is unfinished or waiting, and nothing is waiting on it. A
// spawned run's parent waits on it, and so does anything handed off to it.
function settled(state: State, runId: number, run: string, live: Set<string>): boolean {
  const { sql } = state;
  if (live.has(run)) return false;
  const found = (query: string, ...params: SqlValue[]) => !!sql.get(query, ...params);
  return !(
    found(
      "SELECT 1 AS found FROM executions WHERE run_id = ? AND completed_at IS NULL LIMIT 1",
      runId,
    ) ||
    found("SELECT 1 AS found FROM execution_waits WHERE run_id = ? LIMIT 1", runId) ||
    found("SELECT 1 AS found FROM stream_subscriptions WHERE run_id = ? LIMIT 1", runId) ||
    // Its executions and streams are `<run>:...`, and its inputs `<run>/i...`.
    found(waitedOn, `${run}:`, `${run};`) ||
    found(waitedOn, `${run}/`, `${run}0`)
  );
}

// Step one: put the bundle, and note what was put. Or, for a run too big, note
// that instead. What it cost, and whether anything was put.
function begin(state: State, runId: number, run: string): { bytes: number; put: boolean } {
  const body = bundleOf(state, runId, run);
  if (body === null) {
    state.sql.run("UPDATE runs SET archiving = ? WHERE id = ?", OVERSIZE, runId);
    return { bytes: MAX_BUNDLE_BYTES, put: false };
  }
  state.sql.run("UPDATE runs SET archiving = ? WHERE id = ?", sha256(body), runId);
  state.putting.add(run);
  state.effects.push({ type: "coldPut", key: run, body });
  return { bytes: body.length, put: true };
}

// Step two: the put has been confirmed, or has failed.
export function stored(state: State, run: string, ok: boolean): void {
  const { sql } = state;
  state.putting.delete(run);
  const row = sql.get<{ id: number; archiving: string | null }>(
    "SELECT id, archiving FROM runs WHERE external_id = ? AND archived IS NULL",
    run,
  );
  if (!row || row.archiving === null) return;
  const body = ok ? bundleOf(state, row.id, run) : null;
  const unchanged =
    body !== null &&
    sha256(body) === row.archiving &&
    settled(state, row.id, run, liveRuns(state));
  if (!unchanged) {
    sql.run("UPDATE runs SET archiving = NULL WHERE id = ?", row.id);
    return;
  }
  const result = runResult(state, row.id, run);
  const archived: Summary = {
    digest: row.archiving,
    outcome: (result?.["type"] as string | undefined) ?? null,
  };
  touchInputLists(state, row.id);
  for (const { name } of [...TABLES].reverse()) {
    sql.run(`DELETE FROM ${name} WHERE run_id = ?`, row.id);
  }
  sql.run(
    "UPDATE runs SET archiving = NULL, archived = ? WHERE id = ?",
    JSON.stringify(archived),
    row.id,
  );
}

// Choosing

// Not archived, being put, or found too big already.
const candidate = (
  state: State,
  row: { external_id: string; archived: string | null; archiving: string | null },
) => row.archived === null && row.archiving !== OVERSIZE && !state.putting.has(row.external_id);

function readCursor(state: State): number {
  return (
    state.sql.get<{ cursor: number }>("SELECT cursor FROM cold_storage WHERE id = 0")?.cursor ?? 0
  );
}

// One step of a walk through the runs, oldest first, putting those that can go.
// It reads a bounded number of rows, whatever it finds there, so that walking
// past what's already archived is spread across passes rather than being a scan
// of every run. At the end, or at runs too new to go, it starts again from the
// beginning next time, for any that weren't settled when it passed them.
export function archivePass(state: State): { archived: number; wrapped: boolean } {
  const live = liveRuns(state);
  const cutoff = state.now() - IDEMPOTENCY_WINDOW_MS;
  const from = readCursor(state);
  let cursor = from;
  let archived = 0;
  let bytes = 0;
  const rows = state.sql.all<{
    id: number;
    external_id: string;
    created_at: number;
    archived: string | null;
    archiving: string | null;
  }>(
    "SELECT id, external_id, created_at, archived, archiving FROM runs WHERE id > ? ORDER BY id LIMIT ?",
    from,
    PASS_SCAN,
  );
  let wrapped = rows.length < PASS_SCAN;
  for (const row of rows) {
    if (row.created_at > cutoff) {
      wrapped = true;
      break;
    }
    cursor = row.id;
    if (!candidate(state, row)) continue;
    if (!settled(state, row.id, row.external_id, live)) continue;
    const begun = begin(state, row.id, row.external_id);
    bytes += begun.bytes;
    if (begun.put) archived++;
    if (archived >= PASS_RUNS || bytes >= PASS_BYTES) {
      wrapped = false;
      break;
    }
  }
  const next = wrapped ? 0 : cursor;
  if (next !== from) {
    state.sql.run(
      `INSERT INTO cold_storage (id, cursor) VALUES (0, ?)
       ON CONFLICT (id) DO UPDATE SET cursor = excluded.cursor`,
      next,
    );
  }
  return { archived, wrapped };
}

// A forced pass: every settled run, however new, as of when it started. For
// `rotate_epoch`, which is an administrator's request, and what tests use to
// put runs in cold storage. It walks forward once, from the oldest run to the
// newest there was when it started, a batch per operation, so a run it found
// unsettled isn't looked at again until another pass. Where it's got to is in
// SQL, so it carries on after a restart.

function readForced(state: State): { cursor: number; until: number } | null {
  const row = state.sql.get<{ forced_cursor: number | null; forced_until: number | null }>(
    "SELECT forced_cursor, forced_until FROM cold_storage WHERE id = 0",
  );
  return row?.forced_until == null ? null : { cursor: row.forced_cursor ?? 0, until: row.forced_until };
}

function writeForced(state: State, cursor: number | null, until: number | null): void {
  state.sql.run(
    `INSERT INTO cold_storage (id, cursor, forced_cursor, forced_until) VALUES (0, 0, ?, ?)
     ON CONFLICT (id) DO UPDATE SET
       forced_cursor = excluded.forced_cursor, forced_until = excluded.forced_until`,
    cursor,
    until,
  );
}

// Starts a forced pass, from the beginning, and does its first batch.
export function startForced(state: State): void {
  const until = state.sql.get<{ id: number | null }>("SELECT MAX(id) AS id FROM runs")!.id;
  if (until === null) return;
  writeForced(state, 0, until);
  forcedPass(state);
}

// Whether a forced pass is under way, for rebuilding the timer.
export const forcing = (state: State) => readForced(state) !== null;

// One batch of a forced pass, and when the next is due, if there is one.
export function forcedPass(state: State): void {
  const forced = readForced(state);
  if (!forced) {
    state.forcedAt = null;
    return;
  }
  const live = liveRuns(state);
  const rows = state.sql.all<{
    id: number;
    external_id: string;
    archived: string | null;
    archiving: string | null;
  }>(
    "SELECT id, external_id, archived, archiving FROM runs WHERE id > ? AND id <= ? ORDER BY id LIMIT ?",
    forced.cursor,
    forced.until,
    PASS_SCAN,
  );
  let cursor = forced.cursor;
  let archived = 0;
  let bytes = 0;
  for (const row of rows) {
    cursor = row.id;
    if (!candidate(state, row)) continue;
    if (!settled(state, row.id, row.external_id, live)) continue;
    const begun = begin(state, row.id, row.external_id);
    bytes += begun.bytes;
    if (begun.put) archived++;
    if (archived >= PASS_RUNS || bytes >= PASS_BYTES) break;
  }
  const done = cursor >= forced.until || rows.length === 0;
  if (done) writeForced(state, null, null);
  else writeForced(state, cursor, forced.until);
  // Straight away, but as an event of its own, so others get between batches.
  state.forcedAt = done ? null : state.now();
}

const oversize = (state: State) =>
  state.sql.size() > (state.config.archiveThreshold ?? DEFAULT_ARCHIVE_THRESHOLD);

// Looks at the size every so often, and sets the timer for a pass if it's over.
// Nothing is set while it isn't, as setting the timer is a write, and its firing a
// wake.
export function noticeSize(state: State): void {
  const now = state.now();
  if (now - state.sizeReadAt < SIZE_CHECK_INTERVAL_MS) return;
  state.sizeReadAt = now;
  if (state.sizeCheckAt == null && oversize(state)) state.sizeCheckAt = now;
}

// A pass, from the timer, and when the next is due, if one is.
export function checkSize(state: State): void {
  const now = state.now();
  if (!oversize(state)) {
    state.sizeCheckAt = null;
    state.cycleArchived = 0;
    return;
  }
  const { archived, wrapped } = archivePass(state);
  state.cycleArchived += archived;
  // A whole walk that found nothing to archive isn't repeated until the size is
  // next looked at.
  const more = !wrapped || state.cycleArchived > 0;
  if (wrapped) state.cycleArchived = 0;
  state.sizeCheckAt = more ? now + PASS_INTERVAL_MS : null;
}

// Reading

// Which of the runs named are archived, and of those, which have no bundle
// loaded.
export function coldNeeds(
  state: State,
  runs: Iterable<string>,
): { archived: string[]; unloaded: string[] } {
  const names = [...new Set(runs)];
  const archived: string[] = [];
  const unloaded: string[] = [];
  for (let i = 0; i < names.length; i += MAX_PARAMS) {
    const chunk = names.slice(i, i + MAX_PARAMS);
    for (const row of state.sql.all<{ external_id: string; archived: string }>(
      `SELECT external_id, archived FROM runs
       WHERE external_id IN (${chunk.map(() => "?").join(", ")}) AND archived IS NOT NULL`,
      ...chunk,
    )) {
      archived.push(row.external_id);
      if (!loadedBundle(state, row.external_id, row.archived)) unloaded.push(row.external_id);
    }
  }
  return { archived, unloaded };
}

// Asks the host for a bundle, unless it's already been asked recently.
export function fetchBundle(state: State, run: string): void {
  const now = state.now();
  const asked = state.fetching.get(run);
  if (asked !== undefined && now - asked < FETCH_RETRY_MS) return;
  state.fetching.set(run, now);
  state.effects.push({ type: "coldGet", key: run });
}

// A fetched bundle, kept if it's what was archived. Whether it was.
export function loaded(state: State, run: string, body: string | null): boolean {
  state.fetching.delete(run);
  if (body === null) return false;
  const row = state.sql.get<{ archived: string | null }>(
    "SELECT archived FROM runs WHERE external_id = ?",
    run,
  );
  if (!row?.archived) return false;
  const digest = sha256(body);
  if (digest !== summary(row.archived).digest) return false;
  const data = JSON.parse(body) as BundleData;
  if (data.version !== 1) return false;
  state.bundles.put(run, new Bundle(data, digest, body.length));
  return true;
}

// The run a topic is about, if it's about one.
export function runInPath(path: string): string | null {
  return (
    /^workspaces\/[^/]+\/runs\/([^/]+)/.exec(path)?.[1] ??
    /^streams\/([^/:]+):/.exec(path)?.[1] ??
    /^inputs\/([^/]+)\/i\d+$/.exec(path)?.[1] ??
    null
  );
}

// Writing

// Brings an archived run back: its bundle imported into the hot tables, under
// the same id, and the mark cleared. The object in the store is left, to be
// replaced if the run is archived again. False if the bundle isn't loaded.
export function rehydrate(state: State, run: string): boolean {
  const { sql } = state;
  const row = sql.get<{ id: number; archived: string | null }>(
    "SELECT id, archived FROM runs WHERE external_id = ?",
    run,
  );
  if (!row || row.archived === null) return true;
  const bundle = loadedBundle(state, run, row.archived);
  if (!bundle) return false;
  for (const { name } of TABLES) {
    const table = bundle.data.tables[name];
    if (!table) continue;
    const columns = ["run_id", ...table.columns];
    const per = Math.max(1, Math.floor(MAX_PARAMS / columns.length));
    const placeholders = `(${columns.map(() => "?").join(", ")})`;
    for (let i = 0; i < table.rows.length; i += per) {
      const chunk = table.rows.slice(i, i + per);
      sql.run(
        `INSERT INTO ${name} (${columns.join(", ")}) VALUES ${chunk.map(() => placeholders).join(", ")}`,
        ...chunk.flatMap((values) => [row.id, ...values]),
      );
    }
  }
  sql.run("UPDATE runs SET archived = NULL WHERE id = ?", row.id);
  // Hot from now on, so a copy would only go stale.
  state.bundles.delete(run);
  state.topics.resetGroup(run);
  touchInputLists(state, row.id);
  return true;
}

// A workspace lists its inputs from what's hot, so a run's inputs leave its
// workspaces' lists as it's archived, and are back in them once it is.
function touchInputLists(state: State, runId: number): void {
  for (const { workspace_id } of state.sql.all<{ workspace_id: number }>(
    "SELECT DISTINCT workspace_id FROM inputs WHERE run_id = ?",
    runId,
  )) {
    const workspace = state.workspaces.get(workspace_id);
    if (workspace) state.topics.touch(`workspaces/${workspace.externalId}/inputs`);
  }
}
