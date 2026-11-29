// Bringing a project over from the Elixir server, the first time the engine
// starts on its data directory. The old files are left where they are, and the
// new ones are written beside them under temporary names and renamed into place
// at the end, the engine's database last, so a migration that fails or is
// interrupted leaves nothing behind but files the next attempt replaces.

import { existsSync, renameSync, rmSync } from "node:fs";
import { join } from "node:path";
import { migrate, migrations } from "@coflux/core";
import { NodeSql } from "../sql.ts";
import {
  migrateCatalog,
  migrateManifests,
  migratePools,
  migrateSecrets,
  migrateTokens,
  migrateWorkers,
  migrateWorkspaces,
} from "./config.ts";
import { Epoch } from "./epoch.ts";
import { findOld } from "./old.ts";
import { type Collected, listRuns, RunMigrator } from "./runs.ts";
import { settleHandoffs, settleUnfinished, storeCache } from "./settle.ts";
import { migrateTelemetry } from "./telemetry.ts";

// Runs per transaction: enough to be quick, few enough that the write-ahead log
// doesn't grow without bound on a large project.
const RUNS_PER_TRANSACTION = 500;

export interface MigrationOptions {
  // How long logs and metrics are kept for, if not for ever.
  retentionMs: number | null;
  now?: number;
  log?: (message: string) => void;
}

export interface MigrationReport {
  workspaces: number;
  manifests: number;
  pools: string[];
  tokens: number;
  secrets: number;
  catalog: number;
  runs: number;
  failed: { run: string; error: string }[];
  assets: number;
  assigned: number;
  waiting: number;
  // Unfinished, but left behind in an older epoch, so ended as abandoned.
  stranded: number;
  workers: number;
  // Launched by the Elixir server and still running, as far as it knew.
  activeWorkers: number;
  cache: number;
  messages: number;
  points: number;
}

export function needsMigration(dir: string): boolean {
  return !existsSync(join(dir, "engine.sqlite")) && findOld(dir) !== null;
}

function removeDatabase(path: string): void {
  for (const suffix of ["", "-wal", "-shm"]) rmSync(`${path}${suffix}`, { force: true });
}

export function migrateProject(dir: string, options: MigrationOptions): MigrationReport {
  const old = findOld(dir);
  if (!old) throw new Error(`no data to migrate in ${dir}`);
  const now = options.now ?? Date.now();
  const log = options.log ?? (() => {});
  const enginePath = join(dir, "engine.sqlite");
  const telemetryPath = join(dir, "telemetry.sqlite");
  const engineTemp = `${enginePath}.migrating`;
  const telemetryTemp = `${telemetryPath}.migrating`;
  removeDatabase(engineTemp);
  removeDatabase(telemetryTemp);

  const epochs = old.epochs.map((path) => new Epoch(path));
  for (const epoch of epochs) epoch.others = epochs.filter((e) => e !== epoch).reverse();
  const sql = new NodeSql(engineTemp);
  try {
    migrate(sql, migrations);
    const active = epochs.at(-1)!;
    const report = sql.transaction((): MigrationReport => {
      const workspaces = migrateWorkspaces(sql, epochs);
      return {
        workspaces: workspaces.size,
        manifests: migrateManifests(sql, epochs, workspaces),
        pools: migratePools(sql, epochs, workspaces),
        tokens: migrateTokens(sql, active, old.admin),
        secrets: migrateSecrets(sql, old.admin),
        catalog: migrateCatalog(sql, active, workspaces),
        runs: 0,
        failed: [],
        assets: 0,
        assigned: 0,
        waiting: 0,
        stranded: 0,
        workers: 0,
        activeWorkers: 0,
        cache: 0,
        messages: 0,
        points: 0,
      };
    });
    const workspaces = new Map(
      sql
        .all<{ id: number; external_id: string }>("SELECT id, external_id FROM workspaces")
        .map((w) => [w.external_id, w.id]),
    );
    log(
      `${report.workspaces} workspaces, ${report.manifests} manifests, ${report.pools.length} pools, ` +
        `${report.tokens} tokens, ${report.secrets} secrets, ${report.catalog} catalog versions`,
    );

    // Assets aren't any one run's, so they all come across, whichever epoch
    // they're in. An asset that's in more than one is the same asset, so it's
    // only read from the first.
    sql.transaction(() => {
      for (const epoch of epochs) {
        for (const { id, external_id, at } of epoch.db.all<{
          id: number;
          external_id: string;
          at: number | null;
        }>(
          `SELECT a.id, a.external_id,
             (SELECT MIN(created_at) FROM execution_assets WHERE asset_id = a.id) AS at
           FROM assets a`,
        )) {
          if (sql.get("SELECT 1 AS found FROM assets WHERE external_id = ?", external_id)) continue;
          const asset = epoch.asset(id);
          sql.run(
            `INSERT INTO assets (external_id, name, entries, total_count, total_size, created_at)
             VALUES (?, ?, ?, ?, ?, ?)`,
            asset.externalId,
            asset.name,
            JSON.stringify(asset.entries),
            asset.totalCount,
            asset.totalSize,
            at ?? now,
          );
          report.assets++;
        }
        epoch.forget();
      }
    });

    // A run is taken from the newest epoch that has it: rotation copied runs
    // that were still going into the next epoch, and anything it referred to.
    const newest = new Map<string, { epoch: Epoch; createdAt: number }>();
    for (const epoch of epochs) {
      for (const { externalId, createdAt } of listRuns(epoch)) {
        newest.set(externalId, { epoch, createdAt });
      }
    }
    // Oldest first, as the archiver walks them.
    const runs = [...newest].sort(([, a], [, b]) => a.createdAt - b.createdAt);
    log(`${runs.length} runs in ${epochs.length} epoch${epochs.length === 1 ? "" : "s"}`);
    const published = new Map<string, number[]>();
    for (const { id, executionId } of sql.all<{ id: number; executionId: string }>(
      "SELECT id, published_by AS executionId FROM catalog_versions WHERE published_by IS NOT NULL ORDER BY id",
    )) {
      let ids = published.get(executionId);
      if (!ids) published.set(executionId, (ids = []));
      ids.push(id);
    }
    const collected: Collected = { handoffs: [], unfinished: [], stranded: 0 };
    const migrator = new RunMigrator(sql, workspaces, published, collected, now);
    for (let i = 0; i < runs.length; i += RUNS_PER_TRANSACTION) {
      sql.transaction(() => {
        for (const [externalId, { epoch }] of runs.slice(i, i + RUNS_PER_TRANSACTION)) {
          const before = {
            handoffs: collected.handoffs.length,
            unfinished: collected.unfinished.length,
            stranded: collected.stranded,
          };
          try {
            sql.transaction(() => migrator.migrate(epoch, externalId, epoch !== active));
            report.runs++;
          } catch (error) {
            collected.handoffs.length = before.handoffs;
            collected.unfinished.length = before.unfinished;
            collected.stranded = before.stranded;
            report.failed.push({ run: externalId, error: (error as Error).message });
          }
        }
      });
      for (const epoch of epochs) epoch.forget();
      if (runs.length > RUNS_PER_TRANSACTION) log(`${Math.min(i + RUNS_PER_TRANSACTION, runs.length)} runs`);
    }

    report.stranded = collected.stranded;
    sql.transaction(() => {
      settleHandoffs(sql, collected.handoffs);
      report.cache = storeCache(sql);
      Object.assign(report, settleUnfinished(sql, collected.unfinished, workspaces, now));
      const { workers, active } = migrateWorkers(sql, epochs, workspaces, now);
      report.workers = workers;
      report.activeWorkers = active;
    });

    const telemetry = new NodeSql(telemetryTemp);
    try {
      const cutoff = options.retentionMs === null ? 0 : now - options.retentionMs;
      Object.assign(report, migrateTelemetry(telemetry, old.logs, old.metrics, cutoff, now));
    } finally {
      telemetry.close();
    }
    sql.close();

    // The engine's database is what says a project has been migrated, so it goes
    // in last. A telemetry database from a fresh start is replaced.
    removeDatabase(telemetryPath);
    renameSync(telemetryTemp, telemetryPath);
    renameSync(engineTemp, enginePath);
    return report;
  } catch (error) {
    try {
      sql.close();
    } catch {
      // Already closed.
    }
    removeDatabase(engineTemp);
    removeDatabase(telemetryTemp);
    throw error;
  } finally {
    for (const epoch of epochs) epoch.close();
  }
}
