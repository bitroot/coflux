import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";

// Holds a data directory for one engine, as each keeps what it's running in
// memory, and two would each give out the same work. SQLite's own lock on a
// database of its own does it, as Node has no file locks: the operating system
// lets go of it if the process dies. Like SQLite, it relies on the filesystem
// having locks that work, which not every network one does.
export function lockDirectory(dir: string): () => void {
  mkdirSync(dir, { recursive: true });
  const db = new DatabaseSync(join(dir, "engine.lock"));
  try {
    // Nothing's written, so there's nothing to keep a journal of.
    db.exec("PRAGMA journal_mode = MEMORY");
    db.exec("BEGIN EXCLUSIVE");
  } catch (error) {
    db.close();
    if ((error as { errcode?: number }).errcode !== SQLITE_BUSY) throw error;
    throw new Error(`another engine is using the data directory ${dir}`, { cause: error });
  }
  return () => db.close();
}

const SQLITE_BUSY = 5;
