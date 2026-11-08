// Everything the engine needs from where it's running. The engine package has
// no host's types available, so this file is the whole boundary.

export type SqlValue = null | number | string | Uint8Array;
export type SqlRow = Record<string, SqlValue>;

export interface Sql {
  // Runs a single statement.
  all<T = SqlRow>(sql: string, ...params: SqlValue[]): T[];
  get<T = SqlRow>(sql: string, ...params: SqlValue[]): T | undefined;
  run(sql: string, ...params: SqlValue[]): void;

  // Runs a script of statements with no parameters, for migrations.
  script(sql: string): void;

  // Atomic. Rolls back if `fn` throws, and may be nested: an inner rollback
  // leaves the outer transaction intact.
  transaction<T>(fn: () => T): T;

  // Bytes the database holds, not counting pages SQLite has freed but kept:
  // cold storage starts when this passes a threshold, and has to see it fall
  // as runs are archived.
  size(): number;

  // Rows written so far, where the host can tell. Null where it can't.
  rowsWritten(): number | null;
}

export type ConnId = string;

// What a connection is, in a form that survives hibernation with it. Kept
// small, as a host may limit its size.
export type Attachment = unknown;

export interface Connection {
  id: ConnId;
  attachment: Attachment;
}

export type Effect =
  | { type: "send"; conn: ConnId; frame: string }
  | { type: "close"; conn: ConnId; code: number; reason: string }
  | { type: "attach"; conn: ConnId; attachment: Attachment }
  // There's one timer, set for the earliest deadline. Null clears it.
  | { type: "wakeAt"; at: number | null }
  // Cold storage: an object store holding settled runs, one object per run,
  // named by a key that's the run's external id. The host scopes keys to the
  // project. Both are asynchronous, and each ends with a call back into the
  // engine, which is an operation of its own like any other:
  //
  // - `coldPut` writes `body` under `key`, replacing anything there, and
  //   atomically: a reader gets the old object or the new one, never part of
  //   one. Then it calls `engine.coldStored(key, ok)`, with false if the write
  //   failed. A key can be put again, with the same body or a newer one.
  // - `coldGet` reads `key`, then calls `engine.coldLoaded(key, body)`, with
  //   null if there's no such object or the read failed.
  //
  // Every get must be answered, as messages are held until it is. A put whose
  // answer never comes is only slow: the run stays hot, and is put again
  // later. An engine waiting on either should stay loaded: losing memory loses
  // the messages held for a get, and those workers' connections are closed as
  // the engine reloads, so that they send them again. Topic subscriptions held
  // for a get are lost with memory, unanswered, until the client reconnects.
  //
  // A host may wait for the puts a request started before answering it, as
  // the Node host does, so that the effect of `rotate_epoch` is immediate.
  | { type: "coldPut"; key: string; body: string }
  | { type: "coldGet"; key: string };

export interface Host {
  sql: Sql;
  now(): number;
  random(bytes: number): Uint8Array;

  // The sockets the host is holding. These can outlive the engine's memory
  // across hibernation.
  connections(): Connection[];

  // Called once an operation's transaction has committed, never during it.
  dispatch(effects: Effect[]): void;
}
