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
  | { type: "wakeAt"; at: number | null };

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
