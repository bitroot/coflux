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
  // A service token, by external id, has been revoked. The engine closes the
  // connections it knows were opened with it. This is for those a host holds
  // apart from the engine, as it does for the data plane.
  | { type: "revoke"; token: string }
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
  | { type: "coldGet"; key: string }
  // Launchers: what starts, watches and stops the workers a pool asks for.
  // Each is asynchronous, and ends with a call back into the engine, as an
  // operation of its own. `worker` is the worker's external id throughout, and
  // `launcher` is the pool's launcher configuration as it is now, with the
  // secrets it names resolved (see `Launcher`): it's for one call, and must
  // not be logged or kept.
  //
  // - `launch` starts a worker that runs `coflux worker <args>` with `env`
  //   added to its environment, then calls `engine.launched(worker, result)`.
  //   The result's `data` is whatever the launcher needs to find the worker
  //   again. The engine keeps it and hands it back with every poll and stop,
  //   so it must mean the same to a host that has restarted since. If
  //   `launched` returns false, the worker is no longer wanted, and the host
  //   stops it itself, with the launcher it launched it with.
  // - `poll` asks whether the worker is still there, then calls
  //   `engine.polled(worker, result)`.
  // - `stop` asks the launcher to stop the worker, then calls
  //   `engine.stopped(worker, result)`. A stop that's accepted isn't a worker
  //   that's gone: a poll is what says that.
  //
  // A host that learns a worker has exited without being asked may call
  // `engine.workerExited(worker)`, to have it polled straight away.
  //
  // A result that never arrives is survivable, which is what makes losing
  // memory (or the host) safe. A launch that never lands is given up on once
  // its session's activation timeout has passed; an unanswered poll or stop
  // is asked again.
  | {
      type: "launch";
      worker: string;
      pool: string;
      launcher: Launcher;
      env: { [name: string]: string };
      args: string[];
    }
  | { type: "poll"; worker: string; launcher: Launcher; data: LaunchData }
  | { type: "stop"; worker: string; launcher: Launcher; data: LaunchData };

// What a launcher keeps about a worker, as JSON.
export type LaunchData = unknown;

// A pool's launcher configuration, as the API gives it back (`type`, `image`,
// `region`...), with the values of the secrets it names: `token` for
// `tokenSecret`, `credentials` for `credentialsSecrets`, and `envSecrets`
// merged into `env`. And with whom it's for, as `subject`: the workspace and
// the pool, which a host with an identity of its own (see `identityIssuer`)
// vouches for in the tokens it signs.
export interface Launcher {
  type: string;
  token?: string;
  credentials?: { accessKeyId: string; secretAccessKey: string; sessionToken?: string };
  subject?: string;
  [field: string]: unknown;
}

// `expiresAt` is when the worker will be ended whatever it's doing, if the
// launcher knows (a Lambda invocation's timeout, measured from `launchedAt`).
// A failure is a code beginning `launch_`, with what the launcher was told,
// if anything, as `detail`. `launch_throttled` holds the pool back briefly,
// rather than counting as a failure.
export type LaunchResult =
  | { ok: true; data: LaunchData; launchedAt?: number; expiresAt?: number | null }
  | { ok: false; error: string; detail?: string | null };

// What a pool's launcher is checked with: its config with its secrets' values,
// and the environment and arguments a worker would be launched with, less a
// session to connect with.
export interface CheckRequest {
  pool: string;
  launcher: Launcher;
  env: { [name: string]: string };
  args: string[];
}

// What a launcher found, asked whether it could launch for a pool without
// launching: that it could, with what it would launch (the image, the task
// definition) as `detail`, or the error a launch would fail with, coded as one
// would be.
export type CheckResult =
  | { ok: true; detail?: string | null }
  | { ok: false; error: string; detail?: string | null };

// A worker that has exited says why, with null for a clean exit, and the tail
// of its output. One still running can say what it's waiting on, if anything
// (a pod that can't be scheduled), as `detail`. A launcher that couldn't find
// out says why not.
export type PollResult =
  | { status: "running"; detail?: string | null }
  | { status: "exited"; error: string | null; logs: string | null }
  | { status: "failed"; reason: string };

export type StopResult = { ok: true } | { ok: false; error: string };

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
