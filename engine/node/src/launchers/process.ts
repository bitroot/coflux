// Runs workers as processes on the engine's own machine.
//
// What identifies a launched worker is its OS process: its pid, and when that
// process started, as a fingerprint. A worker outlives an engine that's killed,
// and a restarted engine has to tell its workers apart from unrelated
// processes that have since been given the same pid, before it signals one.
//
// A worker's output goes to a file of its own rather than a pipe: a worker
// writing to a pipe whose reader has died is killed for it, so piped workers
// would die with an engine that crashed. A worker this process started is
// supervised, and its exit status is to hand. One from before a restart is
// only a pid, which still answers whether it's alive, and can still be
// stopped, and its output is still in its file. Supervised workers are
// stopped when the engine stops, so that an engine that's shut down cleanly
// doesn't leave them reconnecting to nothing.

import { type ChildProcess, execFile, spawn } from "node:child_process";
import { closeSync, constants as fs, existsSync, mkdirSync, openSync, rmSync, writeFileSync } from "node:fs";
import { access, open, stat } from "node:fs/promises";
import { constants } from "node:os";
import { join, resolve } from "node:path";
import type {
  CheckRequest,
  CheckResult,
  LaunchData,
  LaunchRequest,
  LaunchResult,
  Launcher,
  PollResult,
  StopResult,
  WorkerLauncher,
} from "@coflux/launchers";
import { formatLogs } from "@coflux/launchers";

// How long a worker is given to exit after SIGTERM before SIGKILL.
const STOP_GRACE_MS = 10_000;
// Exit statuses that are the worker doing as it was told: 128 + SIGTERM, and
// 128 + SIGKILL.
const SIGNALLED = new Set([143, 137]);
// How much of the end of a worker's output is read for when it fails.
const OUTPUT_BYTES = 16_384;

interface ProcessData {
  osPid: number;
  started: string | null;
  log: string;
}

interface Child {
  process: ChildProcess;
  log: string;
  status: number | null;
  stopRequested: boolean;
  killTimer: NodeJS.Timeout | null;
  answered: boolean;
}

// That a worker was asked to stop, kept beside its output, so that a process
// that starts later (this engine, restarted, having stopped it as it stopped)
// knows its going was a stop and not a loss.
const stoppedMarker = (log: string) => `${log}.stopped`;

function markStopped(log: string): void {
  try {
    writeFileSync(stoppedMarker(log), "");
  } catch {
    // Without it, the worker's going is taken for a loss.
  }
}

export class ProcessLauncher implements WorkerLauncher {
  private readonly children = new Map<number, Child>();
  // Workers from before a restart that this process has asked to stop, so that
  // their going is a stop rather than a loss. (Also marked beside their output,
  // for a process that starts after this one.)
  private readonly signalled = new Set<string>();
  // Workers from before a restart found still running, by pid, with where
  // their output goes, to be stopped with the rest when this process stops.
  private readonly adopted = new Map<number, string>();

  constructor(
    private readonly cliPath: string,
    // Where workers' output goes.
    private readonly logDir: string,
  ) {}

  // What a worker would be started in, and with.
  async check({ launcher, env, args }: CheckRequest): Promise<CheckResult> {
    const directory = launcher["directory"] as string;
    const isDirectory = await stat(directory).then(
      (s) => s.isDirectory(),
      () => false,
    );
    if (!isDirectory) {
      return { ok: false, error: "launch_process_failed", detail: `There's no directory ${directory}` };
    }
    if (!(await runnable(this.cliPath, directory, workerEnv(env)["PATH"]))) {
      return { ok: false, error: "launch_process_failed", detail: `The CLI ${this.cliPath} can't be run` };
    }
    return { ok: true, detail: `Runs ${this.cliPath} worker ${args.join(" ")} in ${directory}` };
  }

  async launch({ worker, launcher, env, args, onExit }: LaunchRequest): Promise<LaunchResult> {
    const log = join(this.logDir, `${worker}.log`);
    let process: ChildProcess;
    try {
      mkdirSync(this.logDir, { recursive: true });
      const fd = openSync(log, "a");
      try {
        process = spawn(this.cliPath, ["worker", ...args], {
          cwd: launcher["directory"] as string,
          env: workerEnv(env),
          stdio: ["ignore", fd, fd],
        });
      } finally {
        closeSync(fd);
      }
    } catch {
      rmSync(log, { force: true });
      return { ok: false, error: "launch_process_failed" };
    }
    const spawned = await new Promise<boolean>((resolve) => {
      process.once("spawn", () => resolve(true));
      process.once("error", () => resolve(false));
    });
    const pid = process.pid;
    // An exited worker is kept until a poll reports it, so in principle its pid
    // could be handed on first. Refusing to launch is the right answer then:
    // the pool tries again.
    if (!spawned || pid === undefined || this.children.has(pid)) {
      if (spawned) process.kill("SIGKILL");
      rmSync(log, { force: true });
      return { ok: false, error: "launch_process_failed" };
    }
    const child: Child = { process, log, status: null, stopRequested: false, killTimer: null, answered: false };
    this.children.set(pid, child);
    process.on("exit", (code, signal) => {
      child.status = code ?? 128 + (signal ? (constants.signals[signal] ?? 0) : 0);
      if (child.killTimer) clearTimeout(child.killTimer);
      child.killTimer = null;
      if (child.answered) onExit?.();
    });
    const data: ProcessData = { osPid: pid, started: await processStarted(pid), log };
    child.answered = true;
    return { ok: true, data };
  }

  async poll(data: LaunchData): Promise<PollResult> {
    const { osPid, started, log } = data as ProcessData;
    const child = this.children.get(osPid);
    let error: string | null;
    if (child) {
      if (child.status === null) return { status: "running" };
      this.children.delete(osPid);
      // A stop asks for SIGTERM and then SIGKILL, so going from either is what
      // was asked. Any other exit while draining is a crash.
      error =
        child.status === 0 || (child.stopRequested && SIGNALLED.has(child.status))
          ? null
          : `exit_code:${child.status}`;
    } else {
      // Launched before this process started, so how it exited isn't known,
      // only whether it was asked to: by this process, or by one before it.
      if (await this.isWorker(osPid, started)) {
        this.adopted.set(osPid, log);
        return { status: "running" };
      }
      this.adopted.delete(osPid);
      const asked = this.signalled.delete(`${osPid}:${started}`);
      error = asked || (log && existsSync(stoppedMarker(log))) ? null : "process_lost";
    }
    const logs = error && log ? await tail(log) : null;
    if (log) {
      rmSync(log, { force: true });
      rmSync(stoppedMarker(log), { force: true });
    }
    return { status: "exited", error, logs };
  }

  async stop(data: LaunchData, _launcher?: Launcher): Promise<StopResult> {
    const { osPid, started, log } = data as ProcessData;
    const child = this.children.get(osPid);
    if (child) {
      child.stopRequested = true;
      markStopped(child.log);
      if (child.status === null && child.killTimer === null) {
        child.process.kill("SIGTERM");
        // One that ignores SIGTERM is killed, rather than left running with
        // nothing further going to happen to it.
        child.killTimer = setTimeout(() => {
          if (child.status === null) child.process.kill("SIGKILL");
        }, STOP_GRACE_MS);
      }
      return { ok: true };
    }
    if (await this.isWorker(osPid, started)) {
      this.signalled.add(`${osPid}:${started}`);
      if (log) markStopped(log);
      try {
        process.kill(osPid, "SIGTERM");
      } catch {
        // Gone already, which is what was asked for.
      }
    }
    return { ok: true };
  }

  // Whether the pid is still the process that was launched: alive, and
  // started when that one did. Where the start can't be read, the pid stands
  // alone.
  private async isWorker(pid: number, started: string | null): Promise<boolean> {
    return alive(pid) && (await processStarted(pid)) === started;
  }

  // Asks every worker this process is watching to leave, marking each as
  // asked, so that when this engine starts again they're found to have been
  // stopped rather than lost. One adopted from before a restart was the
  // worker as of its last poll, a few seconds ago.
  stopAll(): void {
    for (const child of this.children.values()) {
      if (child.status !== null) continue;
      markStopped(child.log);
      child.process.kill("SIGTERM");
    }
    for (const [pid, log] of this.adopted) {
      markStopped(log);
      try {
        process.kill(pid, "SIGTERM");
      } catch {
        // Gone already.
      }
    }
  }
}

// The engine's environment, less its own settings (its secret among them),
// with what the worker needs on top.
// Whether there's a command to run, looked for as `spawn` does: a bare name on
// the path, and a path from the directory it would be run in.
async function runnable(command: string, directory: string, path = "/usr/bin:/bin"): Promise<boolean> {
  const candidates = command.includes("/")
    ? [resolve(directory, command)]
    : path.split(":").map((entry) => resolve(directory, entry, command));
  for (const candidate of candidates) {
    try {
      await access(candidate, fs.X_OK);
      if ((await stat(candidate)).isFile()) return true;
    } catch {
      // Not there, or not to be run.
    }
  }
  return false;
}

function workerEnv(env: { [name: string]: string }): NodeJS.ProcessEnv {
  const inherited = Object.fromEntries(
    Object.entries(process.env).filter(([name]) => !name.startsWith("COFLUX_")),
  );
  return { ...inherited, ...env };
}

async function tail(path: string): Promise<string | null> {
  try {
    const file = await open(path, "r");
    try {
      const { size } = await file.stat();
      const length = Math.min(size, OUTPUT_BYTES);
      const buffer = Buffer.alloc(length);
      await file.read(buffer, 0, length, size - length);
      return formatLogs(buffer.toString("utf8"));
    } finally {
      await file.close();
    }
  } catch {
    return null;
  }
}

function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === "EPERM";
  }
}

// When the process started, which tells it apart from a later one given its
// pid. `ps` reports this on Linux and macOS; null where it can't be read.
function processStarted(pid: number): Promise<string | null> {
  return new Promise((resolve) => {
    execFile("ps", ["-o", "lstart=", "-p", String(pid)], (error, stdout) => {
      const value = error ? "" : stdout.trim();
      resolve(value === "" ? null : value);
    });
  });
}
