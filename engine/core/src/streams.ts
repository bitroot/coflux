// Streams: what a step produces item by item, getting those items to the
// executions reading them, and backpressure both ways.
//
// A stream belongs to its step, not to an attempt: one that suspends leaves its
// streams paused, and the attempt that resumes the step carries on with them.
// Every other way an attempt ends closes them. Items and closures are history,
// in `streams` and `stream_items`.
//
// What's live is each consumer's subscription and each producer's credit. A
// host can drop the engine's memory with sockets open, and a worker that's still
// connected re-sends nothing, so both are rebuilt from SQL:
//
// - A subscription is a row, written when it starts, but not for every item
//   or acknowledgement. Delivery is greedy (as much as the window allows,
//   whenever anything changes), so where its cursor has got to follows from
//   where it was last written and what's in the stream since, and `load`
//   replays it. The row is only rewritten when delivery runs further ahead of
//   the acknowledgements it holds than the window, as replaying would then
//   stop short, or when a stride has skipped a page of items, so that replaying
//   stays short. Acknowledgements since then are lost with memory, and taken to
//   have caught up: at worst a consumer is sent up to one window more than it
//   asked for, once per wake, which is better than a consumer that's caught up
//   waiting for credit nobody remembers it has. Items are never sent twice,
//   as the adapter doesn't expect duplicates.
// - A producer's credit is a cache, rebuilt from the stream on first use. What
//   was granted but not used is forgotten, so the rebuilt grant starts from
//   what's been produced, and can run ahead of `buffer` by that much, once.
//
// A dropped connection is different: the CLI re-subscribes with its own
// counts, which are exact, and they replace the engine's.

import type { Key } from "./lifecycle.ts";
import { executionKey, recordDependency, resolved } from "./lifecycle.ts";
import { type RunRows, type StreamRow, runRows } from "./runrows.ts";
import type { Session, State } from "./state.ts";
import type { Json } from "./topics.ts";
import { type Stored, formatValue, wireValue } from "./values.ts";

// For an adapter that doesn't say how many items it'll hold.
const DEFAULT_PREFETCH = 16;
// How many items one read takes, when a stride may skip most of them.
const PAGE = 1024;
// How many of a stream's latest items its topic carries.
const TAIL_SIZE = 200;

export interface Stride {
  start: number;
  stop: number | null;
  step: number;
}

interface Location {
  runId: number;
  run: string;
  step: number;
  idx: number;
}

export interface Subscription {
  consumer: string;
  key: Key;
  id: number;
  stream: string;
  at: Location;
  stride: Stride | null;
  prefetch: number;
  // The next sequence to look at, and counts as the consumer would give them.
  cursor: number;
  delivered: number;
  acked: number;
  ackedSeq: number;
  // What the row holds: the acknowledgements replaying would be held to, and
  // the cursor it would start from.
  savedAcked: number;
  savedCursor: number;
  // A closure to pass on once everything up to `head` has been sent.
  closing: { reason: string; error: Json; head: number } | null;
}

export interface Producer {
  execution: string;
  idx: number;
  buffer: number;
  // Credit given so far, in sequence space.
  granted: number;
  // The head when it registered, which pre-warming counts from.
  base: number;
}

// [attempt, buffer, timeoutMs, head when it registered]
type Registration = [number, number | null, number | null, number];

export const streamId = (run: string, step: number, idx: number) => `${run}:${step}_${idx}`;

const STREAM_ID = /^([^:]+):(\d+)_(\d+)$/;
const WAIT = /^([^:]+:\d+_\d+)@(\d+)$/;

// What an execution waits on, as `execution_waits` and parked calls name it:
// the stream reaching a sequence, or closing.
export const waitKey = (stream: string, sequence: number) => `${stream}@${sequence}`;

export function parseWait(id: string): { stream: string; sequence: number } | null {
  const match = WAIT.exec(id);
  return match ? { stream: match[1]!, sequence: Number(match[2]) } : null;
}

export const isStreamWait = (id: string) => WAIT.test(id);

const registrations = (row: StreamRow) => JSON.parse(row.registrations) as Registration[];

function locate(state: State, stream: string): Location | undefined {
  const match = STREAM_ID.exec(stream);
  if (!match) return undefined;
  const row = state.sql.get<{ id: number }>(
    "SELECT id FROM runs WHERE external_id = ? AND archived IS NULL",
    match[1]!,
  );
  return row && { runId: row.id, run: match[1]!, step: Number(match[2]), idx: Number(match[3]) };
}

function streamRow(state: State, at: Location): StreamRow | undefined {
  return state.sql.get<StreamRow>(
    "SELECT * FROM streams WHERE run_id = ? AND step = ? AND idx = ?",
    at.runId,
    at.step,
    at.idx,
  );
}

function stepStreams(state: State, key: { runId: number; step: number }): StreamRow[] {
  return state.sql.all<StreamRow>(
    "SELECT * FROM streams WHERE run_id = ? AND step = ? ORDER BY idx",
    key.runId,
    key.step,
  );
}

// The highest sequence in the stream, or -1 for none.
function headOf(state: State, at: Location): number {
  const row = state.sql.get<{ sequence: number }>(
    `SELECT sequence FROM stream_items WHERE run_id = ? AND step = ? AND idx = ?
     ORDER BY sequence DESC LIMIT 1`,
    at.runId,
    at.step,
    at.idx,
  );
  return row?.sequence ?? -1;
}

function runningOn(state: State, execution: string): Session | undefined {
  for (const session of state.sessions.values()) {
    if (session.running.has(execution)) return session;
  }
  return undefined;
}

function commandTo(state: State, execution: string, command: string, params: Json[]): void {
  const conn = runningOn(state, execution)?.conn;
  if (conn) state.command(conn, command, params);
}

const isCount = (value: Json | undefined, min: number): value is number =>
  typeof value === "number" && Number.isInteger(value) && value >= min;

interface StoredError {
  type: string;
  message: string;
  frames: { file: string; line: number; name: string; code: string }[];
}

function parseError(value: Json): StoredError {
  const [type, message, frames] = value as [string, string, [string, number, string, string][]];
  return {
    type,
    message,
    frames: (frames ?? []).map(([file, line, name, code]) => ({ file, line, name, code })),
  };
}

// As a consumer is told it: frames as tuples.
function wireError(error: StoredError | null): Json {
  if (!error) return null;
  return {
    type: error.type,
    message: error.message,
    frames: error.frames.map((f) => [f.file, f.line, f.name, f.code]),
  };
}

function touch(state: State, at: Location, run = true): void {
  if (run) state.touchStep(at.run, at.step);
  state.topics.touch(`streams/${streamId(at.run, at.step, at.idx)}`);
}

// Producing

// An execution declares its k-th stream (`position`): either the paused one at
// that position, left by the attempt it resumes, or a new one with the step's
// next index. The reply says where to number from.
export function register(state: State, conn: string, requestId: number, params: Json[]): void {
  const [id, position, buffer = null, timeoutMs = null] = params as [
    string,
    Json,
    Json | undefined,
    Json | undefined,
  ];
  const valid =
    isCount(position, 0) &&
    (buffer === null || isCount(buffer, 0)) &&
    (timeoutMs === null || isCount(timeoutMs, 1));
  if (!valid) return state.close(conn, "protocol_error");
  const key = executionKey(state, id)!;
  const execution = state.sql.get<{ workspace_id: number; completed_at: number | null }>(
    `SELECT workspace_id, completed_at FROM executions
     WHERE run_id = ? AND step = ? AND attempt = ?`,
    key.runId,
    key.step,
    key.attempt,
  );
  if (!execution) return state.close(conn, "execution_invalid");
  if (execution.completed_at !== null) {
    return state.send(conn, [3, requestId, "execution_completed"]);
  }

  const rows = stepStreams(state, key);
  const at = (idx: number): Location => ({ runId: key.runId, run: key.run, step: key.step, idx });
  const reply = (idx: number, head: number) =>
    state.send(conn, [2, requestId, { id: streamId(key.run, key.step, idx), index: idx, head }]);

  const mine = rows.find(
    (r) => r.position === position && registrations(r).some(([attempt]) => attempt === key.attempt),
  );
  if (mine) return reply(mine.idx, headOf(state, at(mine.idx)));

  const open = rows.filter(
    (r) =>
      r.position === position && r.workspace_id === execution.workspace_id && r.closed_at === null,
  );
  const paused = open.at(-1);
  let idx: number;
  let head: number;
  if (paused && pausedBySuspend(state, key, paused)) {
    idx = paused.idx;
    head = headOf(state, at(idx));
    state.sql.run(
      "UPDATE streams SET registrations = ? WHERE run_id = ? AND step = ? AND idx = ?",
      JSON.stringify([...registrations(paused), [key.attempt, buffer, timeoutMs, head]]),
      key.runId,
      key.step,
      idx,
    );
  } else {
    idx = rows.reduce((max, r) => Math.max(max, r.idx + 1), 0);
    head = -1;
    state.sql.run(
      `INSERT INTO streams (run_id, step, idx, workspace_id, position, registrations, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
      key.runId,
      key.step,
      idx,
      execution.workspace_id,
      position,
      JSON.stringify([[key.attempt, buffer, timeoutMs, head]]),
      state.now(),
    );
  }
  const stream = streamId(key.run, key.step, idx);
  state.producers.set(
    stream,
    buffer === null ? null : { execution: id, idx, buffer, granted: head + 1, base: head },
  );
  touch(state, at(idx));
  // The reply goes first, so the producer knows the stream before it's given
  // credit for it.
  reply(idx, head);
  refreshDemand(state, stream);
  if (waitCount(state, stream) > 0) commandTo(state, id, "stream_timer_pause", [id, idx, true]);
}

// An open stream is paused if the attempt that last produced into it suspended.
// One whose producer is still live isn't: a recurrent step's next iteration can
// start while the last is still draining.
function pausedBySuspend(state: State, key: Key, row: StreamRow): boolean {
  const [attempt] = registrations(row).at(-1)!;
  const latest = state.sql.get<{ completion_kind: string | null }>(
    "SELECT completion_kind FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    attempt,
  );
  return latest?.completion_kind === "suspended";
}

// Only an execution registered on the stream, and not yet finished, can add to
// it: after a suspend, the one resuming it owns it.
export function append(state: State, conn: string, params: Json[]): void {
  const [id, idx, sequence, value] = params as [string, Json, Json, Json[]];
  if (!isCount(idx, 0) || !isCount(sequence, 0)) return state.close(conn, "protocol_error");
  const key = executionKey(state, id)!;
  const at = { runId: key.runId, run: key.run, step: key.step, idx };
  const row = streamRow(state, at);
  if (!row || row.closed_at !== null || finished(state, key)) return;
  if (!registrations(row).some(([attempt]) => attempt === key.attempt)) return;
  const exists = state.sql.get(
    `SELECT 1 AS found FROM stream_items
     WHERE run_id = ? AND step = ? AND idx = ? AND sequence = ?`,
    key.runId,
    key.step,
    idx,
    sequence,
  );
  if (exists) return;
  state.sql.run(
    `INSERT INTO stream_items (run_id, step, idx, sequence, attempt, value, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?)`,
    key.runId,
    key.step,
    idx,
    sequence,
    key.attempt,
    JSON.stringify(formatValue(value, state)),
    state.now(),
  );
  const stream = streamId(key.run, key.step, idx);
  for (const subscription of [...(state.subscribers.get(stream) ?? [])]) pump(state, subscription);
  refreshDemand(state, stream);
  touch(state, at, false);
  reach(state, stream, sequence);
}

export function closeFromWorker(state: State, conn: string, params: Json[]): void {
  const [id, idx, error, reason] = params as [string, Json, Json, Json | undefined];
  if (!isCount(idx, 0)) return state.close(conn, "protocol_error");
  const key = executionKey(state, id)!;
  const at = { runId: key.runId, run: key.run, step: key.step, idx };
  const row = streamRow(state, at);
  if (!row || row.closed_at !== null || finished(state, key)) return;
  if (reason === "timeout") close(state, at, key.attempt, "timeout", null);
  else if (error) close(state, at, key.attempt, "errored", parseError(error));
  else close(state, at, key.attempt, "complete", null);
}

function finished(state: State, key: Key): boolean {
  const row = state.sql.get<{ completed_at: number | null }>(
    "SELECT completed_at FROM executions WHERE run_id = ? AND step = ? AND attempt = ?",
    key.runId,
    key.step,
    key.attempt,
  );
  return row?.completed_at != null;
}

// Each subscriber is told once it's been sent everything before the close: a
// consumer short of credit may still be behind.
function close(
  state: State,
  at: Location,
  attempt: number,
  reason: string,
  error: StoredError | null,
): void {
  state.sql.run(
    `UPDATE streams SET closed_at = ?, closed_by = ?, reason = ?, error = ?
     WHERE run_id = ? AND step = ? AND idx = ? AND closed_at IS NULL`,
    state.now(),
    attempt,
    reason,
    error && JSON.stringify(error),
    at.runId,
    at.step,
    at.idx,
  );
  const stream = streamId(at.run, at.step, at.idx);
  state.producers.delete(stream);
  const head = headOf(state, at);
  for (const subscription of [...(state.subscribers.get(stream) ?? [])]) {
    subscription.closing = { reason, error: wireError(error), head };
    settle(state, subscription);
  }
  touch(state, at);
  reach(state, stream, null);
}

// Ending an attempt ends the step's open streams in its workspace, including
// ones paused by an earlier attempt, which nothing else would close. A re-run
// that cancels a pending successor ends only what that attempt produced into,
// so that the new attempt can carry on with the rest.
export function endStreams(
  state: State,
  key: Key,
  workspaceId: number,
  reason: string,
  error: Stored | null,
  onlyProduced: boolean,
): void {
  for (const row of stepStreams(state, key)) {
    if (row.closed_at !== null || row.workspace_id !== workspaceId) continue;
    if (onlyProduced && !registrations(row).some(([a]) => a === key.attempt)) continue;
    const at = { runId: key.runId, run: key.run, step: key.step, idx: row.idx };
    close(state, at, key.attempt, reason, error as unknown as StoredError | null);
  }
}

// Whether the attempt still has a stream of its own open. A worker exits only
// once its streams have closed, so one that's finished with one open died
// draining it.
export function producing(state: State, key: Key): boolean {
  return stepStreams(state, key).some(
    (row) => row.closed_at === null && registrations(row).some(([a]) => a === key.attempt),
  );
}

// How the streams the attempt closed went: the first error, and whether any
// timed out.
export function closures(state: State, key: Key): { errored: Stored | null; timedOut: boolean } {
  let errored: Stored | null = null;
  let timedOut = false;
  for (const row of stepStreams(state, key)) {
    if (row.closed_by !== key.attempt) continue;
    if (row.reason === "errored" && !errored) errored = JSON.parse(row.error!) as Stored;
    if (row.reason === "timeout") timedOut = true;
  }
  return { errored, timedOut };
}

// Producer credit

function ensureProducer(state: State, stream: string): Producer | null {
  const cached = state.producers.get(stream);
  if (cached !== undefined) return cached;
  const at = locate(state, stream);
  const row = at && streamRow(state, at);
  // Only an open stream is remembered, as closing it is what forgets it.
  if (!at || !row || row.closed_at !== null) return null;
  const [attempt, buffer, , base] = registrations(row).at(-1)!;
  const producer: Producer | null =
    buffer === null
      ? null
      : {
          execution: `${at.run}:${at.step}:${attempt}`,
          idx: at.idx,
          buffer,
          granted: headOf(state, at) + 1,
          base,
        };
  state.producers.set(stream, producer);
  return producer;
}

// What a producer was owed while its worker was away, as commands to a worker
// that isn't connected are dropped: credit, which counts only what was sent,
// and whether its idle timer is paused.
export function producerResumed(state: State, key: Key): void {
  const execution = `${key.run}:${key.step}:${key.attempt}`;
  for (const row of stepStreams(state, key)) {
    if (row.closed_at !== null || registrations(row).at(-1)![0] !== key.attempt) continue;
    const stream = streamId(key.run, key.step, row.idx);
    refreshDemand(state, stream);
    const paused = waitCount(state, stream) > 0;
    commandTo(state, execution, "stream_timer_pause", [execution, row.idx, paused]);
  }
}

// How far a subscriber has got. With nothing outstanding it's the cursor,
// which counts what a stride skipped; otherwise just past what it's
// acknowledged, which may understate it, erring towards producing less.
function watermark(subscription: Subscription): number {
  return subscription.delivered === subscription.acked
    ? subscription.cursor
    : subscription.ackedSeq + 1;
}

// A producer may run `buffer` items ahead of its slowest subscriber, plus the
// one a subscriber needs in hand before it can acknowledge anything, which is
// what makes a buffer of 0 lockstep rather than deadlock. With no subscribers it
// may pre-warm `buffer` past where it started. A consumer suspended on a
// sequence has no subscription, but needs that item. Credit is never taken back.
function refreshDemand(state: State, stream: string): void {
  const producer = ensureProducer(state, stream);
  if (!producer) return;
  const conn = runningOn(state, producer.execution)?.conn;
  if (!conn) return;
  const subscriptions = state.subscribers.get(stream);
  let target =
    subscriptions && subscriptions.size > 0
      ? Math.min(...[...subscriptions].map(watermark)) + producer.buffer + 1
      : producer.base + 1 + producer.buffer;
  const waited = highestWait(state, stream);
  if (waited !== null) target = Math.max(target, waited + 1);
  if (target <= producer.granted) return;
  state.command(conn, "stream_demand", [
    producer.execution,
    producer.idx,
    target - producer.granted,
  ]);
  producer.granted = target;
}

// Consuming

const validStride = (value: Json | undefined): boolean => {
  if (value === null || value === undefined) return true;
  if (typeof value !== "object" || Array.isArray(value)) return false;
  const { start, stop, step } = value;
  return (
    isCount(start, 0) &&
    (stop === null || stop === undefined || isCount(stop, -Infinity)) &&
    isCount(step, 1)
  );
};

const matches = (stride: Stride | null, sequence: number) =>
  !stride ||
  (sequence >= stride.start &&
    (stride.stop === null || sequence < stride.stop) &&
    (sequence - stride.start) % stride.step === 0);

// Nothing at or past `cursor` can match.
const exhausted = (stride: Stride | null, cursor: number) =>
  stride !== null && stride.stop !== null && cursor >= stride.stop;

export function subscribe(state: State, conn: string, params: Json[]): void {
  const [id, consumer, stream, from, stride, prefetch, progress] = params as [
    number,
    string,
    string,
    Json,
    Json | undefined,
    Json | undefined,
    Json | undefined,
  ];
  if (!isCount(from, 0) || !validStride(stride)) return state.close(conn, "protocol_error");
  const restated =
    progress && typeof progress === "object" && !Array.isArray(progress) &&
    isCount(progress["delivered"], -Infinity) &&
    isCount(progress["acked_count"], -Infinity) &&
    isCount(progress["acked_seq"], -Infinity)
      ? (progress as { delivered: number; acked_count: number; acked_seq: number })
      : null;
  const existing = state.subscriptions.get(consumer)?.get(id);
  // The CLI re-sends a subscription when it reconnects, not knowing whether
  // anything was lost. Its counts are exact, so they replace ours.
  if (existing && !restated) return;
  const key = executionKey(state, consumer)!;
  // Nothing would end a subscription for a consumer that's already finished.
  if (finished(state, key)) return;
  const at = locate(state, stream);
  const row = at && streamRow(state, at);
  if (!at || !row) {
    state.command(conn, "stream_closed", [consumer, id, "stream_not_found", null]);
    return;
  }
  if (existing) forget(state, existing);
  const s = stride as Stride | null | undefined;
  const subscription: Subscription = {
    consumer,
    key,
    id,
    stream,
    at,
    stride: s ? { start: s.start, stop: s.stop ?? null, step: s.step } : null,
    prefetch: isCount(prefetch, 1) ? prefetch : DEFAULT_PREFETCH,
    cursor: from,
    delivered: restated?.delivered ?? 0,
    acked: restated?.acked_count ?? 0,
    ackedSeq: restated?.acked_seq ?? from - 1,
    savedAcked: 0,
    savedCursor: from,
    closing: null,
  };
  state.sql.run(
    `INSERT OR REPLACE INTO stream_subscriptions
       (run_id, step, attempt, subscription, stream, stride, prefetch, cursor, delivered, acked,
        acked_seq)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    key.runId,
    key.step,
    key.attempt,
    id,
    stream,
    subscription.stride && JSON.stringify(subscription.stride),
    subscription.prefetch,
    subscription.cursor,
    subscription.delivered,
    subscription.acked,
    subscription.ackedSeq,
  );
  subscription.savedAcked = subscription.acked;
  index(state, subscription);
  if (row.closed_at !== null) subscription.closing = closingOf(state, at, row);
  pump(state, subscription);
  refreshDemand(state, stream);
  const step = state.sql.get<{ module: string; target: string }>(
    "SELECT module, target FROM steps WHERE run_id = ? AND number = ?",
    at.runId,
    at.step,
  )!;
  recordDependency(state, key, stream, {
    type: "stream",
    streamId: stream,
    module: step.module,
    target: step.target,
  });
}

function closingOf(state: State, at: Location, row: StreamRow): Subscription["closing"] {
  const error = row.error ? (JSON.parse(row.error) as StoredError) : null;
  return { reason: row.reason!, error: wireError(error), head: headOf(state, at) };
}

// Counts are cumulative, so a stale or repeated acknowledgement changes nothing,
// and one can't acknowledge more than was sent.
export function ack(state: State, conn: string, params: Json[]): void {
  const [consumer, id, count, sequence] = params as [string, number, Json, Json];
  if (!isCount(count, -Infinity) || !isCount(sequence, -Infinity)) {
    return state.close(conn, "protocol_error");
  }
  const subscription = state.subscriptions.get(consumer)?.get(id);
  if (!subscription) return;
  subscription.acked = Math.min(Math.max(subscription.acked, count), subscription.delivered);
  subscription.ackedSeq = Math.max(subscription.ackedSeq, sequence);
  pump(state, subscription);
  refreshDemand(state, subscription.stream);
}

export function unsubscribe(state: State, params: Json[]): void {
  const [consumer, id] = params as [string, number];
  const subscription = state.subscriptions.get(consumer)?.get(id);
  if (subscription) drop(state, subscription);
}

// A consumer that's finished has nothing left to read with.
export function dropSubscriptions(state: State, consumer: string): void {
  const subscriptions = state.subscriptions.get(consumer);
  if (!subscriptions) return;
  for (const subscription of [...subscriptions.values()]) drop(state, subscription);
}

function index(state: State, subscription: Subscription): void {
  let byId = state.subscriptions.get(subscription.consumer);
  if (!byId) state.subscriptions.set(subscription.consumer, (byId = new Map()));
  byId.set(subscription.id, subscription);
  let subscribers = state.subscribers.get(subscription.stream);
  if (!subscribers) state.subscribers.set(subscription.stream, (subscribers = new Set()));
  subscribers.add(subscription);
}

function forget(state: State, subscription: Subscription): void {
  const byId = state.subscriptions.get(subscription.consumer);
  byId?.delete(subscription.id);
  if (byId?.size === 0) state.subscriptions.delete(subscription.consumer);
  const subscribers = state.subscribers.get(subscription.stream);
  subscribers?.delete(subscription);
  if (subscribers?.size === 0) state.subscribers.delete(subscription.stream);
}

// Losing a subscriber can only raise what the producer may have, and if it was
// the slowest, nothing else would notice.
function drop(state: State, subscription: Subscription): void {
  forget(state, subscription);
  const { key } = subscription;
  state.sql.run(
    `DELETE FROM stream_subscriptions
     WHERE run_id = ? AND step = ? AND attempt = ? AND subscription = ?`,
    key.runId,
    key.step,
    key.attempt,
    subscription.id,
  );
  refreshDemand(state, subscription.stream);
}

function finishSubscription(
  state: State,
  subscription: Subscription,
  reason: string,
  error: Json,
): void {
  commandTo(state, subscription.consumer, "stream_closed", [
    subscription.consumer,
    subscription.id,
    reason,
    error,
  ]);
  drop(state, subscription);
}

function settle(state: State, subscription: Subscription): void {
  const { closing } = subscription;
  if (closing && subscription.cursor > closing.head) {
    finishSubscription(state, subscription, closing.reason, closing.error);
  }
}

// Sends what the window allows, skipping what the stride doesn't want, which
// costs no credit. Replaying works out where that left the cursor without
// sending anything, which is how a subscription is rebuilt.
function pump(state: State, subscription: Subscription, replaying = false): void {
  const s = subscription;
  for (;;) {
    const credit = s.prefetch - (s.delivered - s.acked);
    if (credit <= 0) break;
    const limit = s.stride ? PAGE : credit;
    const rows = state.sql.all<{ sequence: number; value?: string }>(
      `SELECT sequence${replaying ? "" : ", value"} FROM stream_items
       WHERE run_id = ? AND step = ? AND idx = ? AND sequence >= ?
       ORDER BY sequence LIMIT ?`,
      s.at.runId,
      s.at.step,
      s.at.idx,
      s.cursor,
      limit,
    );
    if (rows.length === 0) break;
    const items: Json[] = [];
    let cursor = s.cursor;
    let stopped = false;
    for (const row of rows) {
      if (exhausted(s.stride, row.sequence)) {
        cursor = row.sequence;
        break;
      }
      if (!matches(s.stride, row.sequence)) {
        cursor = row.sequence + 1;
        continue;
      }
      if (items.length >= credit) {
        cursor = row.sequence;
        stopped = true;
        break;
      }
      items.push(replaying ? null : [row.sequence, wireValue(JSON.parse(row.value!) as Stored)]);
      cursor = row.sequence + 1;
    }
    const moved = cursor !== s.cursor;
    s.cursor = cursor;
    s.delivered += items.length;
    if (!replaying && items.length > 0) {
      commandTo(state, s.consumer, "stream_items", [s.consumer, s.id, items]);
    }
    // Everything it asked for has been sent: as good as complete, without
    // waiting for the producer to finish.
    if (exhausted(s.stride, s.cursor)) {
      if (!replaying) finishSubscription(state, s, "complete", null);
      return;
    }
    if (!moved || stopped || rows.length < limit) break;
  }
  if (replaying) return;
  if (s.delivered > s.savedAcked + s.prefetch || s.cursor - s.savedCursor > PAGE) {
    save(state, s);
  }
  settle(state, s);
}

function save(state: State, s: Subscription): void {
  state.sql.run(
    `UPDATE stream_subscriptions SET cursor = ?, delivered = ?, acked = ?, acked_seq = ?
     WHERE run_id = ? AND step = ? AND attempt = ? AND subscription = ?`,
    s.cursor,
    s.delivered,
    s.acked,
    s.ackedSeq,
    s.key.runId,
    s.key.step,
    s.key.attempt,
    s.id,
  );
  s.savedAcked = s.acked;
  s.savedCursor = s.cursor;
}

// Rebuilds each subscription as the last write left it, then replays delivery
// since. Acknowledgements since that write are taken to have caught up.
export function loadStreams(state: State): void {
  for (const row of state.sql.all<{
    run_id: number;
    step: number;
    attempt: number;
    subscription: number;
    stream: string;
    stride: string | null;
    prefetch: number;
    cursor: number;
    delivered: number;
    acked: number;
    acked_seq: number;
  }>("SELECT * FROM stream_subscriptions")) {
    const run = state.sql.get<{ external_id: string }>(
      "SELECT external_id FROM runs WHERE id = ?",
      row.run_id,
    )!;
    const at = locate(state, row.stream);
    const stream = at && streamRow(state, at);
    const key = { runId: row.run_id, run: run.external_id, step: row.step, attempt: row.attempt };
    if (!at || !stream) continue;
    const subscription: Subscription = {
      consumer: `${key.run}:${key.step}:${key.attempt}`,
      key,
      id: row.subscription,
      stream: row.stream,
      at,
      stride: row.stride ? (JSON.parse(row.stride) as Stride) : null,
      prefetch: row.prefetch,
      cursor: row.cursor,
      delivered: row.delivered,
      acked: row.acked,
      ackedSeq: row.acked_seq,
      savedAcked: row.acked,
      savedCursor: row.cursor,
      closing: stream.closed_at === null ? null : closingOf(state, at, stream),
    };
    pump(state, subscription, true);
    subscription.acked = subscription.delivered;
    index(state, subscription);
  }
}

// Waiting on a stream

function waits(state: State, stream: string): { dependency: string }[] {
  // A range rather than LIKE, which the index can use. '@' + 1 is 'A'.
  return state.sql.all<{ dependency: string }>(
    "SELECT dependency FROM execution_waits WHERE dependency >= ? AND dependency < ?",
    `${stream}@`,
    `${stream}A`,
  );
}

const waitCount = (state: State, stream: string) => waits(state, stream).length;

function highestWait(state: State, stream: string): number | null {
  let highest: number | null = null;
  for (const { dependency } of waits(state, stream)) {
    const { sequence } = parseWait(dependency)!;
    if (highest === null || sequence > highest) highest = sequence;
  }
  return highest;
}

// Whether the stream has reached the sequence, or closed, so never will. The
// answer carries no value: the item reaches the consumer by its subscription.
export function waitOutcome(state: State, id: string): Stored | null {
  const { stream, sequence } = parseWait(id)!;
  const at = locate(state, stream);
  const row = at && streamRow(state, at);
  if (!at || !row) return archivedStream(state, stream) ? { status: "ok" } : { status: "not_found" };
  return row.closed_at !== null || headOf(state, at) >= sequence ? { status: "ok" } : null;
}

// A stream of an archived run, from its loaded bundle. Its run is settled, so
// it's closed, and waiting on it is over before it starts.
function archivedStream(state: State, stream: string) {
  const match = STREAM_ID.exec(stream);
  const rows = match ? runRows(state, match[1]!) : undefined;
  if (!match || !rows?.cold) return undefined;
  const step = Number(match[2]);
  const row = rows.stream(step, Number(match[3]));
  return row && { rows, step, row };
}

export function streamExists(state: State, stream: string): boolean {
  const at = locate(state, stream);
  return (!!at && !!streamRow(state, at)) || !!archivedStream(state, stream);
}

// Whoever was waiting for this far into the stream, or for it to close.
function reach(state: State, stream: string, sequence: number | null): void {
  const due = new Set<string>();
  const check = (id: string) => {
    if (sequence === null || parseWait(id)!.sequence <= sequence) due.add(id);
  };
  for (const { dependency } of waits(state, stream)) check(dependency);
  for (const id of state.streamWaiting.get(stream) ?? []) check(id);
  for (const id of due) resolved(state, id);
  if (due.size > 0) waitsDropped(state, [...due]);
}

// The producer's idle timer is paused while anything waits on its stream: a
// consumer that suspended isn't reading, but the stream isn't idle.
export function waitAdded(state: State, id: string): void {
  const { stream } = parseWait(id)!;
  if (waitCount(state, stream) === 1) timerPause(state, stream, true);
  refreshDemand(state, stream);
}

export function waitsDropped(state: State, ids: string[]): void {
  const streams = new Set(ids.filter(isStreamWait).map((id) => parseWait(id)!.stream));
  for (const stream of streams) {
    if (waitCount(state, stream) === 0) timerPause(state, stream, false);
  }
}

function timerPause(state: State, stream: string, paused: boolean): void {
  const at = locate(state, stream);
  const row = at && streamRow(state, at);
  if (!at || !row || row.closed_at !== null) return;
  const [attempt] = registrations(row).at(-1)!;
  const execution = `${at.run}:${at.step}:${attempt}`;
  commandTo(state, execution, "stream_timer_pause", [execution, at.idx, paused]);
}

// What a consumer recorded it read, as its dependencies show it.
export function recordStreamDependency(state: State, key: Key, stream: string): void {
  const at = locate(state, stream);
  const cold = at ? undefined : archivedStream(state, stream);
  const step = at
    ? state.sql.get<{ module: string; target: string }>(
        "SELECT module, target FROM steps WHERE run_id = ? AND number = ?",
        at.runId,
        at.step,
      )
    : cold?.rows.steps(cold.step)[0];
  if (!step) return;
  recordDependency(state, key, stream, {
    type: "stream",
    streamId: stream,
    module: step.module,
    target: step.target,
  });
}

// What the queue shows an execution waiting on.
export function waitGate(state: State, id: string): Json {
  const { stream, sequence } = parseWait(id)!;
  const at = locate(state, stream);
  const step =
    at &&
    state.sql.get<{ module: string; target: string }>(
      "SELECT module, target FROM steps WHERE run_id = ? AND number = ?",
      at.runId,
      at.step,
    );
  return {
    type: "stream",
    stepId: at ? `${at.run}:${at.step}` : null,
    index: at?.idx ?? null,
    module: step?.module ?? null,
    target: step?.target ?? null,
    sequence,
  };
}

// Views

function streamValue(row: StreamRow & { workspace: string }, run: string): { [key: string]: Json } {
  const regs = registrations(row);
  const [, buffer, timeoutMs] = regs.at(-1)!;
  return {
    id: streamId(run, row.step, row.idx),
    index: row.idx,
    position: row.position,
    workspaceId: row.workspace,
    buffer,
    timeoutMs,
    openedAt: row.created_at,
    attempts: [...new Set(regs.map(([attempt]) => attempt))],
    closedAt: row.closed_at,
    closedBy: row.closed_by,
    reason: row.reason,
    error: row.error ? (JSON.parse(row.error) as Json) : null,
  };
}

// The streams of a run's steps, or of one, by step and then index, in the
// workspaces shown.
export function runStreams(
  rows: RunRows,
  shown: Set<string>,
  step?: number,
): Map<number, { [index: string]: Json }> {
  const byStep = new Map<number, { [index: string]: Json }>();
  for (const row of rows.streams(step)) {
    if (!shown.has(row.workspace)) continue;
    if (!byStep.has(row.step)) byStep.set(row.step, {});
    byStep.get(row.step)![String(row.idx)] = streamValue(row, rows.run);
  }
  return byStep;
}

// Where a stream is, and its workspace, for checking who can see its topic.
export function streamWorkspace(state: State, stream: string): number | undefined {
  const match = STREAM_ID.exec(stream);
  return match ? runRows(state, match[1]!)?.stream(Number(match[2]), Number(match[3]))?.workspace_id : undefined;
}

// The stream topic: its state and a bounded tail of items.
export function streamTopic(state: State, stream: string): Json | undefined {
  const match = STREAM_ID.exec(stream);
  const rows = match ? runRows(state, match[1]!) : undefined;
  if (!match || !rows) return undefined;
  const at = { run: rows.run, step: Number(match[2]), idx: Number(match[3]) };
  const row = rows.stream(at.step, at.idx);
  const [step] = rows.steps(at.step);
  if (!row || !step) return undefined;
  const items = rows.items(at.step, at.idx, TAIL_SIZE).reverse();
  const value = streamValue(row, at.run);
  return {
    id: stream,
    step: { stepId: `${at.run}:${at.step}`, module: step.module, target: step.target },
    workspaceId: row.workspace,
    index: row.idx,
    position: row.position,
    buffer: value["buffer"]!,
    timeoutMs: value["timeoutMs"]!,
    openedAt: row.created_at,
    attempts: value["attempts"]!,
    closure:
      row.closed_at === null
        ? null
        : {
            reason: row.reason,
            error: value["error"]!,
            attempt: row.closed_by,
            closedAt: row.closed_at,
          },
    items: items.map((item) => ({
      sequence: item.sequence,
      value: JSON.parse(item.value) as Json,
      attempt: item.attempt,
      createdAt: item.created_at,
    })),
    totalCount: (items.at(-1)?.sequence ?? -1) + 1,
    tailSize: TAIL_SIZE,
  };
}
