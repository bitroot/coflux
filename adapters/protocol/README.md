# The adapter protocol

A Coflux worker is the Go CLI (`coflux worker`) plus a **language adapter**: a
program that finds the tasks and workflows in a project and runs them. The CLI
starts the adapter, talks to it over stdin and stdout in JSON Lines, and
relays between it and the engine. The adapter never talks to the engine.

```
user code ── adapter ══ JSON Lines on stdio ══ CLI ══ WebSocket ══ engine
```

This directory describes that conversation:

- [`adapter.schema.json`](adapter.schema.json) — a JSON Schema (draft 2020-12)
  for every message in both directions, the result of every request, the shared
  types, and the discovery manifest.
- [`examples/`](examples) — at least one example of every message, mostly
  captured from traffic between the real CLI and the real Python adapter.
- This README — how an adapter is invoked, how messages are framed and
  correlated, what each message means, and what is still undecided.

To check an adapter against all of this, run the conformance kit in
[`../conformance`](../conformance).

## Contents

1. [Invocation](#invocation)
2. [Framing](#framing)
3. [Envelopes and correlation](#envelopes-and-correlation)
4. [Shared types](#shared-types)
5. [Messages from the adapter](#messages-from-the-adapter)
6. [Requests and their results](#requests-and-their-results)
7. [Messages from the CLI](#messages-from-the-cli)
8. [Discovery](#discovery)
9. [Where the implementations differ](#where-the-implementations-differ)
10. [Open questions](#open-questions)
11. [How the schema is enforced](#how-the-schema-is-enforced)

## Invocation

### Configuring an adapter

An adapter is a base command — an argv list — to which the CLI appends a
subcommand: `discover [module ...]` or `execute`.

- In `coflux.toml`: `[worker] adapter = ["python", "-m", "coflux"]`.
- On the command line: `coflux worker --adapter python,-m,coflux`, and the same
  for `coflux manifests`. The value is split on commas, so an argv element
  can't contain one when given this way.
- For a pool launcher: the `adapter` setting (`--set adapter=[...]`).
- With nothing configured, the CLI looks for a Python environment (`.venv`,
  `venv`, a Poetry or uv lockfile, `uv run --with coflux`, system Python). There
  is no detection for other languages.

Modules are named by dotted identifiers (`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$`);
the CLI refuses paths, dashes, and a last segment such as `py` or `json`. What
a module name maps to is up to the adapter.

### `discover`

`<argv> discover [module ...]` — no stdin; working directory and environment
inherited from the CLI.

- stdout must hold exactly one JSON object, the [manifest](#discovery).
- stderr is for diagnostics; the CLI captures it and shows it on failure.
- Exit 0 means success. A non-zero exit **with a valid manifest on stdout** is a
  partial result: some modules failed to load, and the manifest describes the
  rest. Only the development worker's reload path accepts a partial result;
  everything else treats it as fatal.
- With no module names, the adapter discovers what is in the working directory.
- A module name that is a package covers its submodules.

The CLI runs `discover` when a worker starts, for `coflux manifests discover`
and `register`, and when a development worker reloads.

### `execute`

`<argv> execute` — no further arguments. stdin, stdout and stderr are pipes;
working directory and environment are inherited from the CLI, which sets no
variables of its own for the adapter.

An `execute` process runs **one execution**:

1. **Spawn.** The CLI keeps a few processes warm (`min(concurrency, 4)`) and
   starts more on demand, so a process may wait a long time before it is used,
   and may be killed without ever being used.
2. **Ready.** The process's first stdout line must be `ready`, carrying the
   protocol version. Nothing may precede it.
3. **Idle.** It then waits on stdin. If stdin closes before `execute` arrives,
   it exits 0 without writing anything.
4. **Execute.** The CLI sends exactly one `execute`. Any other first message is
   an error; the Python adapter writes it to stderr and exits 1.
5. **Run.** The adapter runs the target in the `working_dir` it is given (a
   directory the CLI creates for the execution and removes afterwards), making
   requests and sending notifications as the target does things.
6. **End.** The execution ends with exactly one of:
   - `execution_result` — the CLI keeps reading after it, because stream
     messages may follow, until stdout reaches EOF;
   - `execution_error` — terminal: the CLI stops reading;
   - a `suspend` request — after its response the adapter sends nothing more
     and waits for stdin to close (the engine aborts a suspended execution).
7. **Exit.** After its last message — once every stream it produces has
   finished — the adapter exits by itself, with stdin still open. The CLI then
   closes stdin and waits up to 5 s before killing the process.

The process can also be stopped from outside:

- **Timeout.** The target's `timeout_ms` is enforced by the CLI, which closes
  stdin and kills the process when it expires. The adapter is never told.
- **Abort.** When the engine aborts an execution (after a suspension, on
  cancellation, when a worker drains), the CLI closes stdin and kills the
  process at once. There is no abort message and no grace period. Processes are
  not put in a process group of their own, so a wrapper command (`uv run ...`)
  receives the kill, not necessarily its child.

**stdin closing is the only "stop" signal.** An adapter waiting for a response
when stdin closes must stop waiting (the Python adapter fails the execution
with an `execution_error` and exits) rather than hang.

**stderr is not read during `execute`.** The pipe exists, but nothing drains
it: what an adapter writes there is lost, and more than a pipe buffer of it
blocks the adapter. User output belongs in `log` messages; see
[Open questions](#open-questions).

### The protocol version

`ready.params.version` is `"0.<minor>"` before 1.0 and `"<major>"` after (`0.13`
for any 0.13.x release), or `"dev"`. The CLI refuses an adapter reporting a
different version unless either side is `dev`. The Python adapter derives its
version from its installed package metadata and reports `dev` when run from a
source checkout that isn't installed.

## Framing

- One JSON object per line, UTF-8, terminated by `\n`, in each direction.
- Lines are compact (no newlines inside a message). There is no length limit.
- Strict JSON: `NaN`, `Infinity` and `-Infinity` are not JSON, and the CLI
  can't parse a line containing them; see [Open questions](#open-questions).
- stdout carries the protocol and nothing else. A line the CLI can't parse is
  logged and skipped — so output that leaks onto stdout is lost, and a message
  that fails to parse is lost with it.
- Writes from several threads must not interleave within a line.

## Envelopes and correlation

| Kind | Shape | Direction |
|---|---|---|
| Notification | `{"method": "...", "params": {...}}` | both |
| Request | `{"id": n, "method": "...", "params": {...}}` | adapter → CLI only |
| Response | `{"id": n, "result": ...}` or `{"id": n, "result": null, "error": {"code": "...", "message": "..."}}` | CLI → adapter only |

- Every message has `params`.
- Request ids are chosen by the adapter: positive integers, unique within the
  process (the Python adapter counts 1, 2, 3, ...). The CLI dispatches requests
  by method, so a request method sent without an `id` is not answered — and
  crashes the CLI as it stands, which dereferences the missing id.
- The CLI never sends a request.
- Requests are answered concurrently: responses can arrive in any order,
  interleaved with notifications. An adapter must route each response to its
  waiter by id, buffer one that arrives before anyone waits for it, and accept
  notifications at any time — a `stream_demand` can arrive before the
  `stream_register` response it belongs to.
- A response with `error` means the request was refused; `result` is then
  `null`. The adapter surfaces the refusal to user code (Python raises
  `RequestError(code, message)`), which fails the execution if unhandled.
- An adapter must ignore notifications it doesn't know; the CLI may add some.
- A method the CLI doesn't know fails the execution (an `internal` error), and
  the CLI stops reading.

## Shared types

### Values

A value is data in the [shared encoding](#data), held inline or in a local
file, plus the references the data points into:

```json
{"type": "inline", "format": "json", "value": <data>, "references": [<reference>, ...]}
{"type": "file",   "format": "json", "path": "/tmp/...", "references": [...]}
```

- `format` is always `json`. (The Go types carry `metadata` too; it is never
  sent.)
- **From an adapter** (`Value` in the schema), `references` is always present,
  and an inline value always has `value` — `null` for none.
- **From the CLI** (`CliValue`), `value` is left out when it is `null` and
  `references` when there are none.
- `file` is the adapter's choice, for large data (the Python adapter switches
  above 64 KiB). The CLI makes its own decision about storing a value as a
  blob, and from the CLI a blob-backed value arrives as a `file` that the CLI
  has downloaded.

### References

Positional arrays:

| Reference | Shape |
|---|---|
| execution | `["execution", execution_id, module, target]` |
| asset | `["asset", asset_id, name, total_count, total_size]` — the last three `null` when unknown |
| input | `["input", input_id]` |
| fragment | `["fragment", format, location, size, metadata]` |

A fragment is part of a value held in a file of its own: raw bytes, say. From
an adapter, `location` is a local path, which the CLI uploads (and replaces
with a blob key on its way to the engine); to an adapter, it is a local path
the CLI downloaded the blob to. `format` is the adapter's: the Python adapter
uses `bytes`, `pickle`, and `json` with `metadata.model` for a pydantic model.

### Data

The encoding of data inside a value (`Data` in the schema). The CLI never looks
inside it; it is a contract between adapters, which pass values to each other
through the engine. JSON scalars and arrays stand for themselves; every object
is tagged:

| Tag | Shape |
|---|---|
| map | `{"type": "dict", "items": [k1, v1, k2, v2, ...]}` — keys may be any data |
| set | `{"type": "set", "items": [...]}` |
| tuple | `{"type": "tuple", "items": [...]}` |
| date and time | `{"type": "datetime" \| "date" \| "time", "value": "<ISO 8601>"}` |
| duration | `{"type": "duration", "value": <seconds>}` |
| decimal, UUID | `{"type": "decimal" \| "uuid", "value": "<string>"}` |
| reference | `{"type": "ref", "index": <index into references>}` |
| stream handle | `{"type": "stream", "id": "<run>:<step>_<index>", "stride"?: {"start", "stop", "step"}}` — `stride` only when it isn't the identity |

### Handles

What a `select` waits on:

```json
{"type": "execution", "id": "..."}
{"type": "input", "id": "..."}
{"type": "stream", "id": "...", "sequence": 3}
{"type": "catalog", "path": "...", "number": 0}
```

A stream handle resolves once the stream has reached `sequence`, or closed. A
catalog handle resolves with the first version numbered above `number`; without
`number`, above what the execution can see.

### Errors and durations

An adapter reports an error as `{"type", "message", "traceback"}`. `type` is
the adapter's name for the error (Python sends `module.QualName`); `traceback`
is free text. Durations are integer milliseconds, and their field names say so
(`timeout_ms`); `execute_after` is an absolute time, in epoch milliseconds.

## Messages from the adapter

Notifications; the CLI doesn't answer them.

| Method | Params | Meaning |
|---|---|---|
| `ready` | `version` | First line of every `execute` process. |
| `execution_result` | `execution_id`, `result` (a value) | The result. Always a full value. Stream messages may follow. |
| `execution_error` | `execution_id`, `error: {type, message, traceback, retryable?}` | The execution failed. `retryable` only when the target decides: `false` stops retries. Terminal. |
| `log` | `execution_id`, `level`, `template?`, `values?` | A log entry. Levels: 0 debug, 1 stdout, 2 info, 3 stderr, 4 warning, 5 error. The template keeps its `{name}` placeholders; `values` maps names to values; no `values` key without values. |
| `define_metric` | `execution_id`, `key`, `definition` | Once per key per execution, before its first point. `definition`: `throttle`, `group`, `group_units`, `group_lower`, `group_upper`, `scale`, `units`, `progress`, `lower`, `upper`, all optional. |
| `metric` | `execution_id`, `key`, `value`, `at?` | A point. Without `at`, the CLI uses the time since the execution started. |
| `checkpoint_update` | `execution_id`, `set?`, `reset?` | A checkpoint delta: names given values, names cleared to their default. A name is in one or the other, never both. The CLI throttles and coalesces deltas, and lands them before any outcome is reported. |
| `register_group` | `execution_id`, `group_id`, `name`, `concurrency?` | Opens a group (ids 0, 1, ... per execution) before its first child. `name` is always present, `null` when unset; `concurrency` only when there is a limit. |
| `stream_append` | `execution_id`, `index`, `sequence`, `value` | An item of a stream this execution produces. |
| `stream_close` | `execution_id`, `index`, `error?: {type, message, traceback}` | The stream is exhausted, or ended with an error. Not sent when the producer suspends, is force-closed, or is shut down. |
| `stream_subscribe` | `execution_id`, `subscription_id`, `stream_id`, `from_sequence`, `prefetch`, `stride` | Starts consuming. `subscription_id` is the adapter's, unique in the process. `prefetch` is the delivery window. The Python adapter always sends `from_sequence: 0`, `prefetch: 16` and the view's stride, identity included; it resumes by moving `stride.start`. |
| `stream_ack` | `execution_id`, `subscription_id`, `count`, `sequence` | Consumer progress: items processed so far and the highest sequence among them, both cumulative. |
| `stream_unsubscribe` | `execution_id`, `subscription_id` | Stops consuming. Sent once, whether the consumer finished or left early. |

## Requests and their results

| Method | Params | Result |
|---|---|---|
| `submit_execution` | `execution_id` (the parent), `module`, `target`, `arguments`, `type`, and the callee's options: `wait_for`, `group_id`, `cache`, `defer`, `memo`, `delay_ms`, `retries`, `recurrent`, `requires`, `timeout_ms`, `streams`, `concurrency` | `{execution_id, module, target}` |
| `select` | `execution_id`, `handles`, `suspend`, `timeout_ms?`, `cancel_remaining?` | `null` if the wait expired, else `{winner, status, value?, error?}` |
| `persist_asset` | `execution_id`, `paths?` (path in the asset → absolute local file), `metadata?: {name}`, `entries?` (path → `[blob_key, size, metadata]`) | `{asset_id, reference}` |
| `get_asset` | `execution_id`, `asset_id` | `{entries: {path: [blob_key, size, metadata]}}` |
| `catalog_publish` | `execution_id`, `path`, `value` | `{number}` |
| `catalog_get` | `execution_id`, `path`, `number?` | `{version: null \| {number, value}}` |
| `download_blob` | `execution_id`, `blob_key`, `target_path`, `offset?`, `length?` | `{}`, once the file is written |
| `upload_blob` | `execution_id`, `source_path` | `{blob_key}` |
| `suspend` | `execution_id`, `execute_after?`, `stream_wait?: {stream_id, sequence}`, `catalog_wait?: {path}` | `{}` |
| `cancel` | `execution_id`, `handles` (execution and input handles) | `{}` |
| `submit_input` | `execution_id`, `template`, `placeholders?`, `schema?` (JSON Schema as text), `key?`, `title?`, `actions?: [respond, dismiss]`, `initial?`, `requires?` | `{input_id}` |
| `flush` | `execution_id` | `{}`, once everything buffered for the execution has reached the engine |
| `stream_register` | `execution_id`, `position`, `buffer?`, `timeout_ms?` | `{id, index, head}` |

**`submit_execution`.** Every argument is sent, positionally, with omitted
defaults filled in at the call site, so that two calls differing only in
whether they spelled out a default derive the same cache, memo and defer keys.
The callee's options travel with every submission (options that are off are
left out); a stub sends the module and target it stands for.

**`select`.** A blocking wait is `suspend: true` (the engine may suspend the
execution while it waits); a poll is `suspend: false` with `timeout_ms` (0 to
not wait at all). `timeout_ms` absent means wait indefinitely. `null` means the
wait expired: a poll falls back to its default, a blocking wait fails. Statuses:
`ok` (with `value`; a stream handle resolves with no value), `error` (with
`error: {type, message}`), `cancelled`, `dismissed` (an input), `timeout`,
`abandoned`, `crashed` (how the winner's execution ended). An adapter caches the
winner's response, so reading the winner's result makes no second request.

**`suspend`.** Unwind user code first (so cleanup still lands its checkpoint
writes), stop any producers, then send the request. `execute_after` absent
means as soon as possible; `stream_wait` gates the successor on a stream
reaching a sequence (or closing), `catalog_wait` on a path having a version
newer than this execution could see.

**`stream_register`.** Streams are registered in order (`position` 0, 1, ...),
before the result that embeds them is sent. `buffer` is the backpressure budget
(absent: unbounded); `timeout_ms` the idle timeout, which the CLI enforces with
`stream_force_close`. The reply gives the stream's `id`, its `index` within the
step (what appends, closes and demand carry from then on), and `head`, the last
sequence already in it: -1 for a new stream, or where a stream left paused by a
suspended predecessor resumes. Sequences start at `head + 1`.

**Error codes** the CLI puts in a refusal: `parse_error`, `submit_error`,
`select_error`, `stream_register_error`, `persist_error`, `get_asset_error`,
`catalog_error` (or the engine's own `invalid_path`, `asset_not_found`,
`invisible`), `download_error`, `upload_error`, `flush_error`, `suspend_error`,
`cancel_error`, `input_error`.

## Messages from the CLI

| Method | Params | Meaning |
|---|---|---|
| `execute` | `execution_id`, `module`, `target`, `arguments`, `working_dir?`, `streams?`, `checkpoints?` | Run a target. `streams` overrides the target's own stream configuration; `checkpoints` is the step's checkpoint state as earlier attempts left it, so reads need no request. |
| `stream_items` | `execution_id`, `subscription_id`, `items: [[sequence, value], ...]` | Items for a subscription. |
| `stream_closed` | `execution_id`, `subscription_id`, `reason`, `error?` | A subscription ended. Reasons: `complete`, `errored` (with the producer's `{type, message, frames}`, frames as `[file, line, name, code]`), `cancelled`, `abandoned`, `crashed`, `timeout`, `recurred`, and others for a subscription that couldn't continue (`stream_not_found`, ...). |
| `stream_demand` | `execution_id`, `index`, `n` | `n` more credits for a bounded producer. |
| `stream_force_close` | `execution_id`, `index`, `reason` | The CLI has closed the stream (its idle timeout elapsed); the producer stops without sending `stream_close`. |

### Streams, in brief

A **producer** takes one credit before pulling each item from a bounded stream
— including the pull that finds it exhausted, so N items and the close take
N + 1 credits — and never waits on an unbounded one. No order holds between
`execution_result` and a stream's appends.

A **consumer** acknowledges an item once it comes back for the next one, not
when it is delivered; batches its acks but always sends them before it blocks;
and owes none once the stream has closed. Inside a suspense scope (a wait that
may suspend the execution), the Python adapter keeps a cursor checkpoint per
view under a reserved name (`_`-prefixed names belong to the adapter), holds
the checkpoint writes made while an item is in hand and publishes them with the
cursor advance that retires it, asks the engine (`select` on a stream handle,
`suspend: false`, `timeout_ms: 0`) before suspending on an empty queue, and on
resumption subscribes with `stride.start` moved to the cursor.

## Discovery

`{"targets": [<target>, ...]}`. Each target:

| Field | Type | Present |
|---|---|---|
| `module`, `name` | string | always |
| `type` | `"task"` \| `"workflow"` | always |
| `parameters` | `[{name, annotation, default}]` — `annotation` text or `null`; `default` JSON text (`"2"`) or `null` | always, both keys included |
| `wait_for` | sorted parameter indices | when non-empty |
| `cache` | `{params: true \| [index], max_age_ms?, namespace?, version?}` | when caching |
| `retries` | `{limit?, backoff_min_ms?, backoff_max_ms?}` | when retrying |
| `defer` | `{params: true \| [index]}` | when deferring |
| `delay_ms`, `timeout_ms` | integer | when non-zero |
| `memo` | `true` \| `[index]` | when memoising |
| `requires` | `{tag: [value]}` | when non-empty |
| `recurrent` | `true` | when recurrent |
| `instruction` | string | when the target has a description |
| `streams` | `{buffer, timeout_ms?}` — `buffer` always present, `null` for unbounded | for a target that produces streams |
| `concurrency` | `{limit, params?, namespace?}` | when limited |

Stubs are not listed. Only workflows are registered with the engine; tasks are
known to the worker that discovered them.

## Where the implementations differ

The protocol has three implementations: the CLI, the Python adapter, and the
stand-in the end-to-end suite uses in place of an adapter. Where they disagree,
or a field is accepted but never sent, the schema describes what is actually
sent.

- **`upload_blob`** is answered by the CLI but sent by no adapter.
- **`Value.format` and `metadata`.** The CLI always sends `format: "json"` and
  ignores both fields from an adapter. The Python adapter still decodes other
  formats (`pickle`, `pydantic`, `parquet`) that can't arrive.
- **`execute.streams.buffer`** is always present when `streams` is: the CLI
  can't express "absent", so the Python adapter's "absent means lockstep"
  default is unreachable through it.
- **A select error's `traceback`** is copied by the CLI from the engine's reply,
  which never carries one.
- **`persist_asset`'s `reference`** is built by the CLI and ignored by the
  Python adapter, which computes the count and size itself.
- **Values from the CLI** leave out `value` when it is `null` and `references`
  when empty; values from the Python adapter always carry both.
- **Messages the CLI decodes without a type.** `log`, `define_metric` and
  `metric` are decoded into structs local to the pool, and the CLI's pushes
  (`stream_items`, `stream_closed`, `stream_demand`, `stream_force_close`) and
  most request results are built as maps, so the Go test that holds the Go
  types to these examples can't cover them.
- **A stream close's traceback** from the Python adapter keeps the adapter's own
  frames, where an execution error's traceback has them removed.

## Open questions

A second adapter forces decisions that are currently Python's by accident.

1. **Tracebacks are parsed as Python text.** The CLI turns `traceback` (of
   `execution_error` and `stream_close`) into frames with a pattern for
   `File "x", line N, in f` lines. Any other format becomes a single frame
   holding the whole text. A neutral protocol would carry structured frames.
2. **Non-finite floats.** The Python adapter writes `NaN` for `float("nan")`,
   which is not JSON: the CLI drops the line, and a result carrying one is lost
   (the execution ends with an `internal` error). The same goes for a stream
   item, a log value, a checkpoint or a child's argument. The protocol has to
   say what a non-finite float becomes: an error, or an agreed encoding.
3. **User output on stdout.** The Python adapter captures `print()` into `log`
   messages only around the target call. Output from a generator-bodied
   target's body, from module import, or from a subprocess or native code
   writing to the file descriptor reaches the protocol pipe as raw text, where
   the CLI drops it. Every adapter has to keep stdout clean; how (redirecting
   the descriptor, a separate channel) is open.
4. **Error type names** are Python's `module.QualName`, and the Python adapter
   re-raises a child's error by importing that name. Across languages the type
   can only be an opaque string.
5. **Error messages should propagate verbatim.** Python re-raises a child's
   `KeyError('k')` as a `KeyError`, whose text is `'k'`, quotes included.
6. **Canonical encoding.** The Python adapter sorts map items and set members by
   Python `repr`. Cache, memo and defer keys derive from the encoded arguments,
   so two adapters encoding the same map in different orders won't share them.
   The order has to be specified, not just made deterministic.
7. **Cursor checkpoint names** embed Python's `None`
   (`_cursor/<stream_id>/0,None,1`). They are private to an adapter today, but
   a resumed execution may be served by a different adapter only if the names
   agree.
8. **Pickle fragments** are the Python adapter's fallback for types it can't
   encode, and are unreadable elsewhere.
9. **Temporary files.** `file` values and fragment files are written to the
   system temporary directory rather than the execution's `working_dir`, and
   nothing removes them except for log values.
10. **Two spellings of "unbounded".** In a `streams` configuration `buffer: null`
    means unbounded and an absent key means the default; in `stream_register`
    an absent `buffer` means unbounded.
11. **Python in the CLI.** The CLI's messages mention Python by name ("No module
    named coflux", "update the coflux Python package") and only auto-detects
    Python environments.
12. **Input keys.** Without an explicit key the Python adapter derives one from
    the prompt's content. Whether a key is required, and how it is derived, is
    unspecified.
13. **stderr during `execute`** is never read, so it can't carry diagnostics
    and, filled up, blocks the adapter.

## How the schema is enforced

- The **conformance kit** (`../conformance`) checks every line a real adapter
  writes against the schema, and every message its driver sends.
- The **end-to-end suite** (`tests/`) checks every message its stand-in adapter
  sends, and every message the real CLI sends back, on every run
  (`tests/support/protocol_schema.py`). A few tests write messages by hand in
  ways no adapter would; the allowances for them are listed there.
- A **Go test** (`cli/internal/adapter/protocol_examples_test.go`) decodes the
  examples into the CLI's types with unknown fields refused, and checks that the
  types the CLI sends from encode back to the examples.

When the protocol changes, change the schema and the examples with it; the
three checks above then say which implementation hasn't caught up.
