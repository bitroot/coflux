# Adapter conformance kit

Checks that a language adapter speaks the [adapter protocol](../protocol) the
way the CLI expects. A driver plays the CLI: it runs the adapter's `discover`
and `execute` commands against a fixture project written in the adapter's
language, speaks JSON Lines to the `execute` process, answers its requests,
and asserts on everything the adapter sends. An adapter supplies the fixture
project and inherits the scenarios.

Every scenario also checks, for every line the adapter writes, that it is
strict JSON (`NaN` isn't), a message the [schema](../protocol/adapter.schema.json)
allows, and that every value in it carries data in the shared encoding — and,
unless the scenario says otherwise, that `ready` came first, request ids were
unique, nothing reached stderr, and the process exited by itself. The driver
checks what it sends against the schema too, so it can't drift from the real
CLI, which the end-to-end suite holds to the same file.

## Running it

From the repository root, with Python 3.10+ and `pytest` and `jsonschema`
installed (`pytest-xdist` to run in parallel):

```sh
pytest adapters/conformance --adapter <argv> --fixture <dir> [--tier core|orchestration|streams]
```

- `--adapter` is the adapter's base command, comma-separated, as the CLI's
  `--adapter` takes it. The kit appends `discover ...` or `execute`.
- `--fixture` is the directory holding the fixture project. The adapter runs
  with it as its working directory, as a worker runs in a project's directory.
- `--tier` runs the scenarios up to and including a tier (default: all), so an
  adapter can pass core, then orchestration, then streams.
- `--api-version` is the protocol version `ready` should report (default: from
  `VERSION`; `dev` is always accepted, as the CLI accepts it).

The adapter inherits the kit's environment.

### The Python adapter, from a source checkout

```sh
PYTHONPATH="$PWD/adapters/python" pytest adapters/conformance -n auto \
  --adapter "python,-m,coflux" --fixture adapters/python/conformance
```

`PYTHONPATH` must be absolute: the adapter runs in the fixture directory. Use a
Python that doesn't have another `coflux` installed, or `ready` reports that
package's version.

Without `--adapter`, only the checks of the protocol's own examples run.

## The fixture targets

A fixture project defines these targets, in a module (or package) named
`conformance`, with a submodule `conformance.nested`, and a separate module
`conformance_broken` that fails to load. Behaviour is part of the contract: the
scenarios assert on the messages it produces. "Returns" is the execution's
result; options are the target's own (what discovery reports and every
submission carries). The Python copy is in
[`../python/conformance`](../python/conformance).

### Core

| Target | Definition |
|---|---|
| `noop()` | Task. Returns null. |
| `echo(value)` | Task. Returns its argument. |
| `add(a, b=2)` | Workflow described as `Adds two numbers.` Returns `a + b`. |
| `configured(x, y)` | Task with every option: waits for `y`; cached 60 s keyed on `x`, namespace `ns`, version `v1`; 3 retries, backoff 1 s to 10 s; deferred on `x`; delayed 5 s; memoised; requires `region` = `eu`; timeout 30 s; concurrency 2 keyed on `x`, namespace `pool`. Returns `x`. |
| `recurring()` | Recurrent task. Returns null. |
| `limited()` | Task with concurrency 3. Returns null. |
| `limited_by_all(x)` | Task with concurrency 2, keyed on every argument. Returns `x`. |
| `remote_stub(x)` | A stub for target `remote` in module `other.mod`. |
| `cwd()` | Task. Returns the current working directory. |
| `chatter()` | Task. Writes `out-1` and a newline to stdout, `err-1` and a newline to stderr, then `partial` (no newline) to stdout. |
| `big(n)` | Task. Returns a string of `n` characters. |
| `nan()` | Task. Returns a non-finite float. |
| `make_map(order)` | Task. Returns the map `{"a": 1, "b": 2, 3: "c"}`, built by inserting its keys in the order given. |
| `fail(message)` | Task. Raises an error with that message. |
| `fail_unretryable()` | Task with 2 retries whose policy declines every error. Raises. |
| `conformance.nested.leaf()` | Task. Returns `"leaf"`. |

### Orchestration

| Target | Definition |
|---|---|
| `call_child(x)` | Submits `echo(x)`, waits for it, returns its value. |
| `call_many(x)` | Submits `add(x)`, `configured(x, 1)` and `remote_stub(x)`. Returns the three handles, in that order. |
| `call_with_defaults(x)` | Submits `add(x)`, `add(x, 2)`, `add(x, 5)`, `echo(x)` and `noop()`. Returns the handles. |
| `race(mode)` | Submits `echo(0)`, `echo(1)`, `echo(2)` and waits for the first to finish — with `"auto"`, cancelling the others in the same wait; with `"explicit"`, then cancelling the others. Polls the first of the others with default `"nope"`. Returns `[winner's value, poll result]`. |
| `await_with_timeout(seconds)` | In a wait scope with that timeout, submits `echo(1)` and waits for it. |
| `child_outcome()` | Submits `echo(1)` and waits for it. Returns `"ok"`, `"error:<message>"`, `"cancelled"`, `"timeout"`, `"abandoned"` or `"crashed"`. |
| `ask(name)` | Asks for input with template `Approve {name}?` (placeholder `name`), title `Approve`, actions `Yes` / `No`. Returns the response, or `"dismissed"`. |
| `suspend_for(seconds)` | Suspends, to resume after `seconds`. |
| `suspend_with_cleanup()` | Suspends; a cleanup block around it sets checkpoint `cleanup` to 1. |
| `counter()` | Checkpoint `count` (default 0): sets it one higher, returns the new value. |
| `counter_reset_flush()` | Sets `count` to 1, resets it, sets it to 2, flushes, returns `count`. |
| `grouped()` | Submits `echo(1)` in a group named `batch` with concurrency 2, `echo(2)` outside any group, and `echo(3)` in an unnamed group with no limit. Returns the three handles. |
| `log_all()` | Logs `debug` at debug level, `hello {name}` at info with value `name` = `"world"`, `warning` at warning, `error` at error. |
| `metrics()` | Metric `loss` in group `train` (x-axis units `epoch`) on an unnamed scale with units `%`; records 0.5 at position 1, then 0.25 with no position. |
| `make_asset()` | Writes `hello` to `out/a.txt` in the working directory and persists it as an asset named `bundle`. Returns the asset. |
| `read_asset(asset)` | Lists the asset's entries and reads bytes 1–3 of the first (offset 1, length 3). Returns `[[path, size], text]`. |
| `catalog_roundtrip(path, value)` | Publishes `value` at `path`, then reads the current version. Returns `[number, value]`. |
| `catalog_wait_any(path)` | Waits (a select) on the catalog path, with no position. Returns `"changed"`. |
| `catalog_next(path)` | Waits for the path's next version (which suspends). |

### Streams

A target "yields" when it produces a stream; "a timeout-0 scope" is a wait
scope with timeout 0, in which waiting on a stream may suspend the execution.
Checkpoints `total` (default 0), `scratch` (default null) and `finished`
(default false) are shared by the consumers.

| Target | Definition |
|---|---|
| `produce(n)` | Yields `0 .. n-1`, with the default stream configuration (buffer 0). |
| `produce_chatty(n)` | As `produce`, writing `producing` and a newline to stdout from the stream body first. |
| `produce_unbounded(n)` | As `produce`, unbounded (no backpressure). |
| `produce_forever()` | Yields `0, 1, 2, ...` without end; buffer 5, timeout 250 ms. |
| `produce_pair()` | Registers two streams, each yielding `0, 1` with the default configuration. Returns both handles. |
| `produce_then_fail(n)` | Yields `0 .. n-1`, then raises `producer failed`. |
| `produce_then_suspend(n)` | Yields `0 .. n-1`, then suspends. |
| `produce_suspend_with_sibling()` | Registers two unbounded streams: the first yields `0, 1, 2, ...` without end, the second yields `0` then suspends. Returns both handles. |
| `consume(stream)` | Returns every item, as a list. |
| `consume_first(stream)` | Returns the first item, leaving the stream. |
| `consume_outcome(stream)` | Reads to the end. Returns `"complete:<count>"`, `"errored:<message>"`, or the reason the stream ended (`cancelled`, `timeout`, `abandoned`, `crashed`). |
| `consume_resumable(stream, stop_after)` | In a timeout-0 scope, for each item: reads `total`, sets it to the same value and then to `total + item`, sets `scratch` to the item and resets it; with `stop_after` not null, leaves the loop (mid-item) after that many items. Then sets `finished` to true. Returns `total`. |
| `consume_resumable_raising(stream, raise_after)` | In a timeout-0 scope, adds each item to `total`; raises after `raise_after` items. |
| `consume_resumable_flushing(stream)` | In a timeout-0 scope, adds each item to `total`, then flushes. |
| `consume_patiently(stream, seconds)` | In a scope with that timeout, adds each item to `total`. |
| `consume_twice(stream)` | In a timeout-0 scope, reads the stream to the end twice. Returns `[first, second]`. |
| `consume_nested(outer, inner, break_inner)` | In a timeout-0 scope, for each outer item `a`: sets `scratch` to `a`, then for each inner item `b` adds `a * b` to `total`; with `break_inner`, leaves both loops after the first inner item. Returns `total`. |
| `consume_tallying(stream)` | With no scope, adds each item to `total`. Returns `total`. |

The Python fixture project also holds `conformance.smoke`, a few workflows the
end-to-end smoke tests (`tests/test_adapter_python.py`) run through the real
engine and CLI. They aren't part of the kit.

## The scenarios

| File | Tier | What it covers |
|---|---|---|
| `test_core_discovery.py` | core | The manifest: fields, options in wire units, stream configuration, module selection, an empty directory, a module that fails to load. |
| `test_core_execution.py` | core | The process: `ready`, one outcome, exiting unaided, the working directory, output capture, errors, unknown targets, retryability; values round-tripping in every encoded form, canonical maps, files, fragments, large values, non-finite floats. |
| `test_orchestration_children.py` | orchestration | Children and their definitions, argument binding, `select` (first of several, polls, cancellation, timeouts), outcomes, refusals, inputs, stdin closing mid-wait, unknown notifications, groups. |
| `test_orchestration_state.py` | orchestration | Suspension, checkpoints and flush, logs, metrics, assets and blobs, the catalog. |
| `test_streams_producer.py` | streams | Registration, appends and demand, resumption from the head, errors, force-close, refused registration, suspension. |
| `test_streams_consumer.py` | streams | Subscriptions and strides, early exit, acknowledgement, close reasons, and consumption that may suspend: cursors, held writes, resumption, flush, nested loops, the engine deciding. |
| `test_protocol_examples.py` | — | The protocol's examples against its schema (no adapter needed). |

A scenario that fails because of a known defect in the Python adapter is a
strict expected failure whose reason names the defect: it shows in the report,
and starts failing the day the defect is fixed, at which point the mark comes
off.

## The driver

`driver.py`: `discover()` runs discovery; a `Session` is one `execute`
process. Requests are answered by per-method handlers with canned defaults,
which a scenario replaces with `Session.on`. It keeps a small model of what an
engine would hold — children, blobs and assets, catalog versions, and streams
(credits granted to producers; items held for consumers, fed to subscriptions
within their stride and delivery window, and used to answer a `select` on a
stream handle) — because canned answers alone can't drive streams.
