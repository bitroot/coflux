"""Fixture targets for the adapter conformance kit, written with the Python SDK.

The kit (``adapters/conformance/``) plays the CLI against a real adapter
process and asserts on what crosses the wire. Every adapter supplies the same
targets, described language-neutrally in the kit's README; this is the
Python adapter's copy. The behaviour of each target is part of the contract —
the kit asserts on the messages it produces — so change one here only
together with its description there.

The targets are grouped by the tier that first needs them: core (discovery,
execution, values, errors), orchestration (children, waits, suspension,
checkpoints, groups, logs, metrics, assets, catalog, inputs) and streams.
"""

from __future__ import annotations

import math
import os
import sys

import coflux as cf

# --- Core ---


@cf.task()
def noop():
    return None


@cf.task()
def echo(value):
    return value


@cf.workflow()
def add(a, b=2):
    """Adds two numbers."""
    return a + b


@cf.task(
    wait="y",
    cache=cf.Cache(60, params="x", namespace="ns", version="v1"),
    retries=cf.Retries(3, backoff=(1, 10)),
    defer=cf.Defer(params="x"),
    delay=5,
    memo=True,
    requires={"region": "eu"},
    timeout=30,
    concurrency=cf.Concurrency(2, params="x", namespace="pool"),
)
def configured(x, y):
    return x


@cf.task(recurrent=True)
def recurring():
    return None


@cf.task(concurrency=3)
def limited():
    return None


@cf.task(concurrency=cf.Concurrency(2, params=True))
def limited_by_all(x):
    return x


@cf.stub("other.mod", name="remote")
def remote_stub(x): ...


@cf.task()
def cwd():
    return os.getcwd()


@cf.task()
def chatter():
    print("out-1")
    print("err-1", file=sys.stderr)
    sys.stdout.write("partial")


@cf.task()
def big(n):
    return "x" * n


@cf.task()
def nan():
    return math.nan


@cf.task()
def make_map(order):
    entries = {"a": 1, "b": 2, 3: "c"}
    return {key: entries[key] for key in order}


@cf.task()
def fail(message):
    raise RuntimeError(message)


@cf.task(retries=cf.Retries(2, when=lambda _e: False))
def fail_unretryable():
    raise RuntimeError("not worth retrying")


# --- Orchestration ---


@cf.task()
def call_child(x):
    return echo.submit(x).result()


@cf.task()
def call_many(x):
    return [add.submit(x), configured.submit(x, 1), remote_stub.submit(x)]


@cf.task()
def call_with_defaults(x):
    return [
        add.submit(x),
        add.submit(x, 2),
        add.submit(x, 5),
        echo.submit(x),
        noop.submit(),
    ]


@cf.task()
def race(mode):
    handles = [echo.submit(i) for i in range(3)]
    if mode == "auto":
        winner, remaining = cf.select(handles, cancel_remaining=True)
    else:
        winner, remaining = cf.select(handles)
        cf.cancel(remaining)
    return [winner.result(), remaining[0].poll(default="nope")]


@cf.task()
def await_with_timeout(seconds):
    with cf.suspense(seconds):
        return echo.submit(1).result()


@cf.task()
def child_outcome():
    try:
        echo.submit(1).result()
    except cf.ExecutionError as e:
        return f"error:{e}"
    except cf.ExecutionCancelled:
        return "cancelled"
    except cf.ExecutionTimeout:
        return "timeout"
    except cf.ExecutionAbandoned:
        return "abandoned"
    except cf.ExecutionCrashed:
        return "crashed"
    return "ok"


_approve = cf.Prompt("Approve {name}?", title="Approve", actions=("Yes", "No"))


@cf.task()
def ask(name):
    try:
        return _approve(name=name)
    except cf.InputDismissed:
        return "dismissed"


@cf.task()
def suspend_for(seconds):
    cf.suspend(seconds)


_cleanup = cf.Checkpoint("cleanup", default=0)


@cf.task()
def suspend_with_cleanup():
    try:
        cf.suspend()
    finally:
        _cleanup.set(1)


_count = cf.Checkpoint("count", default=0)


@cf.task()
def counter():
    return _count.update(lambda n: n + 1)


@cf.task()
def counter_reset_flush():
    _count.set(1)
    _count.reset()
    _count.set(2)
    cf.flush()
    return _count.get()


@cf.task()
def grouped():
    with cf.group("batch", concurrency=2):
        inside = echo.submit(1)
    outside = echo.submit(2)
    with cf.group():
        unnamed = echo.submit(3)
    return [inside, outside, unnamed]


@cf.task()
def log_all():
    cf.log_debug("debug")
    cf.log_info("hello {name}", name="world")
    cf.log_warning("warning")
    cf.log_error("error")


@cf.task()
def metrics():
    loss = cf.Metric(
        "loss",
        group=cf.MetricGroup("train", units="epoch"),
        scale=cf.MetricScale(units="%"),
    )
    loss.record(0.5, at=1)
    loss.record(0.25)


@cf.task()
def make_asset():
    os.makedirs("out", exist_ok=True)
    with open(os.path.join("out", "a.txt"), "w") as f:
        f.write("hello")
    return cf.asset("out/a.txt", name="bundle")


@cf.task()
def read_asset(asset):
    entry = asset.entries[0]
    return [[entry.path, entry.size], entry.read(1, 3).decode()]


@cf.task()
def catalog_roundtrip(path, value):
    catalog = cf.Catalog(path)
    number = catalog.publish(value)
    return [number, catalog.current()]


@cf.task()
def catalog_next(path):
    cf.Catalog(path).next()


@cf.task()
def catalog_wait_any(path):
    cf.select([cf.Catalog(path)])
    return "changed"


# --- Streams ---


@cf.task()
def produce(n):
    yield from range(n)


@cf.task()
def produce_chatty(n):
    print("producing")
    yield from range(n)


@cf.task(streams=cf.Streams(buffer=None))
def produce_unbounded(n):
    yield from range(n)


@cf.task(streams=cf.Streams(buffer=5, timeout=0.25))
def produce_forever():
    i = 0
    while True:
        yield i
        i += 1


def _count_to(n):
    yield from range(n)


@cf.task()
def produce_pair():
    return [cf.stream(_count_to(2)), cf.stream(_count_to(2))]


@cf.task()
def produce_then_fail(n):
    yield from range(n)
    raise ValueError("producer failed")


@cf.task()
def produce_then_suspend(n):
    yield from range(n)
    cf.suspend()


def _forever():
    i = 0
    while True:
        yield i
        i += 1


def _then_suspend():
    yield 0
    cf.suspend()


@cf.task()
def produce_suspend_with_sibling():
    return [
        cf.stream(_forever(), buffer=None),
        cf.stream(_then_suspend(), buffer=None),
    ]


@cf.task()
def consume(stream):
    return list(stream)


@cf.task()
def consume_first(stream):
    for item in stream:
        return item


@cf.task()
def consume_outcome(stream):
    try:
        return f"complete:{len(list(stream))}"
    except cf.ExecutionError as e:
        return f"errored:{e}"
    except cf.ExecutionCancelled:
        return "cancelled"
    except cf.ExecutionTimeout:
        return "timeout"
    except cf.ExecutionAbandoned:
        return "abandoned"
    except cf.ExecutionCrashed:
        return "crashed"


_total = cf.Checkpoint("total", default=0)
_scratch = cf.Checkpoint("scratch", default=None)
_finished = cf.Checkpoint("finished", default=False)


@cf.task()
def consume_resumable(stream, stop_after):
    consumed = 0
    with cf.suspense(0):
        for item in stream:
            # Written twice and once reset, so that what is published for
            # the item is the net effect: the last write, and the reset.
            total = _total.get()
            _total.set(total)
            _total.set(total + item)
            _scratch.set(item)
            _scratch.reset()
            consumed += 1
            if stop_after is not None and consumed >= stop_after:
                break
    _finished.set(True)
    return _total.get()


@cf.task()
def consume_resumable_raising(stream, raise_after):
    consumed = 0
    with cf.suspense(0):
        for item in stream:
            _total.set(_total.get() + item)
            consumed += 1
            if consumed >= raise_after:
                raise RuntimeError("stopped mid-item")
    return _total.get()


@cf.task()
def consume_resumable_flushing(stream):
    with cf.suspense(0):
        for item in stream:
            _total.set(_total.get() + item)
            cf.flush()
    return _total.get()


@cf.task()
def consume_patiently(stream, seconds):
    with cf.suspense(seconds):
        for item in stream:
            _total.set(_total.get() + item)
    return _total.get()


@cf.task()
def consume_twice(stream):
    with cf.suspense(0):
        first = list(stream)
        second = list(stream)
    return [first, second]


@cf.task()
def consume_nested(outer, inner, break_inner):
    with cf.suspense(0):
        for a in outer:
            _scratch.set(a)
            for b in inner:
                _total.set(_total.get() + a * b)
                if break_inner:
                    break
            if break_inner:
                break
    return _total.get()


@cf.task()
def consume_tallying(stream):
    for item in stream:
        _total.set(_total.get() + item)
    return _total.get()
