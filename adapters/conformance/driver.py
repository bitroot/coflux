"""A driver that plays the CLI's side of the adapter protocol.

It runs an adapter's ``discover`` and ``execute`` commands as the CLI does,
speaks JSON Lines to the ``execute`` process, answers its requests, pushes
notifications to it, and records everything that crosses the pipe, so that
scenarios can assert on what the adapter sent.

Every line the adapter writes is checked as it arrives: it must be strict
JSON (``NaN`` isn't), a message the protocol schema allows, and every value
in it must carry data in the shared encoding. Every message the driver sends
is checked against the schema too, so the driver can't drift from what the
real CLI sends: the end-to-end suite holds the real CLI to the same file.

Requests are answered by handlers, one per method. Each has a canned default
(``Session.default_handlers``); a scenario replaces the ones it cares about
with ``Session.on``. Streams need more than canned answers, so the session
carries a small model of them: what the driver has granted a producer, and
what it holds for a consumer (``StreamModel``).
"""

from __future__ import annotations

import json
import subprocess
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import jsonschema

SCHEMA_FILE = Path(__file__).resolve().parents[1] / "protocol" / "adapter.schema.json"
SCHEMA = json.loads(SCHEMA_FILE.read_text())

# How long to wait for anything the adapter should do promptly. Generous,
# because the suite may run in parallel on a loaded machine; a passing
# scenario never waits this long.
TIMEOUT = 10.0

_validators: dict[str, jsonschema.Draft202012Validator] = {}


def validator(name: str) -> jsonschema.Draft202012Validator:
    if name not in _validators:
        _validators[name] = jsonschema.Draft202012Validator(
            {"$defs": SCHEMA["$defs"], "$ref": f"#/$defs/{name}"}
        )
    return _validators[name]


def schema_error(name: str, instance: Any) -> str | None:
    """Why ``instance`` doesn't match ``#/$defs/<name>``, or ``None``."""
    error = jsonschema.exceptions.best_match(validator(name).iter_errors(instance))
    if error is None:
        return None
    # Under a ``oneOf``, report the alternative whose ``type`` matched.
    while error.context:
        groups: dict[Any, list] = {}
        for sub in error.context:
            groups.setdefault(sub.relative_schema_path[0], []).append(sub)
        matching = [
            sub
            for subs in groups.values()
            if not any(
                list(s.relative_path) == ["type"] and s.validator in ("const", "enum")
                for s in subs
            )
            for sub in subs
        ]
        error = jsonschema.exceptions.best_match(matching or error.context)
    path = "/".join(str(p) for p in error.absolute_schema_path)
    return f"#/$defs/{name}: at {error.json_path}: {error.message} [schema: {path}]"


def _reject_constant(name: str) -> Any:
    raise ValueError(f"{name} is not JSON")


def strict_loads(text: str) -> Any:
    """Parse JSON, refusing the ``NaN`` / ``Infinity`` extensions."""
    return json.loads(text, parse_constant=_reject_constant)


# --- Values ---


def value(data: Any = None, references: list | None = None) -> dict:
    """An inline value as the CLI sends one: ``value`` left out when it is
    ``null``, and ``references`` when there are none."""
    result: dict[str, Any] = {"type": "inline", "format": "json"}
    if data is not None:
        result["value"] = data
    if references:
        result["references"] = references
    return result


def file_value(path: Path, data: Any, references: list | None = None) -> dict:
    """A value held in a local file, as the CLI sends a blob-backed one."""
    path.write_text(json.dumps(data))
    result: dict[str, Any] = {"type": "file", "format": "json", "path": str(path)}
    if references:
        result["references"] = references
    return result


@dataclass
class Decoded:
    """An adapter-sent value, with a file-backed one read back in."""

    data: Any
    references: list
    kind: str


def decode(v: dict) -> Decoded:
    if v["type"] == "file":
        data = strict_loads(Path(v["path"]).read_text())
    else:
        data = v.get("value")
    return Decoded(data, v.get("references", []), v["type"])


def data_of(v: dict) -> Any:
    return decode(v).data


def _values_in(node: Any):
    """Every value object in a message."""
    if isinstance(node, dict):
        if node.get("type") in ("inline", "file") and "format" in node:
            yield node
            return
        for child in node.values():
            yield from _values_in(child)
    elif isinstance(node, list):
        for child in node:
            yield from _values_in(child)


# --- Discovery ---


@dataclass
class Discovery:
    returncode: int
    stdout: str
    stderr: str
    manifest: dict | None
    problem: str | None

    def targets(self, module: str | None = None) -> dict[str, dict]:
        """Targets by ``module.name`` (or by name, within ``module``)."""
        assert self.manifest is not None, self.problem
        result = {}
        for target in self.manifest["targets"]:
            if module is None:
                result[f"{target['module']}.{target['name']}"] = target
            elif target["module"] == module:
                result[target["name"]] = target
        return result


def discover(argv: list[str], cwd: Path, *modules: str, timeout=60) -> Discovery:
    """Run ``<argv> discover [modules]`` in ``cwd``, as the CLI does."""
    proc = subprocess.run(
        [*argv, "discover", *modules],
        check=False,
        cwd=cwd,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    manifest = None
    problem = None
    try:
        manifest = strict_loads(proc.stdout)
    except ValueError as e:
        problem = f"stdout is not one JSON document: {e}\n{proc.stdout[:2000]}"
    else:
        error = schema_error("Manifest", manifest)
        if error:
            problem = f"the manifest doesn't match the schema: {error}"
            manifest = None
    return Discovery(proc.returncode, proc.stdout, proc.stderr, manifest, problem)


# --- Execution ---


class Refuse:
    """A handler's answer that refuses the request with an error."""

    def __init__(self, code: str, message: str):
        self.code = code
        self.message = message


# A handler's answer that leaves the request unanswered (the scenario
# answers it later, or never).
NO_REPLY = object()


@dataclass
class Record:
    direction: str  # "in" (from the adapter) or "out" (to it)
    message: dict
    at: float


@dataclass
class StreamModel:
    """What the driver knows about streams, standing in for the engine.

    Producer side: registrations are answered from ``registrations`` (by
    position) or with a fresh stream, and the credits granted to each index
    are counted, so appends can be checked against them.

    Consumer side: ``items`` holds what each stream has (by stream id), and
    ``closed`` how it ended. A subscription is fed from it — respecting the
    view's stride and the subscription's delivery window — and a ``select``
    on a stream handle is answered from it, as the engine would.
    """

    run: str = "R1"
    registrations: dict[int, dict] = field(default_factory=dict)
    granted: dict[int, int] = field(default_factory=dict)
    # Credits to grant each new bounded stream as soon as it registers
    # (``None``: grant nothing until the scenario does).
    auto_grant: int | None = 1000
    items: dict[str, list[Any]] = field(default_factory=dict)
    closed: dict[str, tuple[str, dict | None]] = field(default_factory=dict)
    # Whether subscriptions are fed as they open and as they acknowledge;
    # a scenario that paces delivery itself turns this off and calls
    # ``Session.feed``.
    auto_feed: bool = True


@dataclass
class _Subscription:
    id: int
    stream_id: str
    positions: list[int]
    prefetch: int
    sent: int = 0
    acked: int = 0
    closed: bool = False


class Session:
    """One ``execute`` process, driven from the CLI's side."""

    def __init__(
        self,
        argv: list[str],
        cwd: Path,
        workdir: Path,
        execution_id: str = "R1:1:1",
    ):
        self.argv = argv
        self.cwd = cwd
        self.workdir = workdir
        self.execution_id = execution_id
        self.records: list[Record] = []
        self.violations: list[str] = []
        self.stderr = ""
        self.lines = 0
        self.streams = StreamModel(run=execution_id.split(":")[0])
        self.blobs: dict[str, bytes] = {"blob1": b"hello"}
        self.assets: dict[str, dict[str, list]] = {}
        self.catalog: dict[str, list[dict]] = {}
        self.handlers: dict[str, Callable[[dict], Any]] = dict(self.default_handlers())
        self.listeners: dict[str, list[Callable[[dict], None]]] = {}
        self.killed = False
        self.stdin_closed_at: float | None = None
        self.alive_when_stdin_closed: bool | None = None
        self._children = 0
        self._ids: set[int] = set()
        self._subscriptions: dict[int, _Subscription] = {}
        self._cond = threading.Condition()
        self._write_lock = threading.Lock()
        self._eof = False
        self.proc = subprocess.Popen(
            [*argv, "execute"],
            cwd=cwd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.started_at = time.monotonic()
        self._reader = threading.Thread(target=self._read_stdout, daemon=True)
        self._stderr_reader = threading.Thread(target=self._read_stderr, daemon=True)
        self._reader.start()
        self._stderr_reader.start()

    # -- Plumbing --

    def _read_stderr(self):
        assert self.proc.stderr is not None
        for chunk in iter(lambda: self.proc.stderr.read1(65536), b""):
            with self._cond:
                self.stderr += chunk.decode(errors="replace")

    def _read_stdout(self):
        assert self.proc.stdout is not None
        for raw in self.proc.stdout:
            self._on_line(raw)
        with self._cond:
            self._eof = True
            self._cond.notify_all()

    def _violate(self, problem: str):
        with self._cond:
            self.violations.append(problem)
            self._cond.notify_all()

    def _on_line(self, raw: bytes):
        text = raw.decode(errors="replace")
        self.lines += 1
        if not text.endswith("\n"):
            self._violate(f"line not terminated by a newline: {text[:500]!r}")
        try:
            msg = strict_loads(text)
        except ValueError as e:
            self._violate(f"line {self.lines} is not strict JSON ({e}): {text[:500]!r}")
            return
        if not isinstance(msg, dict) or not isinstance(msg.get("method"), str):
            self._violate(f"line {self.lines} is not a message: {text[:500]!r}")
            return
        method = msg["method"]
        if f"adapter.{method}" not in SCHEMA["$defs"]:
            self._violate(f"unknown method {method!r}: {text[:500]!r}")
            return
        error = schema_error(f"adapter.{method}", msg)
        if error:
            self._violate(f"{method}: {error}\n{text[:2000]}")
        if self.lines == 1 and method != "ready":
            self._violate(f"the first line is {method!r}, not 'ready'")
        for v in _values_in(msg.get("params")):
            try:
                data = decode(v).data
            except (OSError, ValueError) as e:
                self._violate(f"{method}: can't read value {v}: {e}")
                continue
            data_error = schema_error("Data", data)
            if data_error:
                self._violate(
                    f"{method}: value data not in the shared encoding: {data_error}"
                )
        if "id" in msg:
            if msg["id"] in self._ids:
                self._violate(f"request id {msg['id']} used twice")
            self._ids.add(msg["id"])
        with self._cond:
            self.records.append(Record("in", msg, time.monotonic()))
            self._cond.notify_all()
        # The model sees a notification before the scenario's listeners do,
        # so they can act on it (feed a subscription that just opened, say).
        if "id" not in msg:
            self._observe(msg)
        for listener in list(self.listeners.get(method, [])):
            listener(msg)
        if "id" in msg:
            self._answer(msg)

    def send(self, msg: dict):
        """Send a message, checked against the schema as the CLI's."""
        if "method" in msg:
            error = schema_error(f"cli.{msg['method']}", msg)
        else:
            error = schema_error("cli.response", msg)
        assert error is None, f"the driver would send an invalid message: {error}"
        line = json.dumps(msg, separators=(",", ":")) + "\n"
        with self._write_lock:
            assert self.proc.stdin is not None
            if self.proc.stdin.closed:
                return
            try:
                self.proc.stdin.write(line.encode())
                self.proc.stdin.flush()
            except (BrokenPipeError, ValueError):
                return
        with self._cond:
            self.records.append(Record("out", msg, time.monotonic()))
            self._cond.notify_all()

    def send_unchecked(self, msg: dict):
        """Send a message the schema doesn't describe — one from a newer
        CLI, say — bypassing the check ``send`` makes."""
        line = json.dumps(msg, separators=(",", ":")) + "\n"
        with self._write_lock:
            assert self.proc.stdin is not None
            self.proc.stdin.write(line.encode())
            self.proc.stdin.flush()
        with self._cond:
            self.records.append(Record("out", msg, time.monotonic()))
            self._cond.notify_all()

    def push(self, method: str, **params):
        """Send a notification for this execution."""
        self.send(
            {"method": method, "params": {"execution_id": self.execution_id, **params}}
        )

    def respond(self, request: dict, result: Any = None, error: Refuse | None = None):
        msg: dict[str, Any] = {"id": request["id"], "result": None if error else result}
        if error is not None:
            msg["error"] = {"code": error.code, "message": error.message}
        else:
            result_error = schema_error(f"result.{request['method']}", result)
            assert result_error is None, f"invalid canned result: {result_error}"
        self.send(msg)

    def later(self, delay: float, fn: Callable[[], None]):
        """Run ``fn`` after ``delay`` seconds, off the reader thread."""
        timer = threading.Timer(delay, fn)
        timer.daemon = True
        timer.start()

    def close_stdin(self):
        with self._write_lock:
            assert self.proc.stdin is not None
            if not self.proc.stdin.closed:
                self.alive_when_stdin_closed = self.proc.poll() is None
                self.stdin_closed_at = time.monotonic()
                try:
                    self.proc.stdin.close()
                except BrokenPipeError:
                    pass

    def kill(self):
        if self.proc.poll() is None:
            self.killed = True
            self.proc.kill()
        self.proc.wait()

    # -- Answering --

    def on(self, method: str, handler: Callable[[dict], Any]):
        """Answer ``method`` requests with ``handler(request)``: a result, a
        ``Refuse``, or ``NO_REPLY``."""
        self.handlers[method] = handler

    def listen(self, method: str, listener: Callable[[dict], None]):
        """Call ``listener(message)`` for every ``method`` message received."""
        self.listeners.setdefault(method, []).append(listener)

    def _answer(self, request: dict):
        handler = self.handlers.get(request["method"])
        if handler is None:
            self._violate(f"no handler for request {request['method']!r}")
            return
        result = handler(request)
        if result is NO_REPLY:
            return
        if isinstance(result, Refuse):
            self.respond(request, error=result)
        else:
            self.respond(request, result)

    def default_handlers(self) -> dict[str, Callable[[dict], Any]]:
        return {
            "submit_execution": self._submit_execution,
            "select": self._select,
            "stream_register": self._stream_register,
            "suspend": self._suspend,
            "flush": lambda req: {},
            "cancel": lambda req: {},
            "persist_asset": self._persist_asset,
            "get_asset": self._get_asset,
            "download_blob": self._download_blob,
            "upload_blob": self._upload_blob,
            "catalog_publish": self._catalog_publish,
            "catalog_get": self._catalog_get,
            "submit_input": lambda req: {"input_id": "I1"},
        }

    def _submit_execution(self, req):
        self._children += 1
        p = req["params"]
        return {
            "execution_id": f"{self.streams.run}:{self._children + 1}:1",
            "module": p["module"],
            "target": p["target"],
        }

    def _select(self, req):
        handle = req["params"]["handles"][0]
        if handle["type"] == "stream":
            return self.stream_available(handle["id"], handle["sequence"])
        if handle["type"] == "catalog":
            versions = self.catalog.get(handle["path"], [])
            past = handle.get("number", 0)
            for version in versions:
                if version["number"] > past:
                    return {
                        "winner": 0,
                        "status": "ok",
                        "value": value(version["number"]),
                    }
            return None
        return {"winner": 0, "status": "ok", "value": value(None)}

    def _suspend(self, req):
        # The engine aborts a suspended execution, which closes stdin.
        self.later(0.2, self.close_stdin)
        return {}

    def _persist_asset(self, req):
        p = req["params"]
        entries: dict[str, list] = {}
        for path, local in (p.get("paths") or {}).items():
            content = Path(local).read_bytes()
            key = f"blob-{len(self.blobs) + 1}"
            self.blobs[key] = content
            entries[path] = [key, len(content), {}]
        entries.update(p.get("entries") or {})
        asset_id = f"A{len(self.assets) + 1}"
        self.assets[asset_id] = entries
        name = (p.get("metadata") or {}).get("name")
        size = sum(entry[1] for entry in entries.values())
        return {
            "asset_id": asset_id,
            "reference": ["asset", asset_id, name, len(entries), size],
        }

    def _get_asset(self, req):
        entries = self.assets.get(req["params"]["asset_id"])
        if entries is None:
            return Refuse("get_asset_error", "asset not found")
        return {"entries": entries}

    def _download_blob(self, req):
        p = req["params"]
        content = self.blobs.get(p["blob_key"])
        if content is None:
            return Refuse("download_error", "blob not found")
        offset = p.get("offset", 0)
        end = offset + p["length"] if "length" in p else None
        Path(p["target_path"]).write_bytes(content[offset:end])
        return {}

    def _upload_blob(self, req):
        content = Path(req["params"]["source_path"]).read_bytes()
        key = f"blob-{len(self.blobs) + 1}"
        self.blobs[key] = content
        return {"blob_key": key}

    def _catalog_publish(self, req):
        p = req["params"]
        versions = self.catalog.setdefault(p["path"], [])
        versions.append({"number": len(versions) + 1, "value": p["value"]})
        return {"number": len(versions)}

    def _catalog_get(self, req):
        p = req["params"]
        versions = self.catalog.get(p["path"], [])
        if "number" in p:
            found = [v for v in versions if v["number"] == p["number"]]
        else:
            found = versions[-1:] if self.catalog_visible else []
        if not found:
            return {"version": None}
        v = found[0]
        return {"version": {"number": v["number"], "value": _as_cli_value(v["value"])}}

    # Whether ``catalog_get`` without a number sees what has been published:
    # the engine's snapshot, which a scenario can hide.
    catalog_visible = True

    # -- Streams --

    def _stream_register(self, req):
        p = req["params"]
        position = p["position"]
        reg = self.streams.registrations.get(position, {"index": position, "head": -1})
        index = reg["index"]
        result = {
            "id": f"{self.streams.run}:1_{index}",
            "index": index,
            "head": reg["head"],
        }
        self.streams.granted.setdefault(index, 0)
        if "buffer" in p and self.streams.auto_grant:
            n = self.streams.auto_grant
            self.later(0.01, lambda: self.grant(index, n))
        return result

    def grant(self, index: int, n: int):
        """Let the producer of stream ``index`` append ``n`` more items."""
        self.streams.granted[index] = self.streams.granted.get(index, 0) + n
        self.push("stream_demand", index=index, n=n)

    def stream_available(self, stream_id: str, sequence: int):
        items = self.streams.items.get(stream_id, [])
        if sequence < len(items) or stream_id in self.streams.closed:
            return {"winner": 0, "status": "ok"}
        return None

    def _observe(self, msg: dict):
        method = msg["method"]
        p = msg["params"]
        if method == "stream_subscribe":
            stride = p.get("stride") or {"start": 0, "stop": None, "step": 1}
            positions = _stride_positions(stride, p["from_sequence"])
            sub = _Subscription(
                p["subscription_id"], p["stream_id"], positions, p["prefetch"]
            )
            self._subscriptions[sub.id] = sub
            if self.streams.auto_feed:
                self.feed(sub.id)
        elif method == "stream_ack":
            sub = self._subscriptions.get(p["subscription_id"])
            if sub is not None:
                sub.acked = p["count"]
                if self.streams.auto_feed:
                    self.feed(sub.id)
        elif method == "stream_unsubscribe":
            sub = self._subscriptions.get(p["subscription_id"])
            if sub is not None:
                sub.closed = True

    def subscription(self, subscription_id: int = 0) -> _Subscription:
        return self._subscriptions[subscription_id]

    def feed(self, subscription_id: int, limit: int | None = None):
        """Push what the model holds for a subscription, within its window
        (and at most ``limit`` items), then its close if the stream has
        closed and everything has been delivered."""
        sub = self._subscriptions.get(subscription_id)
        if sub is None or sub.closed:
            return
        items = self.streams.items.get(sub.stream_id, [])
        batch = []
        while (
            sub.sent < len(sub.positions)
            and sub.positions[sub.sent] < len(items)
            and sub.sent - sub.acked < sub.prefetch
            and (limit is None or len(batch) < limit)
        ):
            sequence = sub.positions[sub.sent]
            batch.append([sequence, items[sequence]])
            sub.sent += 1
        if batch:
            self.push("stream_items", subscription_id=sub.id, items=batch)
        exhausted = sub.sent >= len(sub.positions) or (
            sub.positions[sub.sent] >= len(items)
            if sub.sent < len(sub.positions)
            else True
        )
        if sub.stream_id in self.streams.closed and exhausted:
            reason, error = self.streams.closed[sub.stream_id]
            sub.closed = True
            params: dict[str, Any] = {"subscription_id": sub.id, "reason": reason}
            if error is not None:
                params["error"] = error
            self.push("stream_closed", **params)

    # -- Starting and waiting --

    def wait_ready(self, timeout=TIMEOUT) -> dict:
        self.wait(lambda: self.received(), timeout, "the ready message")
        return self.received()[0]

    def execute(
        self,
        target: str,
        *arguments: dict,
        module: str = "conformance",
        streams: dict | None = None,
        checkpoints: dict | None = None,
        working_dir: bool = True,
    ):
        """Wait for ``ready``, then send ``execute``."""
        self.wait_ready()
        params: dict[str, Any] = {
            "execution_id": self.execution_id,
            "module": module,
            "target": target,
            "arguments": list(arguments),
        }
        if working_dir:
            params["working_dir"] = str(self.workdir)
        if streams is not None:
            params["streams"] = streams
        if checkpoints:
            params["checkpoints"] = checkpoints
        self.send({"method": "execute", "params": params})

    def wait(self, predicate: Callable[[], Any], timeout=TIMEOUT, what="a condition"):
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                result = predicate()
                if result:
                    return result
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError(
                        f"timed out after {timeout}s waiting for {what}\n{self.report()}"
                    )
                self._cond.wait(min(remaining, 0.05))

    def wait_message(self, method: str, timeout=TIMEOUT, where=None) -> dict:
        def found():
            matches = self.received(method)
            if where is not None:
                matches = [m for m in matches if where(m)]
            return matches[0] if matches else None

        return self.wait(found, timeout, f"a {method!r} message")

    def wait_terminal(self, timeout=TIMEOUT) -> dict:
        """The execution's outcome: its result, error or suspend request."""
        return self.wait(
            lambda: self.terminal(), timeout, "a result, an error or a suspend request"
        )

    def wait_exit(self, timeout=TIMEOUT) -> int:
        """Wait for the process to exit by itself; fail if it doesn't."""
        deadline = time.monotonic() + timeout
        while self.proc.poll() is None:
            if time.monotonic() > deadline:
                raise AssertionError(
                    f"the adapter did not exit within {timeout}s\n{self.report()}"
                )
            time.sleep(0.02)
        self._reader.join(timeout=TIMEOUT)
        self._stderr_reader.join(timeout=TIMEOUT)
        return self.proc.returncode

    def finish(self, *, exits=True, allow_stderr=False, timeout=TIMEOUT) -> int | None:
        """Check what every scenario checks: nothing invalid was written,
        nothing reached stderr, and the process ended by itself."""
        code = None
        if exits:
            code = self.wait_exit(timeout)
        else:
            self.kill()
            self._reader.join(timeout=TIMEOUT)
            self._stderr_reader.join(timeout=TIMEOUT)
        assert not self.violations, "protocol violations:\n" + "\n".join(
            self.violations
        )
        if not allow_stderr:
            assert self.stderr == "", f"the adapter wrote to stderr:\n{self.stderr}"
        return code

    # -- Reading the transcript --

    def received(self, method: str | None = None) -> list[dict]:
        return [
            r.message
            for r in list(self.records)
            if r.direction == "in" and (method is None or r.message["method"] == method)
        ]

    def params(self, method: str) -> list[dict]:
        return [m["params"] for m in self.received(method)]

    def terminal(self) -> dict | None:
        for m in self.received():
            if m["method"] in ("execution_result", "execution_error", "suspend"):
                return m
        return None

    def result(self, timeout=TIMEOUT) -> Any:
        """The execution's result data; fails on any other outcome."""
        outcome = self.wait_terminal(timeout)
        assert outcome["method"] == "execution_result", (
            f"expected a result, got {json.dumps(outcome)[:2000]}\n{self.report()}"
        )
        return data_of(outcome["params"]["result"])

    def index_of(self, message: dict) -> int:
        """Position of a message in the whole transcript, both directions."""
        for i, r in enumerate(list(self.records)):
            if r.message is message:
                return i
        raise ValueError("message not in the transcript")

    def report(self) -> str:
        lines = []
        for r in list(self.records)[-60:]:
            arrow = "<-" if r.direction == "in" else "->"
            lines.append(f"  {arrow} {json.dumps(r.message)[:300]}")
        parts = ["transcript (last 60):", *lines]
        if self.violations:
            parts += ["violations:", *self.violations]
        if self.stderr:
            parts += ["stderr:", self.stderr[-3000:]]
        return "\n".join(parts)


def _stride_positions(
    stride: dict, from_sequence: int, horizon: int = 10_000
) -> list[int]:
    stop = stride["stop"] if stride["stop"] is not None else horizon
    return [
        s for s in range(stride["start"], stop, stride["step"]) if s >= from_sequence
    ]


def _as_cli_value(v: dict) -> dict:
    """An adapter-sent value as the CLI would hand it back: inline, with
    ``value`` and empty ``references`` left out."""
    decoded = decode(v)
    return value(decoded.data, decoded.references or None)


def api_version_from(version_file: Path) -> str:
    """The protocol version for a release: ``0.<minor>`` before 1.0,
    ``<major>`` after."""
    text = version_file.read_text().strip().removesuffix("-dev")
    major, minor, *_ = text.split(".")
    return f"0.{minor}" if major == "0" else major
