"""Holds the stand-in and the real CLI to the adapter protocol schema.

``adapters/protocol/adapter.schema.json`` describes every message an adapter
and the CLI exchange. The stand-in's connection checks each message it sends
(in the adapter's role) and each one it receives from the real CLI, so every
end-to-end run is also a check of the CLI's side of the protocol, and the
stand-in can't claim an adapter sends something no real adapter may. The
conformance kit (``adapters/conformance/``) holds real adapters to the same
file, which is what keeps the two rigs honest with each other.

A test that writes a message by hand in a way a real adapter never would is
let through by an allowance below, each named and narrowly matched; anything
else that fails is a failure.
"""

import copy
import functools
import json
from pathlib import Path

import jsonschema

SCHEMA_FILE = (
    Path(__file__).resolve().parents[2]
    / "adapters"
    / "protocol"
    / "adapter.schema.json"
)


class ProtocolViolation(AssertionError):
    """A message the protocol schema doesn't allow.

    Either the stand-in has drifted from what a real adapter sends, or the
    real CLI has drifted from the protocol. Both are findings.
    """


@functools.cache
def _schema() -> dict:
    return json.loads(SCHEMA_FILE.read_text())


@functools.cache
def _validator(name: str):
    schema = _schema()
    return jsonschema.Draft202012Validator(
        {"$defs": schema["$defs"], "$ref": f"#/$defs/{name}"}
    )


def _closest(error):
    """The most telling error under a ``oneOf``.

    "Not valid under any of the given schemas" says nothing useful. The
    alternatives are told apart by their ``type``, so the one to report is
    the alternative whose ``type`` matched, and its own complaint.
    """
    while error.context:
        alternatives = {}
        for sub in error.context:
            alternatives.setdefault(sub.relative_schema_path[0], []).append(sub)
        matching = [
            sub
            for subs in alternatives.values()
            if not any(
                list(sub.relative_path) == ["type"]
                and sub.validator in ("const", "enum")
                for sub in subs
            )
            for sub in subs
        ]
        error = jsonschema.exceptions.best_match(matching or error.context)
    return error


def _first_error(name, instance):
    error = jsonschema.exceptions.best_match(_validator(name).iter_errors(instance))
    return None if error is None else _closest(error)


def _violation(what, name, error, msg):
    schema_path = "/".join(str(part) for part in error.absolute_schema_path)
    return ProtocolViolation(
        f"{what} doesn't match adapters/protocol/adapter.schema.json "
        f"(#/$defs/{name}): at {error.json_path}: {error.message} "
        f"[schema path: {schema_path}]\nmessage: {json.dumps(msg)[:2000]}"
    )


def _check(name, instance, what, msg):
    error = _first_error(name, instance)
    if error is not None:
        raise _violation(what, name, error, msg)


# --- Allowances for messages tests write by hand ---


def _walk(node, visit):
    """Apply ``visit`` to every dict and list in ``node``, bottom up."""
    if isinstance(node, dict):
        for value in node.values():
            _walk(value, visit)
    elif isinstance(node, list):
        for value in node:
            _walk(value, visit)
    visit(node)


def _fill_missing_references(msg):
    """A value without ``references``: the file argument in
    tests/test_execution.py::test_blob_argument_round_trip. A real adapter
    always sends the list, empty or not."""

    def visit(node):
        if (
            isinstance(node, dict)
            and node.get("type") in ("inline", "file")
            and "format" in node
            and "references" not in node
        ):
            node["references"] = []

    _walk(msg, visit)


ALLOWANCES = {
    "value without references": _fill_missing_references,
}


def check_sent(msg: dict):
    """Check a message the stand-in sends to the CLI, in the adapter's role."""
    method = msg.get("method")
    name = f"adapter.{method}"
    if not isinstance(method, str) or name not in _schema()["$defs"]:
        raise ProtocolViolation(f"the stand-in sent an unknown message: {msg}")
    error = _first_error(name, msg)
    if error is None:
        return
    # Retry with the allowances applied, so that a message they don't account
    # for still fails with its own error.
    normalised = copy.deepcopy(msg)
    used = []
    for allowance, normalise in ALLOWANCES.items():
        before = json.dumps(normalised, sort_keys=True)
        normalise(normalised)
        if json.dumps(normalised, sort_keys=True) != before:
            used.append(allowance)
    if not used or _first_error(name, normalised) is not None:
        raise _violation(f"the stand-in's {method!r}", name, error, msg)


def check_received(msg: dict, request_method: str | None = None):
    """Check a message the CLI sent to the stand-in.

    A response is checked against the result of the request it answers,
    which only the sender knows, so ``request_method`` names it.
    """
    if "method" in msg:
        method = msg["method"]
        if f"cli.{method}" not in _schema()["$defs"] or method == "response":
            raise ProtocolViolation(f"the CLI sent an unknown message: {msg}")
        _check(f"cli.{method}", msg, f"the CLI's {method!r}", msg)
        return
    _check("cli.response", msg, "the CLI's response", msg)
    if request_method is not None and "error" not in msg:
        _check(
            f"result.{request_method}",
            msg["result"],
            f"the CLI's response to {request_method!r}",
            msg,
        )


def check_manifest(manifest: dict):
    """Check a discovery manifest the stand-in will report."""
    _check("Manifest", manifest, "the stand-in's manifest", manifest)
