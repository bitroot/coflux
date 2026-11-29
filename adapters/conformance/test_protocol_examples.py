"""The protocol's examples against its schema.

Needs no adapter. Each file in ``adapters/protocol/examples`` is one message
(``adapter/`` for what an adapter sends, ``cli/`` for what the CLI sends, a
response named ``response.<request method>[.<variant>]``) or a discovery
manifest (``manifest/``). Every message in the schema has at least one.
"""

import json
from pathlib import Path

import jsonschema
import pytest

from driver import SCHEMA, SCHEMA_FILE, schema_error, strict_loads

EXAMPLES = SCHEMA_FILE.parent / "examples"
FILES = sorted(EXAMPLES.glob("*/*.json"))


def _schemas_for(path: Path, message: dict) -> list[tuple[str, object]]:
    kind, name = path.parent.name, path.stem
    method = name.split(".")[0]
    if kind == "manifest":
        return [("Manifest", message)]
    if kind == "adapter":
        assert message["method"] == method
        return [(f"adapter.{method}", message)]
    if method == "response":
        checks = [("cli.response", message)]
        request = name.split(".")[1]
        if "error" not in message:
            checks.append((f"result.{request}", message["result"]))
        return checks
    assert message["method"] == method
    return [(f"cli.{method}", message)]


@pytest.mark.parametrize("path", FILES, ids=lambda p: f"{p.parent.name}/{p.stem}")
def test_an_example_matches_the_schema(path):
    message = strict_loads(path.read_text())
    for name, instance in _schemas_for(path, message):
        assert schema_error(name, instance) is None, schema_error(name, instance)


def test_every_message_has_an_example():
    named = {f"{p.parent.name}.{p.stem.split('.')[0]}" for p in FILES}
    named |= {
        f"result.{p.stem.split('.')[1]}"
        for p in FILES
        if p.stem.startswith("response.")
    }
    messages = {
        name
        for name in SCHEMA["$defs"]
        if name.split(".")[0] in ("adapter", "cli", "result")
    }
    missing = messages - named - {"result.error"}
    assert not missing, f"no example of {sorted(missing)}"


def test_the_schema_is_a_valid_schema():
    jsonschema.Draft202012Validator.check_schema(json.loads(SCHEMA_FILE.read_text()))
