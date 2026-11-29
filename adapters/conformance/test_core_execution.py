"""Core tier: the execute process, results, errors and values.

An ``execute`` process writes ``ready`` first, takes one ``execute``, reports
exactly one outcome, and exits by itself — stdin still open — once it has
nothing more to send. Stdin closing before ``execute`` is a clean shutdown.
"""

import json
import os
import time

import pytest

from driver import data_of, decode, file_value, value

pytestmark = pytest.mark.core


def test_ready_comes_first_and_eof_before_execute_exits_cleanly(start, adapter):
    s = start()
    ready = s.wait_ready()
    assert ready["method"] == "ready"
    assert ready["params"]["version"] in (adapter.api_version, "dev")
    # A warm executor waits on stdin, saying nothing more.
    time.sleep(0.3)
    assert len(s.received()) == 1
    s.close_stdin()
    assert s.finish(timeout=5) == 0


@pytest.mark.parametrize(
    ("target", "arguments", "expected"),
    [
        ("echo", [value(7)], 7),
        ("noop", [], None),
        # A trailing argument left out takes the callee's own default.
        ("add", [value(1)], 3),
    ],
    ids=["echo", "noop", "default"],
)
def test_a_result_is_reported_once_and_the_process_exits_unaided(
    start, target, arguments, expected
):
    s = start()
    s.execute(target, *arguments)
    assert s.result() == expected
    result = s.received("execution_result")[0]["params"]
    assert result["execution_id"] == s.execution_id
    # The process exits by itself, without stdin being closed.
    assert s.finish() == 0
    assert s.stdin_closed_at is None
    assert [m["method"] for m in s.received()] == ["ready", "execution_result"]


def test_the_target_runs_in_the_working_directory(start):
    s = start()
    s.execute("cwd")
    assert os.path.realpath(s.result()) == os.path.realpath(s.workdir)
    assert s.finish() == 0


def test_user_output_becomes_log_lines(start):
    s = start()
    s.execute("chatter")
    s.wait_terminal()
    assert s.finish() == 0
    logs = [(p["level"], p.get("template")) for p in s.params("log")]
    assert logs == [(1, "out-1"), (3, "err-1"), (1, "partial")]
    methods = [m["method"] for m in s.received()]
    # The partial line is flushed before the result.
    assert methods.index("execution_result") > max(
        i for i, m in enumerate(methods) if m == "log"
    )


def test_an_error_is_reported_with_its_type_message_and_traceback(start):
    s = start()
    s.execute("fail", value("boom"))
    outcome = s.wait_terminal()
    assert outcome["method"] == "execution_error"
    error = outcome["params"]["error"]
    assert outcome["params"]["execution_id"] == s.execution_id
    assert error["type"]
    assert error["message"] == "boom"
    assert isinstance(error["traceback"], str)
    # Retryability is only stated when the target has a view on it.
    assert "retryable" not in error
    assert s.finish() == 0
    assert not s.received("execution_result")


@pytest.mark.parametrize(
    ("module", "target"),
    [("conformance", "no_such_target"), ("no_such_module", "noop")],
    ids=["target", "module"],
)
def test_an_unknown_target_is_an_execution_error(start, module, target):
    s = start()
    s.execute(target, module=module)
    assert s.wait_terminal()["method"] == "execution_error"
    assert s.finish() == 0


def test_a_target_that_declines_retries_says_so(start):
    s = start()
    s.execute("fail_unretryable")
    outcome = s.wait_terminal()
    assert outcome["method"] == "execution_error"
    assert outcome["params"]["error"]["retryable"] is False
    assert s.finish() == 0


# --- Values ---


def _canonical(data, references):
    """Data with references resolved and maps and sets made order-free, so
    that two encodings of the same value compare equal."""
    if isinstance(data, list):
        return [_canonical(x, references) for x in data]
    if isinstance(data, dict):
        kind = data["type"]
        if kind == "ref":
            return ["ref", references[data["index"]]]
        if kind == "dict":
            items = data["items"]
            pairs = [
                [_canonical(items[i], references), _canonical(items[i + 1], references)]
                for i in range(0, len(items), 2)
            ]
            return ["dict", sorted(pairs, key=json.dumps)]
        if kind == "set":
            return [
                "set",
                sorted(
                    (_canonical(x, references) for x in data["items"]), key=json.dumps
                ),
            ]
        if kind == "tuple":
            return ["tuple", [_canonical(x, references) for x in data["items"]]]
        return data
    return data


_STREAM = {
    "type": "stream",
    "id": "R9:2_0",
    "stride": {"start": 1, "stop": None, "step": 2},
}
_ROUND_TRIPS = {
    "scalars": ([1, -2.5, "text", True, False, None], []),
    "nested arrays": ([[1, [2, []]], []], []),
    "map": (
        {
            "type": "dict",
            "items": ["a", 1, 2, "b", {"type": "tuple", "items": [1, 2]}, None],
        },
        [],
    ),
    "set": ({"type": "set", "items": [3, 1, 2]}, []),
    "tuple": ({"type": "tuple", "items": [1, "two", None]}, []),
    "datetime": ({"type": "datetime", "value": "2024-01-02T03:04:05+00:00"}, []),
    "date": ({"type": "date", "value": "2024-01-02"}, []),
    "time": ({"type": "time", "value": "03:04:05"}, []),
    "duration": ({"type": "duration", "value": 1.5}, []),
    "decimal": ({"type": "decimal", "value": "1.10"}, []),
    "uuid": ({"type": "uuid", "value": "12345678-1234-5678-1234-567812345678"}, []),
    "references": (
        [
            {"type": "ref", "index": 1},
            {"type": "ref", "index": 0},
            {"type": "ref", "index": 2},
        ],
        [
            ["asset", "A9", "bundle", 1, 5],
            ["execution", "R9:2:1", "conformance", "echo"],
            ["input", "R9/i1"],
        ],
    ),
    "stream handle": (_STREAM, []),
}


@pytest.mark.parametrize("case", list(_ROUND_TRIPS))
def test_a_value_round_trips(start, case):
    data, references = _ROUND_TRIPS[case]
    s = start()
    s.execute("echo", value(data, references))
    s.wait_terminal()
    result = decode(s.received("execution_result")[0]["params"]["result"])
    assert _canonical(result.data, result.references) == _canonical(data, references)
    assert s.finish() == 0


def test_equal_maps_encode_identically_whatever_their_order(start):
    results = []
    for order in (["a", "b", 3], [3, "b", "a"]):
        s = start()
        s.execute("make_map", value(order))
        s.wait_terminal()
        results.append(s.received("execution_result")[0]["params"]["result"])
        assert s.finish() == 0
    assert results[0] == results[1]


def test_a_file_backed_argument_is_read(start, tmp_path):
    s = start()
    s.execute("echo", file_value(tmp_path / "arg.json", "x" * 200))
    assert s.result() == "x" * 200
    assert s.finish() == 0


def test_a_bytes_fragment_round_trips(start, tmp_path):
    path = tmp_path / "fragment"
    path.write_bytes(b"hello")
    s = start()
    s.execute(
        "echo",
        value({"type": "ref", "index": 0}, [["fragment", "bytes", str(path), 5, {}]]),
    )
    s.wait_terminal()
    result = decode(s.received("execution_result")[0]["params"]["result"])
    assert result.data == {"type": "ref", "index": 0}
    kind, fmt, location, size, _metadata = result.references[0]
    assert (kind, fmt, size) == ("fragment", "bytes", 5)
    with open(location, "rb") as f:
        assert f.read() == b"hello"
    assert s.finish() == 0


def test_a_large_result_is_inline_or_in_a_file(start):
    s = start()
    s.execute("big", value(200_000))
    s.wait_terminal()
    result = s.received("execution_result")[0]["params"]["result"]
    assert data_of(result) == "x" * 200_000
    assert s.finish() == 0


@pytest.mark.xfail(
    strict=True,
    reason="the Python adapter writes NaN, which isn't JSON: the CLI drops the line and the result is lost",
)
def test_a_non_finite_float_still_produces_valid_json(start):
    s = start()
    s.execute("nan")
    # Every line must still parse; the outcome itself is open (an error, or
    # an agreed encoding).
    s.finish()
    assert s.terminal() is not None
