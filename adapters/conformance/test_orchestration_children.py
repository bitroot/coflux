"""Orchestration tier: children, waits, inputs and groups.

A child is submitted with ``submit_execution`` and waited on with ``select``.
Every argument travels, with omitted defaults filled in at the call site, and
so does the callee's whole definition. A blocking wait may suspend; a poll
may not. A ``null`` select result means the wait expired.
"""

import pytest

from driver import NO_REPLY, Refuse, data_of, decode, discover, value

pytestmark = pytest.mark.orchestration


def _ok(data=None):
    return lambda req: {"winner": 0, "status": "ok", "value": value(data)}


def test_a_child_is_submitted_and_awaited(start):
    s = start()
    s.on("select", _ok(42))
    s.execute("call_child", value(7))
    assert s.result() == 42
    assert s.finish() == 0
    (submit,) = s.params("submit_execution")
    assert submit["execution_id"] == s.execution_id
    assert (submit["module"], submit["target"], submit["type"]) == (
        "conformance",
        "echo",
        "task",
    )
    assert [data_of(a) for a in submit["arguments"]] == [7]
    (select,) = s.params("select")
    assert select["handles"] == [{"type": "execution", "id": "R1:2:1"}]
    assert select["suspend"] is True
    assert "timeout_ms" not in select


def test_a_submission_carries_the_callees_definition(start, adapter):
    s = start()
    s.execute("call_many", value(7))
    s.wait_terminal()
    assert s.finish() == 0
    add, configured, stub = s.params("submit_execution")

    assert (add["target"], add["type"]) == ("add", "workflow")
    assert [data_of(a) for a in add["arguments"]] == [7, 2]

    # Exactly the options discovery reports for the target.
    reported = discover(adapter.argv, adapter.fixture, "conformance").targets(
        "conformance"
    )["configured"]
    options = {
        k: v
        for k, v in reported.items()
        if k not in ("module", "name", "type", "parameters", "instruction")
    }
    assert {
        k: v
        for k, v in configured.items()
        if k not in ("execution_id", "module", "target", "arguments", "type")
    } == options
    assert [data_of(a) for a in configured["arguments"]] == [7, 1]

    # A stub submits the target it stands for.
    assert (stub["module"], stub["target"]) == ("other.mod", "remote")
    assert [data_of(a) for a in stub["arguments"]] == [7]

    result = decode(s.received("execution_result")[0]["params"]["result"])
    resolved = [result.references[item["index"]] for item in result.data]
    assert resolved == [
        ["execution", "R1:2:1", "conformance", "add"],
        ["execution", "R1:3:1", "conformance", "configured"],
        ["execution", "R1:4:1", "other.mod", "remote"],
    ]


def test_omitted_defaults_are_bound_at_the_call_site(start):
    s = start()
    s.execute("call_with_defaults", value(7))
    s.wait_terminal()
    assert s.finish() == 0
    submitted = [
        (p["target"], [data_of(a) for a in p["arguments"]])
        for p in s.params("submit_execution")
    ]
    assert submitted == [
        # Left out and spelled out, a default is sent the same way, so the
        # two calls key the same for caching, memoising and deferring.
        ("add", [7, 2]),
        ("add", [7, 2]),
        ("add", [7, 5]),
        ("echo", [7]),
        ("noop", []),
    ]


@pytest.mark.parametrize("mode", ["auto", "explicit"])
def test_select_waits_on_every_handle_and_reads_the_winner_without_asking_again(
    start, mode
):
    s = start()

    def select(req):
        if len(req["params"]["handles"]) == 3:
            return {"winner": 1, "status": "ok", "value": value(10)}
        return None  # the poll finds the loser unresolved

    s.on("select", select)
    s.execute("race", value(mode))
    assert s.result() == [10, "nope"]
    assert s.finish() == 0

    first, poll = s.params("select")  # no third request for the winner
    children = [{"type": "execution", "id": f"R1:{n}:1"} for n in (2, 3, 4)]
    assert first["handles"] == children
    assert first["suspend"] is True
    if mode == "auto":
        assert first["cancel_remaining"] is True
        assert not s.received("cancel")
    else:
        assert "cancel_remaining" not in first
        (cancel,) = s.params("cancel")
        assert cancel["handles"] == [children[0], children[2]]
    # A poll never suspends, and doesn't wait unless asked to.
    assert poll["handles"] == [children[0]]
    assert poll["suspend"] is False
    assert poll["timeout_ms"] == 0


def test_a_wait_in_a_suspense_scope_carries_its_timeout(start):
    s = start()
    s.on("select", lambda req: None)
    s.execute("await_with_timeout", value(2))
    outcome = s.wait_terminal()
    (select,) = s.params("select")
    assert select["timeout_ms"] == 2000
    assert select["suspend"] is True
    # The wait expired: there is no value to return.
    assert outcome["method"] != "execution_result"
    s.close_stdin()
    s.finish()


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        (
            {
                "status": "error",
                "error": {"type": "remote.Failure", "message": "it's 'broken'"},
            },
            "error:it's 'broken'",
        ),
        pytest.param(
            {"status": "error", "error": {"type": "builtins.KeyError", "message": "k"}},
            "error:k",
            marks=pytest.mark.xfail(
                strict=True,
                reason="the Python adapter re-raises a child's KeyError as a KeyError, whose str() re-quotes the message",
            ),
        ),
        ({"status": "cancelled"}, "cancelled"),
        ({"status": "timeout"}, "timeout"),
        ({"status": "abandoned"}, "abandoned"),
        ({"status": "crashed"}, "crashed"),
    ],
    ids=[
        "error",
        "error-type-known-locally",
        "cancelled",
        "timeout",
        "abandoned",
        "crashed",
    ],
)
def test_a_childs_outcome_is_told_apart(start, answer, expected):
    s = start()
    s.on("select", lambda req: {"winner": 0, **answer})
    s.execute("child_outcome")
    assert s.result() == expected
    assert s.finish() == 0


def test_a_refused_request_fails_the_execution(start):
    s = start()
    s.on("submit_execution", lambda req: Refuse("submit_error", "no such target"))
    s.execute("call_child", value(7))
    outcome = s.wait_terminal()
    assert outcome["method"] == "execution_error"
    assert "submit_error" in outcome["params"]["error"]["message"]
    assert s.finish() == 0


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        ({"winner": 0, "status": "ok", "value": value(True)}, True),
        ({"winner": 0, "status": "dismissed"}, "dismissed"),
    ],
    ids=["responded", "dismissed"],
)
def test_an_input_is_submitted_and_awaited(start, answer, expected):
    s = start()
    s.on("select", lambda req: answer)
    s.execute("ask", value("joe"))
    assert s.result() == expected
    assert s.finish() == 0
    (request,) = s.params("submit_input")
    assert request["template"] == "Approve {name}?"
    assert {k: data_of(v) for k, v in request["placeholders"].items()} == {
        "name": "joe"
    }
    assert request["title"] == "Approve"
    assert request["actions"] == ["Yes", "No"]
    (select,) = s.params("select")
    assert select["handles"] == [{"type": "input", "id": "I1"}]
    assert select["suspend"] is True


def test_stdin_closing_during_a_wait_ends_the_process(start):
    s = start()
    s.on("select", lambda req: NO_REPLY)
    s.execute("call_child", value(7))
    s.wait_message("select")
    s.close_stdin()
    s.finish(timeout=5)
    assert not s.received("execution_result")


def test_unknown_notifications_are_ignored(start):
    s = start()

    def select(req):
        s.send_unchecked(
            {"method": "something_new", "params": {"execution_id": s.execution_id}}
        )
        return {"winner": 0, "status": "ok", "value": value(7)}

    s.on("select", select)
    s.execute("call_child", value(7))
    assert s.result() == 7
    assert s.finish() == 0


def test_a_group_is_registered_before_its_children(start):
    s = start()
    s.execute("grouped")
    s.wait_terminal()
    assert s.finish() == 0
    sent = [
        (m["method"], m["params"])
        for m in s.received()
        if m["method"] in ("register_group", "submit_execution")
    ]
    assert [method for method, _ in sent] == [
        "register_group",
        "submit_execution",
        "submit_execution",
        "register_group",
        "submit_execution",
    ]
    assert sent[0][1] == {
        "execution_id": s.execution_id,
        "group_id": 0,
        "name": "batch",
        "concurrency": 2,
    }
    assert sent[1][1]["group_id"] == 0
    assert "group_id" not in sent[2][1]
    # Without a limit the field is left out; without a name it is null.
    assert sent[3][1] == {"execution_id": s.execution_id, "group_id": 1, "name": None}
    assert sent[4][1]["group_id"] == 1
