"""Streams tier: producing.

A producer registers each stream by request, in order, and embeds the id the
reply gives as ``{"type": "stream", "id": ...}``. Appends and closes carry
the reply's index; sequences start after the reply's head. A bounded stream
takes a credit (``stream_demand``) before pulling each item, including the
pull that finds it exhausted; an unbounded one never waits. The process
stays up until every stream has finished.
"""

import time

import pytest

from driver import Refuse, data_of, value

pytestmark = pytest.mark.streams


def _appends(s, index=None):
    return [
        (p["index"], p["sequence"], data_of(p["value"]))
        for p in s.params("stream_append")
        if index is None or p["index"] == index
    ]


def test_a_stream_is_registered_appended_and_closed(start):
    s = start()
    s.execute("produce", value(3))
    s.wait_message("stream_close")
    assert s.finish() == 0
    (register,) = s.params("stream_register")
    assert register == {"execution_id": s.execution_id, "position": 0, "buffer": 0}
    assert s.result() == {"type": "stream", "id": "R1:1_0"}
    assert _appends(s) == [(0, 0, 0), (0, 1, 1), (0, 2, 2)]
    (close,) = s.params("stream_close")
    assert close == {"execution_id": s.execution_id, "index": 0}


@pytest.mark.xfail(
    strict=True,
    reason="the Python adapter stops capturing output before a generator body runs, so print() there writes raw text into the protocol stream",
)
def test_output_from_a_stream_body_becomes_log_lines(start):
    s = start()
    s.execute("produce_chatty", value(1))
    s.finish()
    assert [(p["level"], p["template"]) for p in s.params("log")] == [(1, "producing")]


def test_an_unbounded_stream_appends_without_demand(start):
    s = start()
    s.execute("produce_unbounded", value(3))
    s.wait_message("stream_close")
    assert s.finish() == 0
    (register,) = s.params("stream_register")
    assert "buffer" not in register
    assert _appends(s) == [(0, 0, 0), (0, 1, 1), (0, 2, 2)]
    assert not [r for r in s.records if r.message.get("method") == "stream_demand"]


def test_the_execute_streams_override_the_targets_own(start):
    s = start()
    s.execute("produce", value(2), streams={"buffer": 1, "timeout_ms": 500})
    s.wait_message("stream_close")
    assert s.finish() == 0
    (register,) = s.params("stream_register")
    assert (register["buffer"], register["timeout_ms"]) == (1, 500)


def test_appends_never_exceed_the_demand_granted(start):
    s = start()
    s.streams.auto_grant = None
    s.execute("produce", value(3))
    s.wait_message("stream_register")
    time.sleep(0.5)
    assert not s.received("stream_append")
    s.grant(0, 1)
    s.wait(lambda: len(s.received("stream_append")) == 1, what="one append")
    time.sleep(0.3)
    assert len(s.received("stream_append")) == 1
    s.grant(0, 2)
    s.wait(lambda: len(s.received("stream_append")) == 3, what="three appends")
    time.sleep(0.3)
    # Three items take three credits; finding the end takes a fourth.
    assert not s.received("stream_close")
    s.grant(0, 1)
    s.wait_message("stream_close")
    assert s.finish() == 0


def test_demand_granted_before_the_register_reply_is_kept(start):
    s = start()
    s.streams.auto_grant = None

    def register(req):
        # The engine grants while handling the registration, so the grant
        # can overtake the reply.
        s.push("stream_demand", index=0, n=4)
        return {"id": "R1:1_0", "index": 0, "head": -1}

    s.on("stream_register", register)
    s.execute("produce", value(3))
    s.wait_message("stream_close")
    assert s.finish() == 0
    assert len(s.received("stream_append")) == 3


def test_streams_are_registered_by_position_and_resume_from_the_head(start):
    s = start()
    s.streams.registrations = {0: {"index": 3, "head": 4}, 1: {"index": 7, "head": -1}}
    s.execute("produce_pair")
    s.wait(lambda: len(s.received("stream_close")) == 2, what="both closes")
    assert s.finish() == 0
    assert [p["position"] for p in s.params("stream_register")] == [0, 1]
    assert _appends(s, 3) == [(3, 5, 0), (3, 6, 1)]
    assert _appends(s, 7) == [(7, 0, 0), (7, 1, 1)]
    assert s.result() == [
        {"type": "stream", "id": "R1:1_3"},
        {"type": "stream", "id": "R1:1_7"},
    ]


def test_a_failing_body_closes_its_stream_with_the_error(start):
    s = start()
    s.execute("produce_then_fail", value(2))
    s.wait_message("stream_close")
    assert s.finish() == 0
    (close,) = s.params("stream_close")
    assert close["error"]["message"] == "producer failed"
    assert close["error"]["type"]
    assert isinstance(close["error"]["traceback"], str)
    # The execution itself succeeded: its result is the stream.
    assert s.terminal()["method"] == "execution_result"
    assert len(s.received("stream_append")) == 2


def test_a_force_closed_stream_stops_without_closing_it(start):
    s = start()
    s.streams.auto_grant = None
    s.execute("produce_forever")
    s.wait_message("stream_register")
    s.grant(0, 3)
    s.wait(lambda: len(s.received("stream_append")) == 3, what="three appends")
    s.push("stream_force_close", index=0, reason="timeout")
    assert s.finish() == 0
    assert len(s.received("stream_append")) <= 4
    assert not s.received("stream_close")


def test_a_refused_registration_fails_the_execution(start):
    s = start()
    s.on("stream_register", lambda req: Refuse("stream_register_error", "refused"))
    s.execute("produce", value(2))
    assert s.wait_terminal()["method"] == "execution_error"
    assert s.finish() == 0
    assert not s.received("stream_append")


def test_a_body_that_suspends_leaves_its_stream_open(start):
    s = start()
    s.execute("produce_then_suspend", value(1))
    request = s.wait_message("suspend")
    assert s.finish() == 0
    assert len(s.received("stream_append")) == 1
    assert not s.received("stream_close")
    assert "execute_after" not in request["params"]


def test_a_suspension_in_one_stream_stops_the_others(start):
    s = start()
    s.execute("produce_suspend_with_sibling")
    s.wait_message("suspend")
    assert s.finish() == 0
    assert not s.received("stream_close")
    # The sibling stopped: nothing more after the suspend request.
    methods = [m["method"] for m in s.received()]
    assert "stream_append" not in methods[methods.index("suspend") :]
