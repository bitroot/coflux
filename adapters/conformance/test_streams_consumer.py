"""Streams tier: consuming.

A consumer subscribes with a subscription id it chooses, ``from_sequence``,
a delivery window (``prefetch``) and the handle's stride, acknowledges
cumulatively as items are processed, and unsubscribes exactly once.

Inside a suspense scope it keeps a cursor checkpoint per view (named with a
leading ``_``, which is reserved for the adapter), publishes what the loop
body derived from an item together with the cursor advance that retires it,
asks the engine before suspending, and resumes at the cursor.
"""

import pytest

from driver import data_of, value

pytestmark = pytest.mark.streams

STREAM = "R9:2_0"


def _handle(stride=None):
    data = {"type": "stream", "id": STREAM}
    if stride:
        data["stride"] = stride
    return value(data)


def _deltas(s):
    """Checkpoint updates as ``(set, reset)``, with data decoded."""
    return [
        (
            {k: data_of(v) for k, v in p.get("set", {}).items()},
            p.get("reset", []),
        )
        for p in s.params("checkpoint_update")
    ]


def _cursors(delta):
    return {k: v for k, v in delta.items() if k.startswith("_")}


def _checkpoints(s):
    """The checkpoint state the updates leave, as the next attempt gets it."""
    state = {}
    for set_, reset in _deltas(s):
        state.update(set_)
        for name in reset:
            state.pop(name, None)
    return {k: value(v) for k, v in state.items()}


def test_a_stream_is_consumed_to_the_end(start):
    s = start()
    s.streams.items[STREAM] = [value(1), value(2), value(3)]
    s.streams.closed[STREAM] = ("complete", None)
    s.execute("consume", _handle())
    assert s.result() == [1, 2, 3]
    assert s.finish() == 0
    (subscribe,) = s.params("stream_subscribe")
    assert subscribe["stream_id"] == STREAM
    assert subscribe["from_sequence"] == 0
    assert subscribe["prefetch"] >= 1
    assert subscribe["stride"] == {"start": 0, "stop": None, "step": 1}
    # Released exactly once, though the stream released its side first.
    assert len(s.received("stream_unsubscribe")) == 1


def test_a_view_subscribes_with_its_stride(start):
    s = start()
    s.streams.items[STREAM] = [value(i) for i in range(6)]
    s.streams.closed[STREAM] = ("complete", None)
    s.execute("consume", _handle({"start": 1, "stop": None, "step": 2}))
    assert s.result() == [1, 3, 5]
    assert s.finish() == 0
    (subscribe,) = s.params("stream_subscribe")
    assert subscribe["stride"] == {"start": 1, "stop": None, "step": 2}


def test_leaving_early_unsubscribes_before_the_result(start):
    s = start()
    s.streams.items[STREAM] = [value(1), value(2)]
    s.execute("consume_first", _handle())
    assert s.result() == 1
    assert s.finish() == 0
    methods = [m["method"] for m in s.received()]
    assert methods.count("stream_unsubscribe") == 1
    assert methods.index("stream_unsubscribe") < methods.index("execution_result")


def test_acks_are_cumulative_and_sent_before_waiting(start):
    s = start()
    s.streams.items[STREAM] = [value(1), value(2), value(3)]
    s.streams.closed[STREAM] = ("complete", None)
    s.streams.auto_feed = False
    # One item at a time: the next only once the last is acknowledged, so
    # an ack held back would stall the consumer.
    s.listen("stream_subscribe", lambda m: s.feed(0, limit=1))
    s.listen("stream_ack", lambda m: s.feed(0, limit=1))
    s.execute("consume", _handle())
    assert s.result() == [1, 2, 3]
    assert s.finish() == 0
    acks = [(p["count"], p["sequence"]) for p in s.params("stream_ack")]
    assert acks[:2] == [(1, 0), (2, 1)]
    counts = [count for count, _ in acks]
    assert counts == sorted(counts) and counts[-1] <= 3


@pytest.mark.parametrize(
    ("reason", "error", "expected"),
    [
        ("complete", None, "complete:1"),
        (
            "errored",
            {
                "type": "remote.Failure",
                "message": "producer failed",
                "frames": [["p.py", 3, "gen", "raise"]],
            },
            "errored:producer failed",
        ),
        ("cancelled", None, "cancelled"),
        ("timeout", None, "timeout"),
        ("abandoned", None, "abandoned"),
        ("crashed", None, "crashed"),
    ],
)
def test_a_close_reason_is_told_apart(start, reason, error, expected):
    s = start()
    s.streams.items[STREAM] = [value(1)]
    s.streams.closed[STREAM] = (reason, error)
    s.execute("consume_outcome", _handle())
    assert s.result() == expected
    assert s.finish() == 0


def test_resumable_consumption_publishes_each_item_with_its_cursor(start):
    s = start()
    s.streams.items[STREAM] = [value(1), value(2)]
    s.execute("consume_resumable", _handle(), value(None))
    request = s.wait_message("suspend")
    assert s.finish() == 0

    deltas = _deltas(s)
    assert len(deltas) == 2, deltas
    for (set_, reset), total, position in zip(deltas, [1, 3], [1, 2]):
        cursors = _cursors(set_)
        # The body's net writes — the last one to a name, a reset rather
        # than a set and its reset — and the cursor, in one delta.
        assert set_.keys() - cursors.keys() == {"total"}
        assert set_["total"] == total
        assert list(cursors.values()) == [position]
        assert reset == ["scratch"]
    assert _cursors(deltas[0][0]).keys() == _cursors(deltas[1][0]).keys()

    # Caught up: ask the engine, release the subscription, suspend on it.
    probe = s.params("select")[-1]
    assert probe["handles"] == [{"type": "stream", "id": STREAM, "sequence": 2}]
    assert (probe["suspend"], probe["timeout_ms"]) == (False, 0)
    methods = [m["method"] for m in s.received()]
    assert methods.index("stream_unsubscribe") < methods.index("suspend")
    # Everything derived was published before suspending; nothing is left held.
    assert max(i for i, m in enumerate(methods) if m == "checkpoint_update") < (
        methods.index("suspend")
    )
    assert request["params"] == {
        "execution_id": s.execution_id,
        "stream_wait": {"stream_id": STREAM, "sequence": 2},
    }


@pytest.mark.parametrize(
    ("stride", "first", "second", "resume_at", "totals"),
    [
        (None, 2, 3, 2, (1, 3)),
        ({"start": 1, "stop": None, "step": 2}, 4, 7, 5, (4, 9)),
    ],
    ids=["whole", "partition"],
)
def test_a_resumed_consumer_subscribes_at_its_cursor(
    start, stride, first, second, resume_at, totals
):
    s = start()
    s.streams.items[STREAM] = [value(i) for i in range(first)]
    s.execute("consume_resumable", _handle(stride), value(None))
    s.wait_message("suspend")
    assert s.finish() == 0
    assert _deltas(s)[-1][0]["total"] == totals[0]

    resumed = start("R1:1:2")
    resumed.streams.items[STREAM] = [value(i) for i in range(second)]
    resumed.streams.closed[STREAM] = ("complete", None)
    resumed.execute(
        "consume_resumable", _handle(stride), value(None), checkpoints=_checkpoints(s)
    )
    assert resumed.result() == totals[1]
    assert resumed.finish() == 0
    (subscribe,) = resumed.params("stream_subscribe")
    # The cursor counts the view's own items; delivery starts there.
    assert subscribe["stride"]["start"] == resume_at
    assert subscribe["stride"]["step"] == (stride or {"step": 1})["step"]
    # Writes after the loop are no longer held.
    assert resumed.params("checkpoint_update")[-1]["set"].keys() == {"finished"}


def test_an_item_left_mid_body_publishes_nothing(start):
    s = start()
    s.streams.items[STREAM] = [value(1), value(2)]
    s.execute("consume_resumable", _handle(), value(1))
    s.wait_terminal()
    assert s.finish() == 0
    deltas = _deltas(s)
    assert [set_ for set_, _ in deltas] == [{"finished": True}]
    assert len(s.received("stream_unsubscribe")) == 1


def test_an_exception_in_the_body_releases_the_stream_and_publishes_nothing(start):
    s = start()
    s.streams.items[STREAM] = [value(1), value(2)]
    s.execute("consume_resumable_raising", _handle(), value(1))
    assert s.wait_terminal()["method"] == "execution_error"
    assert s.finish() == 0
    assert not s.received("checkpoint_update")
    assert len(s.received("stream_unsubscribe")) == 1


def test_a_flush_in_the_body_publishes_what_is_held(start):
    s = start()
    s.streams.items[STREAM] = [value(1), value(2)]
    s.execute("consume_resumable_flushing", _handle())
    s.wait_message("suspend")
    assert s.finish() == 0
    sequence = [
        (m["method"], sorted(m["params"].get("set", {})))
        for m in s.received()
        if m["method"] in ("checkpoint_update", "flush")
    ]
    kinds = [
        "flush"
        if method == "flush"
        else ("cursor" if names[0].startswith("_") else "total")
        for method, names in sequence
    ]
    # The body's write goes out with the flush, ahead of the cursor.
    assert kinds == ["total", "flush", "cursor", "total", "flush", "cursor"]


@pytest.mark.parametrize("break_inner", [False, True], ids=["complete", "inner-left"])
def test_nested_loops_publish_at_the_outer_release(start, break_inner):
    outer, inner = "R9:2_0", "R9:3_0"
    s = start()
    s.streams.items[outer] = [value(1), value(2)]
    s.streams.items[inner] = [value(10), value(20)]
    s.streams.closed[outer] = ("complete", None)
    s.streams.closed[inner] = ("complete", None)
    s.execute(
        "consume_nested",
        value({"type": "stream", "id": outer}),
        value({"type": "stream", "id": inner}),
        value(break_inner),
    )
    s.wait_terminal()
    assert s.finish() == 0
    deltas = _deltas(s)
    if break_inner:
        # Leaving the inner item abandons the outer one too: nothing of
        # either is published.
        assert deltas == []
        return
    assert s.result() == 90
    # One delta per outer item, with everything derived under it.
    assert len(deltas) == 2, deltas
    for set_, _reset in deltas:
        assert set_.keys() - _cursors(set_).keys() == {"scratch", "total"}
        assert len(_cursors(set_)) == 2


def test_the_engine_decides_whether_a_consumer_suspends(start):
    s = start()
    s.streams.items[STREAM] = [value(5)]
    s.streams.auto_feed = False
    # The item exists but hasn't been pushed yet: the consumer must take the
    # engine's word for it and wait, not suspend on an empty queue.
    s.listen("select", lambda m: s.later(0.3, lambda: s.feed(0)))
    s.execute("consume_resumable", _handle(), value(None))
    request = s.wait_message("suspend")
    assert s.finish() == 0
    assert _deltas(s)[0][0]["total"] == 5
    assert request["params"]["stream_wait"] == {"stream_id": STREAM, "sequence": 1}


def test_an_idle_stream_suspends_after_the_scope_timeout(start):
    s = start()
    s.execute("consume_patiently", _handle(), value(0.3))
    subscribed = s.wait_message("stream_subscribe")
    request = s.wait_message("suspend")
    assert s.finish() == 0
    waited = s.records[s.index_of(request)].at - s.records[s.index_of(subscribed)].at
    assert waited >= 0.25
    assert request["params"]["stream_wait"] == {"stream_id": STREAM, "sequence": 0}
    methods = [m["method"] for m in s.received()]
    assert methods.index("stream_unsubscribe") < methods.index("suspend")


def test_each_loop_over_the_same_view_keeps_its_own_cursor(start):
    s = start()
    s.streams.items[STREAM] = [value(1), value(2)]
    s.streams.closed[STREAM] = ("complete", None)
    s.execute("consume_twice", _handle())
    assert s.result() == [[1, 2], [1, 2]]
    assert s.finish() == 0
    names = {name for set_, _ in _deltas(s) for name in _cursors(set_)}
    assert len(names) == 2


def test_outside_a_suspense_scope_writes_go_out_at_once_without_a_cursor(start):
    s = start()
    s.streams.items[STREAM] = [value(1), value(2)]
    s.streams.closed[STREAM] = ("complete", None)
    s.execute("consume_tallying", _handle())
    assert s.result() == 3
    assert s.finish() == 0
    assert _deltas(s) == [({"total": 1}, []), ({"total": 3}, [])]
    assert not s.received("select")
