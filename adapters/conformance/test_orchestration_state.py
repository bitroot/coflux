"""Orchestration tier: suspension, checkpoints, logs, metrics, assets and
the catalog.

After the response to ``suspend`` an adapter sends nothing more and waits for
stdin to close (the engine aborts a suspended execution). Checkpoints arrive
with ``execute`` and are read without asking; writes go out as they happen.
"""

import time

import pytest

from driver import NO_REPLY, data_of, decode, file_value, value

pytestmark = pytest.mark.orchestration


def test_a_suspension_with_a_delay_waits_for_stdin_to_close(start):
    s = start()
    s.on("suspend", lambda req: {})
    before = time.time() * 1000
    s.execute("suspend_for", value(5))
    request = s.wait_message("suspend")
    after = time.time() * 1000
    execute_after = request["params"]["execute_after"]
    assert before + 5000 - 1000 <= execute_after <= after + 5000 + 1000
    time.sleep(0.3)
    # Still alive, having sent nothing since.
    assert s.proc.poll() is None
    assert s.received()[-1] is request
    s.close_stdin()
    assert s.finish(timeout=5) == 0
    assert not s.received("execution_result") and not s.received("execution_error")


def test_cleanup_runs_before_the_suspend_request(start):
    s = start()
    s.execute("suspend_with_cleanup")
    s.wait_message("suspend")
    assert s.finish() == 0
    methods = [m["method"] for m in s.received()]
    assert methods == ["ready", "checkpoint_update", "suspend"]
    (update,) = s.params("checkpoint_update")
    assert {k: data_of(v) for k, v in update["set"].items()} == {"cleanup": 1}
    assert "execute_after" not in s.params("suspend")[0]


@pytest.mark.parametrize("form", ["inline", "file", "none"])
def test_checkpoints_are_read_from_execute_and_written_at_once(start, tmp_path, form):
    checkpoints = {
        "inline": {"count": value(4)},
        "file": {"count": file_value(tmp_path / "count.json", 4)},
        "none": None,
    }[form]
    s = start()
    s.execute("counter", checkpoints=checkpoints)
    expected = 1 if form == "none" else 5
    assert s.result() == expected
    assert s.finish() == 0
    # Read without a request; the write went straight out.
    assert [m["method"] for m in s.received()] == [
        "ready",
        "checkpoint_update",
        "execution_result",
    ]
    (update,) = s.params("checkpoint_update")
    assert {k: data_of(v) for k, v in update["set"].items()} == {"count": expected}
    assert "reset" not in update


def test_checkpoint_writes_go_out_in_order_and_flush_follows_them(start):
    s = start()
    s.on("flush", lambda req: s.later(0.3, lambda: s.respond(req, {})) or NO_REPLY)
    s.execute("counter_reset_flush")
    assert s.result() == 2
    assert s.finish() == 0
    updates = s.params("checkpoint_update")
    deltas = [
        ({k: data_of(v) for k, v in u.get("set", {}).items()}, u.get("reset", []))
        for u in updates
    ]
    assert deltas == [({"count": 1}, []), ({}, ["count"]), ({"count": 2}, [])]
    for u in updates:
        assert not set(u.get("set", {})) & set(u.get("reset", []))
    methods = [m["method"] for m in s.received()]
    assert methods.index("flush") > max(
        i for i, m in enumerate(methods) if m == "checkpoint_update"
    )
    # The result waits for the flush to be answered.
    flush_reply = next(
        r
        for r in s.records
        if r.direction == "out"
        and r.message.get("id") is not None
        and r.message["id"] == s.received("flush")[0]["id"]
    )
    result = next(r for r in s.records if r.message.get("method") == "execution_result")
    assert result.at > flush_reply.at


def test_logs_carry_their_level_template_and_values(start):
    s = start()
    s.execute("log_all")
    s.wait_terminal()
    assert s.finish() == 0
    logs = s.params("log")
    assert [(p["level"], p["template"]) for p in logs] == [
        (0, "debug"),
        (2, "hello {name}"),
        (4, "warning"),
        (5, "error"),
    ]
    # Values travel as values; no values, no key.
    assert {k: data_of(v) for k, v in logs[1]["values"].items()} == {"name": "world"}
    assert all("values" not in p for i, p in enumerate(logs) if i != 1)


def test_a_metric_is_defined_once_before_its_points(start):
    s = start()
    s.execute("metrics")
    s.wait_terminal()
    assert s.finish() == 0
    methods = [
        m["method"] for m in s.received() if m["method"] in ("define_metric", "metric")
    ]
    assert methods == ["define_metric", "metric", "metric"]
    (definition,) = s.params("define_metric")
    assert definition["key"] == "loss"
    assert definition["definition"]["group"] == "train"
    assert definition["definition"]["group_units"] == "epoch"
    assert definition["definition"]["units"] == "%"
    points = [
        {k: v for k, v in p.items() if k != "execution_id"} for p in s.params("metric")
    ]
    assert points == [
        {"key": "loss", "value": 0.5, "at": 1},
        {"key": "loss", "value": 0.25},
    ]


def test_an_asset_is_persisted_and_read_back(start):
    s = start()
    s.execute("make_asset")
    s.wait_terminal()
    assert s.finish() == 0
    (persist,) = s.params("persist_asset")
    assert list(persist["paths"]) == ["out/a.txt"]
    assert persist["metadata"] == {"name": "bundle"}
    result = decode(s.received("execution_result")[0]["params"]["result"])
    assert result.data == {"type": "ref", "index": 0}
    asset = result.references[0]
    assert asset[:2] == ["asset", "A1"]

    reader = start()
    reader.blobs, reader.assets = s.blobs, s.assets
    reader.execute("read_asset", value({"type": "ref", "index": 0}, [asset]))
    assert reader.result() == [["out/a.txt", 5], "ell"]
    assert reader.finish() == 0
    (get,) = reader.params("get_asset")
    assert get["asset_id"] == "A1"
    (download,) = reader.params("download_blob")
    assert download["blob_key"] == s.assets["A1"]["out/a.txt"][0]
    assert (download["offset"], download["length"]) == (1, 3)


def test_current_on_an_empty_path_waits_on_position_zero_then_reads_by_number(start):
    s = start()
    s.catalog_visible = False  # published after the execution's snapshot
    s.execute("catalog_roundtrip", value("models/latest"), value("v"))
    assert s.result() == [1, "v"]
    assert s.finish() == 0
    (publish,) = s.params("catalog_publish")
    assert publish["path"] == "models/latest"
    assert data_of(publish["value"]) == "v"
    first, second = s.params("catalog_get")
    assert "number" not in first
    (select,) = s.params("select")
    assert select["handles"] == [
        {"type": "catalog", "path": "models/latest", "number": 0}
    ]
    assert select["suspend"] is True
    assert second["number"] == 1


def test_a_published_value_is_serialised_like_a_result(start):
    s = start()
    published = {
        "type": "dict",
        "items": ["weights", {"type": "ref", "index": 0}, "auc", 0.9],
    }
    asset = ["asset", "A1", None, None, None]
    s.execute("catalog_roundtrip", value("models/churn"), value(published, [asset]))
    s.wait_terminal()
    assert s.finish() == 0
    (publish,) = s.params("catalog_publish")
    sent = decode(publish["value"])
    assert sent.references == [asset]
    items = sent.data["items"]
    assert dict(zip(items[::2], map(str, items[1::2]))) == {
        "weights": str({"type": "ref", "index": 0}),
        "auc": "0.9",
    }
    result = decode(s.received("execution_result")[0]["params"]["result"])
    assert result.data[0] == 1


def test_current_returns_the_value_without_waiting(start):
    s = start()
    s.execute("catalog_roundtrip", value("models/latest"), value("v"))
    assert s.result() == [1, "v"]
    assert s.finish() == 0
    assert len(s.params("catalog_get")) == 1
    assert not s.received("select")


def test_a_catalog_handle_in_a_select_has_no_position(start):
    s = start()
    s.catalog["models/latest"] = [{"number": 1, "value": value("v")}]
    s.execute("catalog_wait_any", value("models/latest"))
    assert s.result() == "changed"
    assert s.finish() == 0
    (select,) = s.params("select")
    assert select["handles"] == [{"type": "catalog", "path": "models/latest"}]


def test_next_suspends_with_the_catalog_wait(start):
    s = start()
    s.execute("catalog_next", value("models/latest"))
    request = s.wait_message("suspend")
    assert s.finish() == 0
    assert request["params"] == {
        "execution_id": s.execution_id,
        "catalog_wait": {"path": "models/latest"},
    }
    assert not s.received("execution_result")
