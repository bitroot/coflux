"""End-to-end tests for the catalog.

These check that the CLI carries catalog messages between an adapter and the
engine in both directions (publishing, reading, polling for and suspending on
the next version), and that the ``coflux catalog`` commands work against a
real engine and blob store. The engine's decisions about the catalog are
tested in the engine's own suite, and the CLI's in its own.
"""

import os
import time

from support.manifest import task, workflow


def _persist(ex, tmp_path, name, content):
    """Persist a one-file asset from ``ex`` and return its id."""
    path = tmp_path / f"{name}.txt"
    path.write_text(content)
    result = ex.conn.persist_asset(
        ex.execution_id, {f"{name}.txt": str(path)}, metadata={"name": name}
    )
    return result["asset_id"]


def _asset_id(found):
    """The asset a ``catalog_get`` result holds."""
    assert found["value"]["value"] == {"type": "ref", "index": 0}
    return found["value"]["references"][0][1]


def test_publish_and_read_latest(worker, tmp_path):
    """An asset published at a path by one execution is read back by another, and the run topic shows both sides.

    Publishing gives the version's number; reading gives the number and the
    value, with the asset among its references.
    """
    targets = [workflow("test", "main"), task("test", "producer")]

    with worker(targets, concurrency=2) as ctx:
        resp = ctx.submit("test", "main")
        ex0 = ctx.executor.next_execute()

        ref = ex0.conn.submit_task(ex0.execution_id, "test", "producer", [])
        ex1 = ctx.executor.next_execute()
        asset_id = _persist(ex1, tmp_path, "model", "weights v1")

        assert (
            ex1.conn.catalog_publish_asset(ex1.execution_id, "models/churn", asset_id)
            == 1
        )
        ex1.conn.complete(ex1.execution_id, value="published")
        assert ex0.conn.resolve(ex0.execution_id, ref)["value"] == "published"

        latest = ex0.conn.catalog_get(ex0.execution_id, "models/churn")
        assert latest["number"] == 1
        assert _asset_id(latest) == asset_id
        ex0.conn.complete(ex0.execution_id, value="done")
        ctx.result(resp["runId"])

        run = ctx.inspect(resp["runId"])
        producer = run["steps"][f"{resp['runId']}:2"]["executions"]["1"]
        assert set(producer["published"]) == {"models/churn@1"}
        published = producer["published"]["models/churn@1"]
        assert published["number"] == 1
        assert published["value"]["data"] == {"type": "ref", "index": 0}
        assert published["value"]["references"][0]["assetId"] == asset_id
        assert published["publishedBy"] == ex1.execution_id

        reader = run["steps"][resp["stepId"]]["executions"]["1"]
        dependency = reader["dependencies"]["models/churn@1"]
        assert dependency["type"] == "catalog"
        assert dependency["version"]["number"] == 1
        assert dependency["version"]["value"]["references"][0]["assetId"] == asset_id
        assert dependency["pending"] is False


def test_next_polls_and_resolves_with_the_superseding_version(worker):
    """A poll for a path's next version answers null until one lands, then names its number.

    The poll is a select on a catalog handle that doesn't suspend.
    """
    targets = [workflow("test", "watcher"), workflow("test", "writer")]

    with worker(targets, concurrency=3) as ctx:
        ctx.submit("test", "watcher")
        watcher = ctx.executor.next_execute()
        assert (
            watcher.conn.catalog_next(
                watcher.execution_id, "models/m", 0, timeout_ms=0, suspend=False
            )
            is None
        )

        ctx.submit("test", "writer")
        writer = ctx.executor.next_execute()
        writer.conn.catalog_publish(writer.execution_id, "models/m", "v1")
        writer.conn.complete(writer.execution_id, value="done")

        result = watcher.conn.catalog_next(
            watcher.execution_id, "models/m", 0, timeout_ms=0, suspend=False
        )
        assert result["status"] == "ok" and result["winner"] == 0
        assert result["value"]["value"] == 1
        watcher.conn.complete(watcher.execution_id, value="done")


def test_suspending_with_a_catalog_wait_gates_the_successor(worker):
    """An execution that suspends waiting on a catalog path is resumed once a version is published there.

    The queue shows the successor held by the wait until then, and the
    successor reads the version that released it.
    """
    targets = [workflow("test", "watcher"), workflow("test", "writer")]

    with worker(targets, concurrency=3) as ctx:
        resp = ctx.submit("test", "watcher")
        watcher = ctx.executor.next_execute()
        assert watcher.conn.catalog_get(watcher.execution_id, "models/m") is None
        watcher.conn.suspend(watcher.execution_id, catalog_wait="models/m")

        successor = f"{resp['stepId']}:2"
        deadline = time.time() + 10
        while (entry := ctx.queue().get(successor)) is None:
            assert time.time() < deadline, "successor never queued"
            time.sleep(0.05)
        assert entry["assignedAt"] is None
        assert entry["dependencies"] == [
            {"type": "catalog", "path": "models/m", "number": 0}
        ]

        ctx.submit("test", "writer")
        writer = ctx.executor.next_execute()
        writer.conn.catalog_publish(writer.execution_id, "models/m", "v1")
        writer.conn.complete(writer.execution_id, value="done")

        resumed = ctx.executor.next_execute()
        assert resumed.execution_id == successor
        assert resumed.conn.catalog_get(resumed.execution_id, "models/m")["number"] == 1
        resumed.conn.complete(resumed.execution_id, value="done")
        assert ctx.result(resp["runId"])["value"]["data"] == "done"


def test_cli_publish_list_inspect_download_an_asset(worker, tmp_path):
    """The catalog commands publish an asset at a path, list and inspect it, and download it."""
    targets = [workflow("test", "main")]

    with worker(targets) as ctx:
        resp = ctx.submit("test", "main")
        ex = ctx.executor.next_execute()
        asset_id = _persist(ex, tmp_path, "report", "hello")
        ex.conn.complete(ex.execution_id, value="done")
        ctx.result(resp["runId"])

        assert ctx.catalog_list() == []

        published = ctx.catalog_publish("reports/daily", asset_id=asset_id)
        assert published["created"] is True
        assert published["version"]["number"] == 1
        assert published["version"]["value"]["data"] == {"type": "ref", "index": 0}
        assert published["version"]["value"]["references"][0]["assetId"] == asset_id
        # Published through the API, so not by an execution.
        assert published["version"]["publishedBy"] is None

        again = ctx.catalog_publish("reports/daily", asset_id=asset_id)
        assert again["created"] is False

        entries = ctx.catalog_list("reports/")
        assert [(e["path"], e["number"]) for e in entries] == [("reports/daily", 1)]
        assert entries[0]["value"]["references"][0]["asset"]["totalCount"] == 1
        assert ctx.catalog_list("other/") == []

        versions = ctx.catalog_inspect("reports/daily")
        assert [v["number"] for v in versions] == [1]

        # A single asset restores flat.
        download_dir = tmp_path / "downloaded"
        os.makedirs(download_dir)
        ctx.catalog_download("reports/daily", str(download_dir))
        assert (download_dir / "report.txt").read_text() == "hello"
