"""End-to-end check of an asset assembled from outside a run: the path
Studio takes when someone uploads a file. The client stores the blobs itself
and the engine is handed keys, so an upload straight to an S3 blob store
works the same way.

How the engine validates and assembles such an asset, and what it accepts as
a run's argument, is tested in its own suite. This test shows the pieces
meeting: blobs stored over HTTP, the asset read back with the CLI, and a real
worker handed it as a run's argument.
"""

import pytest
from support import cli
from support.helpers import api_post, managed_worker, put_blob
from support.manifest import workflow


@pytest.fixture
def host(engine, project_id):
    return f"{project_id}.localhost:{engine.port}"


@pytest.fixture
def workspace_id(engine, project_id):
    """The default workspace's external id — what the API expects, as
    distinct from the name the CLI takes."""
    created = api_post(
        engine.port, project_id, "create_workspace", body={"name": "default"}
    )
    return created["id"]


def _entry(engine, project_id, path, content):
    key = put_blob(engine.port, project_id, content)
    return {"path": path, "blobKey": key, "size": len(content)}


def test_create_asset_from_uploaded_blobs(
    engine, project_id, workspace_id, host, tmp_path
):
    """An asset assembled from uploaded blobs is read back by the CLI and handed to a worker as a run's argument."""
    entries = [
        _entry(engine, project_id, "train.csv", b"a,b\n1,2\n"),
        _entry(engine, project_id, "test.csv", b"a,b\n3,4\n"),
    ]
    asset = api_post(
        engine.port,
        project_id,
        "create_asset",
        body={"workspaceId": workspace_id, "entries": entries, "name": "dataset"},
    )
    assert asset["name"] == "dataset"
    assert asset["totalCount"] == 2
    assert asset["totalSize"] == 16

    inspected = cli.assets_inspect(asset["assetId"], host=host)
    assert sorted(inspected["entries"]) == ["test.csv", "train.csv"]

    with managed_worker(
        [workflow("test", "main")], host, tmp_path / "worker"
    ) as executor:
        response = api_post(
            engine.port,
            project_id,
            "submit_workflow",
            body={
                "workspaceId": workspace_id,
                "module": "test",
                "target": "main",
                "arguments": [["asset", asset["assetId"]]],
            },
        )

        # The value is a single reference, to the asset with its summary.
        ex = executor.next_execute()
        [argument] = ex.arguments
        assert argument["value"] == {"type": "ref", "index": 0}
        assert argument["references"] == [["asset", asset["assetId"], "dataset", 2, 16]]

        ex.conn.complete(ex.execution_id, value="done")
        assert cli.runs_result(response["runId"], host=host)["value"]["data"] == "done"
