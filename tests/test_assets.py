"""End-to-end check of an asset persisted by a worker and fetched by the CLI.

How the worker uploads an asset's files and keys its entries, and how the
CLI's commands lay out what they fetch, is tested in the CLI's own suite;
how the engine stores an asset, in the engine's. This test shows the round
trip through both: files persisted from an execution, uploaded as blobs, and
inspected and downloaded again with `coflux assets` and `coflux blobs`.
"""

import hashlib
import os
import uuid

from support.manifest import workflow

# Where `coflux assets download` keeps the blobs it has fetched. The CLI is
# run without TMPDIR, so this is under /tmp.
CLI_BLOB_CACHE = "/tmp/coflux-cache/blobs"


def test_asset_inspect_and_download(worker, tmp_path):
    """An asset persisted by an execution can be inspected and downloaded with the CLI."""
    # Unique content, so the download can't be served from the CLI's cache.
    content = f"asset content {uuid.uuid4().hex}"
    key = hashlib.sha256(content.encode()).hexdigest()
    cached = os.path.join(CLI_BLOB_CACHE, key[:2], key[2:4], key)
    assert not os.path.exists(cached)

    with worker([workflow("test", "main")]) as ctx:
        run_id = ctx.submit("test", "main")["runId"]
        ex = ctx.executor.next_execute()

        src = tmp_path / "data.txt"
        src.write_text(content)
        asset_id = ex.conn.persist_asset(
            ex.execution_id,
            {"data/file.txt": str(src)},
            metadata={"name": "cli_test_asset"},
        )["asset_id"]

        ex.conn.complete(ex.execution_id, value="done")
        assert ctx.result(run_id)["value"]["data"] == "done"

        info = ctx.inspect_asset(asset_id)
        assert info["name"] == "cli_test_asset"
        assert list(info["entries"]) == ["data/file.txt"]
        assert info["entries"]["data/file.txt"]["blobKey"] == key
        assert info["entries"]["data/file.txt"]["size"] == len(content)

        download_dir = tmp_path / "downloaded"
        download_dir.mkdir()
        ctx.download_asset(asset_id, str(download_dir))
        assert (download_dir / "data" / "file.txt").read_text() == content
        # Fetched from the engine, by way of the cache.
        assert os.path.exists(cached)

        blob_output = tmp_path / "blob_output.txt"
        ctx.get_blob(key, str(blob_output))
        assert blob_output.read_text() == content
