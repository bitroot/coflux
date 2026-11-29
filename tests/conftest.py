import subprocess
import uuid
from contextlib import contextmanager

import pytest
from _pytest.tmpdir import TempPathFactory
from support import cli
from support.engine import ManagedEngine
from support.helpers import get_topic, managed_worker, poll_result, workspace_id


class WorkerContext:
    def __init__(self, host, workspace, executor):
        self.host = host
        self.workspace = workspace
        self.executor = executor

    def submit(self, module, target, *arguments):
        """Submit a workflow and return the parsed JSON response."""
        return cli.submit(
            f"{module}/{target}",
            *arguments,
            host=self.host,
            workspace=self.workspace,
        )

    def result(self, run_id, timeout=10):
        """Poll for a run result."""
        return poll_result(
            run_id,
            self.host,
            workspace=self.workspace,
            timeout=timeout,
            interval=0.05,
            max_interval=0.5,
        )

    def inspect(self, run_id):
        """Get the run topic snapshot: the latest tree, with groups collapsed."""
        return cli.runs_inspect(run_id, host=self.host, workspace=self.workspace)

    def inspect_group(self, run_id, execution_id, group_id):
        """Get the group topic snapshot: every member of the group."""
        return get_topic(
            self.host,
            "workspaces",
            workspace_id(self.host, self.workspace),
            "runs",
            run_id,
            "executions",
            execution_id,
            "groups",
            group_id,
        )

    def queue(self):
        """Get the queue topic snapshot for the workspace."""
        return cli.queue(host=self.host, workspace=self.workspace)

    def rerun(self, step_id):
        """Re-run a step and return the parsed JSON response."""
        return cli.runs_rerun(step_id, host=self.host, workspace=self.workspace)

    def inspect_manifests(self):
        """Get the current manifests for the workspace."""
        return cli.manifests_inspect(host=self.host, workspace=self.workspace)

    def inspect_asset(self, asset_id):
        """Get asset metadata by ID."""
        return cli.assets_inspect(asset_id, host=self.host, workspace=self.workspace)

    def download_asset(self, asset_id, dest_dir):
        """Download asset files to a directory."""
        cli.assets_download(
            asset_id, dest_dir, host=self.host, workspace=self.workspace
        )

    def get_blob(self, key, output_path):
        """Download a blob by key to a file."""
        cli.blobs_get(key, output_path, host=self.host, workspace=self.workspace)

    def catalog_list(self, prefix=None):
        """The head of every catalog path visible from this workspace."""
        return cli.catalog_list(prefix, host=self.host, workspace=self.workspace)

    def catalog_inspect(self, path):
        """The versions at a catalog path, newest first."""
        return cli.catalog_inspect(path, host=self.host, workspace=self.workspace)

    def catalog_publish(self, path, asset_id):
        """Publish an existing asset at a path via the CLI."""
        return cli.catalog_publish(
            path, asset_id, host=self.host, workspace=self.workspace
        )

    def catalog_download(self, ref, dest_dir):
        """Download the assets held at ``path`` or ``path@n`` via the CLI."""
        cli.catalog_download(ref, dest_dir, host=self.host, workspace=self.workspace)

    def logs(self, run_id):
        """Fetch a run's logs."""
        return cli.logs_get(run_id, host=self.host, workspace=self.workspace)


def pytest_configure(config):
    """Start a shared test engine (runs on the controller and in non-xdist mode).

    The data directory comes from pytest's temp-dir machinery rather than
    `tempfile.mkdtemp`, so that something owns it: the last few runs are
    kept, which leaves a failed run's engine data there to inspect, and
    older ones are collected. A directory made with `mkdtemp` is never
    anyone's to remove, so it simply accumulates.

    A hook rather than a fixture because `pytest_configure_node` has to
    hand the port to each xdist worker before any test runs — hence asking
    `TempPathFactory` for itself instead of taking `tmp_path_factory`.
    """
    if not hasattr(config, "workerinput"):
        factory = TempPathFactory.from_config(config, _ispytest=True)
        srv = ManagedEngine(str(factory.mktemp("shared-engine")))
        srv.start()
        config._engine = srv


def pytest_configure_node(node):
    """Pass engine port to each xdist worker."""
    node.workerinput["engine_port"] = node.config._engine.port


def pytest_unconfigure(config):
    """Stop the shared test engine (runs on the controller and in non-xdist mode)."""
    srv = getattr(config, "_engine", None)
    if srv:
        srv.stop()


@pytest.fixture(scope="session")
def engine(request):
    if hasattr(request.config, "workerinput"):
        # xdist worker — engine is running on the controller.
        port = request.config.workerinput["engine_port"]
        return ManagedEngine("", port=port)
    else:
        # No xdist — engine was started in pytest_configure.
        return request.config._engine


@pytest.fixture
def project_id():
    return f"test-{uuid.uuid4().hex[:12]}"


@pytest.fixture(scope="session")
def pool_launcher(engine):
    """The launcher that pool tests run their workers with, where the test
    isn't about one launcher: ``process`` where the engine allows it, and
    otherwise ``ecs``, against the stand-in for its API (support.ecs), which
    runs the same workers. An engine with no machine of its own to start
    processes on only has the launchers that make requests.
    """
    host = f"probe-{uuid.uuid4().hex[:12]}.localhost:{engine.port}"
    try:
        cli.pools_create("probe", "process", process_dir="/", host=host)
    except subprocess.CalledProcessError as error:
        if "pool.launcher" not in error.stderr:
            raise
        return "ecs"
    return "process"


@pytest.fixture
def isolated_engine(tmp_path):
    """A dedicated engine + project for tests that need their own engine instance.

    Yields ``(engine, host)``.  The default workspace is created
    automatically.  Tests may call ``engine.stop()`` / ``engine.start()`` to
    simulate restarts — the fixture cleans up on exit.
    """
    srv = ManagedEngine(str(tmp_path / "data"))
    srv.start()
    host = f"test-{uuid.uuid4().hex[:12]}.localhost:{srv.port}"
    cli.workspaces_create("default", host=host)
    try:
        yield srv, host
    finally:
        srv.stop()


@pytest.fixture
def worker(engine, project_id, tmp_path):
    _worker_count = 0

    @contextmanager
    def _worker(targets, concurrency=1, provides=None, workspace="default"):
        nonlocal _worker_count
        _worker_count += 1

        host = f"{project_id}.localhost:{engine.port}"
        worker_dir = tmp_path / f"worker-{_worker_count}"

        with managed_worker(
            targets,
            host,
            worker_dir,
            workspace=workspace,
            concurrency=concurrency,
            provides=provides,
        ) as executor:
            yield WorkerContext(host, workspace, executor)

    return _worker


def pytest_collection_modifyitems(items):
    """Record the first paragraph of each test's docstring as a ``doc``
    property, which ``--junitxml`` writes out, so that the test report can
    say what a test checks rather than repeat its name.
    """
    for item in items:
        doc = getattr(getattr(item, "obj", None), "__doc__", None)
        if doc:
            summary = " ".join(doc.strip().split("\n\n")[0].split())
            item.user_properties.append(("doc", summary))
