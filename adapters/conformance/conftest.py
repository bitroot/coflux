"""Options and fixtures for the adapter conformance kit.

    pytest adapters/conformance --adapter <argv> --fixture <dir> [--tier T]

``--adapter`` is the adapter's base command, comma-separated as the CLI's
``--adapter`` takes it; the kit appends ``discover ...`` or ``execute``.
``--fixture`` is the directory holding the adapter's copy of the fixture
targets, which becomes the adapter's working directory. ``--tier`` runs the
scenarios up to and including a tier, so an adapter can pass core before
orchestration before streams.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from driver import Session, api_version_from

TIERS = ["core", "orchestration", "streams"]
_REPO = Path(__file__).resolve().parents[2]


def pytest_addoption(parser):
    group = parser.getgroup("conformance", "adapter conformance kit")
    group.addoption(
        "--adapter",
        help="the adapter's base command, comma-separated (e.g. python,-m,coflux)",
    )
    group.addoption(
        "--fixture",
        help="the directory holding the adapter's fixture targets",
    )
    group.addoption(
        "--tier",
        choices=TIERS,
        default=TIERS[-1],
        help="run the scenarios up to and including this tier (default: all)",
    )
    group.addoption(
        "--api-version",
        default=api_version_from(_REPO / "VERSION"),
        help="the protocol version the adapter should report ('dev' is always accepted)",
    )


def pytest_collection_modifyitems(config, items):
    allowed = set(TIERS[: TIERS.index(config.getoption("--tier")) + 1])
    selected, deselected = [], []
    for item in items:
        tiers = {m.name for m in item.iter_markers() if m.name in TIERS}
        (deselected if tiers - allowed else selected).append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = selected


class AdapterUnderTest:
    def __init__(self, argv: list[str], fixture: Path, api_version: str):
        self.argv = argv
        self.fixture = fixture
        self.api_version = api_version


@pytest.fixture(scope="session")
def adapter(pytestconfig) -> AdapterUnderTest:
    argv = pytestconfig.getoption("--adapter")
    fixture = pytestconfig.getoption("--fixture")
    if not argv or not fixture:
        pytest.skip("no adapter to test: pass --adapter and --fixture")
    path = Path(fixture).resolve()
    if not path.is_dir():
        raise pytest.UsageError(f"--fixture {fixture}: not a directory")
    return AdapterUnderTest(
        argv.split(","), path, pytestconfig.getoption("--api-version")
    )


@pytest.fixture
def start(adapter, tmp_path):
    """Start an ``execute`` process: ``start()`` returns a ``Session``.

    Each has its own working directory, as the CLI gives every execution
    one. Anything still running at the end of the test is killed.
    """
    sessions: list[Session] = []

    def _start(execution_id: str = "R1:1:1") -> Session:
        workdir = tmp_path / f"work-{len(sessions)}"
        workdir.mkdir()
        session = Session(adapter.argv, adapter.fixture, workdir, execution_id)
        sessions.append(session)
        return session

    yield _start
    for session in sessions:
        session.kill()
