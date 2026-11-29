"""Core tier: discovery.

``<adapter> discover [module ...]`` prints one JSON manifest on stdout and
nothing else there; diagnostics go to stderr. Parameter references are
zero-based indices, durations integer milliseconds, defaults JSON text, and
options that are off are left out.
"""

import pytest

from driver import discover

pytestmark = pytest.mark.core

_CORE_FIELDS = {"module", "name", "type", "parameters"}


def test_discovery_reports_each_target_with_its_parameters(adapter):
    result = discover(adapter.argv, adapter.fixture, "conformance")
    assert result.returncode == 0, result.stderr
    assert result.problem is None, result.problem
    targets = result.targets("conformance")

    add = targets["add"]
    assert add["type"] == "workflow"
    assert add["parameters"] == [
        {"name": "a", "annotation": None, "default": None},
        {"name": "b", "annotation": None, "default": "2"},
    ]
    assert add["instruction"] == "Adds two numbers."
    assert targets["echo"]["type"] == "task"
    assert [p["name"] for p in targets["echo"]["parameters"]] == ["value"]
    # Options that are off are left out entirely.
    assert set(targets["noop"]) == _CORE_FIELDS
    assert targets["noop"]["parameters"] == []


def test_discovery_reports_every_option_in_wire_units(adapter):
    targets = discover(adapter.argv, adapter.fixture, "conformance").targets(
        "conformance"
    )
    configured = targets["configured"]
    assert {k: v for k, v in configured.items() if k not in _CORE_FIELDS} == {
        "wait_for": [1],
        "cache": {
            "params": [0],
            "max_age_ms": 60000,
            "namespace": "ns",
            "version": "v1",
        },
        "retries": {"limit": 3, "backoff_min_ms": 1000, "backoff_max_ms": 10000},
        "defer": {"params": [0]},
        "delay_ms": 5000,
        "memo": True,
        "requires": {"region": ["eu"]},
        "timeout_ms": 30000,
        "concurrency": {"limit": 2, "params": [0], "namespace": "pool"},
    }
    assert targets["recurring"]["recurrent"] is True
    assert targets["limited"]["concurrency"] == {"limit": 3}
    assert targets["limited_by_all"]["concurrency"] == {"limit": 2, "params": True}


def test_discovery_reports_stream_configuration(adapter):
    targets = discover(adapter.argv, adapter.fixture, "conformance").targets(
        "conformance"
    )
    assert targets["produce"]["streams"] == {"buffer": 0}
    # Unbounded is an explicit null, not a missing key.
    assert targets["produce_unbounded"]["streams"] == {"buffer": None}
    assert targets["produce_forever"]["streams"] == {"buffer": 5, "timeout_ms": 250}
    assert "streams" not in targets["echo"]
    assert "streams" not in targets["consume"]


def test_a_package_name_covers_its_submodules(adapter):
    result = discover(adapter.argv, adapter.fixture, "conformance")
    assert result.returncode == 0, result.stderr
    names = [f"{t['module']}.{t['name']}" for t in result.manifest["targets"]]
    assert "conformance.nested.leaf" in names
    assert "conformance.echo" in names
    # Each target once, and never a stub: it names a target elsewhere.
    assert len(names) == len(set(names))
    assert not any(n.endswith((".remote_stub", ".remote")) for n in names)


def test_a_module_name_selects_only_that_module(adapter):
    result = discover(adapter.argv, adapter.fixture, "conformance.nested")
    assert result.returncode == 0, result.stderr
    assert [(t["module"], t["name"]) for t in result.manifest["targets"]] == [
        ("conformance.nested", "leaf")
    ]


def test_no_module_names_scans_the_working_directory(adapter):
    everything = discover(adapter.argv, adapter.fixture)
    named = discover(adapter.argv, adapter.fixture, "conformance")
    assert everything.problem is None, everything.problem
    assert set(named.targets()) <= set(everything.targets())
    # The fixture directory also holds a module that fails to load.
    assert everything.returncode != 0
    assert "conformance_broken" in everything.stderr


def test_an_empty_working_directory_finds_nothing(adapter, tmp_path):
    result = discover(adapter.argv, tmp_path)
    assert result.returncode == 0, result.stderr
    assert result.manifest == {"targets": []}


def test_a_module_that_fails_to_load_is_reported_with_the_rest(adapter):
    result = discover(
        adapter.argv, adapter.fixture, "conformance", "conformance_broken"
    )
    assert result.returncode != 0
    assert result.problem is None, result.problem
    assert "conformance.echo" in result.targets()
    assert "conformance_broken" in result.stderr
