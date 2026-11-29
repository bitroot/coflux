#!/usr/bin/env python3
"""Run the test suites, and report on them by feature and by layer.

    test-report.py run [--out DIR] [--suite NAME ...] [--coverage] [--race]
    test-report.py build [--out DIR]

`run` builds the CLI into DIR, runs each selected suite with a machine-readable
reporter, keeps going past a suite that fails, and builds the report. It exits
non-zero if any suite failed. With `--coverage` it also collects engine
coverage (V8, reported with c8) and CLI coverage (Go), each from the
component's own tests and, separately, from the end-to-end suite.
With `--race` the CLI's tests run with Go's race detector.

`build` only builds the report from the results already in DIR: `report.html`,
self-contained, and `summary.md`, for a CI job summary.

DIR is `test-results/` at the repository root unless given. The end-to-end
suite runs with this interpreter (`--python` to choose another), which needs
pytest, pytest-xdist and jsonschema, and pytest-timeout if it's to have a
timeout.
"""

import argparse
import ast
import collections
import datetime
import html
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
C8 = "c8@12.0.0"

LAYERS = [
    ("engine", "Engine"),
    ("cli", "CLI"),
    ("adapter", "Adapter"),
    ("conformance", "Conformance"),
    ("e2e", "End to end"),
]
LAYER_NAMES = dict(LAYERS)

# Features, in the order the report lists them. A test file's feature is found
# by matching its key against these in turn: the file's stem without its test
# affixes (`streams`, `stream_driver`), or for Go the package and the stem
# (`pool/stream_timers`). A file that matches nothing gets a feature of its own,
# named after the stem and marked as such, so a new feature appears without an
# entry here; entries are needed only to put synonyms together.
FEATURES = [
    ("Streams", r"(^|/)streams?(_|$)"),
    ("Catalog", r"(^|/)catalog"),
    ("Checkpoints", r"(^|/)checkpoint"),
    (
        "Execution",
        (
            r"(^|/)(executions?|timeouts?|select|argument_binding|memo|runs|submit|values?"
            r"|traceback|requests|core_execution|orchestration_(children|state))$"
            r"|^pool/(pool|handler)$"
        ),
    ),
    ("Caching and retries", r"(^|/)(caching|cache|retries|retry)$"),
    (
        "Scheduling and hold",
        r"(^|/)(scheduling|schedule|hold|recurrent|defer|queue|queue_cmd)$",
    ),
    ("Concurrency", r"concurrency"),
    ("Inputs", r"(^|/)(inputs?|prompts?)$"),
    (
        "Workspaces and manifests",
        r"(^|/)(workspaces?|manifests?|(core_)?discovery|versioning|search|targets?)$",
    ),
    (
        "Pools and launchers",
        r"(^|/)(pools?|pools_cmd|fleet|launchers?|ecs|lambda|aws|docker|kubernetes)$",
    ),
    (
        "Workers and sessions",
        r"(^|/)(workers?|sessions?|reconnect|websocket|connection|startup)$",
    ),
    ("Auth and tokens", r"(^|/)(auth|access|tokens?|client_auth|crypto|login)$"),
    ("Secrets", r"(^|/)secrets?$"),
    (
        "Logs, metrics and usage",
        r"^(log|metric)/|(^|/)(logs?|logging|metrics?|usage|telemetry|data)$",
    ),
    ("Blobs, uploads and assets", r"^blob/|(^|/)(blobs?|uploads?|assets?)$"),
    (
        "Topics and run views",
        r"(^|/)(topics?|run_topic|runview|runs_list|subscriptions|follow|watch)$",
    ),
    ("Storage and epochs", r"(^|/)(epochs?|cold|history|migrate|sql)$"),
    ("Engine host and requests", r"(^|/)(server|host|validation|failures)$"),
    ("Adapter protocol", r"(^|/)protocol_examples$"),
    ("The Python adapter, end to end", r"^adapter_python$"),
    (
        "CLI setup and versions",
        (
            r"^coflux/(config|engine|engine_native|cli|helpers|logger|setup)$"
            r"|^api/(client|client_errors)$|^version/|^enginetest/"
        ),
    ),
]

# Files that hold tests of many features, listed in the report by file.
OTHER = r"^engine$"
OTHER_FEATURE = "Other"

SLEEP_THRESHOLD = 0.3


# Reading results


def _rel(path, base=ROOT):
    try:
        return str(Path(path).resolve().relative_to(base))
    except ValueError:
        return str(path)


def _words(name):
    """`TestEngineKeyFallsBackToServer` as `engine key falls back to server`."""
    name = re.sub(r"^Test_?", "", name)
    parts = re.findall(r"[A-Z]+(?=[A-Z][a-z]|\d|_|$)|[A-Z]?[a-z]+|\d+", name)
    return " ".join(p if len(p) > 1 and p.isupper() else p.lower() for p in parts)


def _humanise(name):
    base, bracket, params = name.partition("[")
    base = re.sub(r"^test_?", "", base).replace("_", " ").strip()
    return f"{base} [{params}" if bracket else base


def _first_sentence(text):
    """A docstring summary's first sentence, which is what fits on one line."""
    match = re.match(r"(.+?[.!?])\s+(?=[A-Z`])", text)
    return match.group(1) if match else text


def _message(case):
    """A failure's message and detail, from a JUnit testcase element."""
    for tag in ("failure", "error"):
        el = case.find(tag)
        if el is not None:
            message = el.get("message") or ""
            text = (el.text or "").strip()
            if message and text.startswith(message):
                message = ""
            return "\n".join(x for x in (message, text) if x)
    return None


def _status(case):
    if case.find("failure") is not None or case.find("error") is not None:
        return "fail"
    if case.find("skipped") is not None:
        return "skip"
    return "pass"


def read_junit_node(path, layer):
    """Node's JUnit reporter: one testcase per test, with the file as an attribute."""
    tests = []

    def visit(element, suites):
        for child in element:
            if child.tag == "testsuite":
                visit(child, [*suites, child.get("name") or ""])
            elif child.tag == "testcase":
                file = _rel(child.get("file") or "")
                tests.append(
                    {
                        "layer": layer,
                        "file": file,
                        "id": " › ".join([file, *suites, child.get("name") or ""]),
                        "group": " › ".join(suites) or None,
                        "title": child.get("name") or "",
                        "status": _status(child),
                        "time": float(child.get("time") or 0),
                        "message": _message(child),
                    }
                )

    visit(ET.parse(path).getroot(), [])
    return tests


def _pytest_location(classname, base):
    """Split a pytest classname into the test file and the class within it."""
    parts = classname.split(".")
    for i in range(len(parts), 0, -1):
        candidate = base.joinpath(*parts[:i]).with_suffix(".py")
        if candidate.exists():
            return _rel(candidate), parts[i:]
    for i, part in enumerate(parts):
        if part.startswith("test_"):
            return _rel(base.joinpath(*parts[: i + 1]).with_suffix(".py")), parts[
                i + 1 :
            ]
    return classname, []


def read_junit_pytest(path, layer, base):
    """pytest's JUnit file, with a test's docstring summary in a `doc` property."""
    tests = []
    for case in ET.parse(path).iter("testcase"):
        file, classes = _pytest_location(case.get("classname") or "", base)
        name = case.get("name") or ""
        doc = None
        for prop in case.iter("property"):
            if prop.get("name") == "doc":
                doc = prop.get("value")
        title = _humanise(name)
        if doc:
            params = name.partition("[")[2]
            doc = _first_sentence(doc)
            title = f"{doc} [{params}" if params else doc
        tests.append(
            {
                "layer": layer,
                "file": file,
                "id": "::".join([file, *classes, name]),
                "name": name,
                "group": " ".join(_words(c) for c in classes) or None,
                "title": title,
                "status": _status(case),
                "time": float(case.get("time") or 0),
                "message": _message(case),
            }
        )
    return tests


def _go_test_files(cli_dir):
    """Each Go test function's file, keyed by package directory and name."""
    found = {}
    for path in cli_dir.rglob("*_test.go"):
        for match in re.finditer(r"^func (Test\w*)\(", path.read_text(), re.MULTILINE):
            found[(str(path.parent), match.group(1))] = path
    return found


def read_go_json(path, cli_dir):
    """`go test -json`: a test per top-level test function, its subtests as cases."""
    module = re.search(
        r"^module\s+(\S+)", (cli_dir / "go.mod").read_text(), re.MULTILINE
    )
    module = module.group(1) if module else ""
    files = _go_test_files(cli_dir)
    tests = {}
    package_output = collections.defaultdict(list)
    package_status = {}
    for line in Path(path).read_text().splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        package = event.get("Package", "")
        name = event.get("Test")
        action = event.get("Action")
        if not name:
            if action == "output":
                package_output[package].append(event.get("Output", ""))
            elif action in ("pass", "fail", "skip"):
                package_status[package] = action
            continue
        top, _, sub = name.partition("/")
        test = tests.setdefault(
            (package, top),
            {"output": [], "cases": {}, "status": None, "time": 0.0},
        )
        if action == "output":
            test["output"].append(event.get("Output", ""))
        elif action in ("pass", "fail", "skip"):
            if sub:
                test["cases"][sub] = action
            else:
                test["status"] = action
                test["time"] = float(event.get("Elapsed") or 0)

    results = []
    for (package, name), test in tests.items():
        directory = cli_dir / package.removeprefix(module).lstrip("/")
        file = files.get((str(directory), name))
        file = _rel(file) if file else _rel(directory / "?")
        status = {"pass": "pass", "fail": "fail", "skip": "skip"}.get(
            test["status"], "fail"
        )
        title = _words(name)
        if test["cases"]:
            title += f" ({len(test['cases'])} cases)"
        message = None
        if status == "fail":
            failed = [c for c, s in test["cases"].items() if s == "fail"]
            output = "".join(
                o
                for o in test["output"]
                if not re.match(
                    r"\s*(=== (RUN|PAUSE|CONT|NAME)|--- (PASS|FAIL|SKIP))", o
                )
            )
            message = (
                f"Failed cases: {', '.join(failed)}\n" if failed else ""
            ) + output
        results.append(
            {
                "layer": "cli",
                "file": file,
                "id": f"{package.removeprefix(module).lstrip('/') or '.'}.{name}",
                "title": title,
                "status": status,
                "time": test["time"],
                "message": message,
            }
        )
    # A package that fails without running its tests (it doesn't build, say).
    for package, status in package_status.items():
        if status == "fail" and not any(
            p == package and t["status"] == "fail" for (p, _), t in tests.items()
        ):
            directory = cli_dir / package.removeprefix(module).lstrip("/")
            results.append(
                {
                    "layer": "cli",
                    "file": _rel(directory / "?"),
                    "id": package,
                    "title": f"package {package.removeprefix(module).lstrip('/')} failed",
                    "status": "fail",
                    "time": 0.0,
                    "message": "".join(package_output[package]),
                }
            )
    return results


def feature_key(test):
    path = Path(test["file"])
    stem = path.name
    for suffix in (".test.ts", ".test.js", "_test.go", ".py"):
        stem = stem.removesuffix(suffix)
    stem = stem.removeprefix("test_")
    if test["layer"] == "cli":
        return f"{path.parent.name}/{stem}"
    return stem


def assign_feature(test):
    key = feature_key(test)
    if re.search(OTHER, key):
        return OTHER_FEATURE, False
    for feature, pattern in FEATURES:
        if re.search(pattern, key):
            return feature, False
    return key.rsplit("/", 1)[-1].replace("_", " ").capitalize(), True


def load_results(out):
    tests = []
    present = {}
    sources = [
        ("engine", out / "engine.xml", lambda p: read_junit_node(p, "engine")),
        ("cli", out / "cli.json", lambda p: read_go_json(p, ROOT / "cli")),
        (
            "adapter",
            out / "adapter.xml",
            lambda p: read_junit_pytest(p, "adapter", ROOT / "adapters" / "python"),
        ),
        (
            "conformance",
            out / "conformance.xml",
            lambda p: read_junit_pytest(
                p, "conformance", ROOT / "adapters" / "conformance"
            ),
        ),
        ("e2e", out / "e2e.xml", lambda p: read_junit_pytest(p, "e2e", ROOT)),
    ]
    for layer, path, read in sources:
        if path.exists() and path.stat().st_size:
            try:
                found = read(path)
            except (ET.ParseError, OSError) as error:
                print(f"warning: can't read {path}: {error}", file=sys.stderr)
                continue
            present[layer] = path
            tests.extend(found)
    for test in tests:
        test["feature"], test["derived"] = assign_feature(test)
    return tests, present


# Coverage


def _istanbul_lines(path, base):
    """Per file: line -> hit count, from an istanbul coverage-final.json."""
    data = json.loads(Path(path).read_text())
    files = {}
    for file, entry in data.items():
        rel = _rel(file, base)
        if rel.startswith("/") or "node_modules/" in rel or "/test/" in f"/{rel}":
            continue
        lines = {}
        for key, loc in entry["statementMap"].items():
            line = loc["start"]["line"]
            lines[line] = max(lines.get(line, 0), entry["s"].get(key, 0))
        files[rel] = lines
    return files


def read_go_profile(path, module):
    """Blocks of a Go cover profile: (file, block) -> (statements, covered)."""
    blocks = {}
    for line in Path(path).read_text().splitlines():
        if line.startswith("mode:") or not line.strip():
            continue
        location, statements, count = line.rsplit(" ", 2)
        file, _, block = location.partition(":")
        file = file.removeprefix(module).lstrip("/")
        key = (file, block)
        previous = blocks.get(key, (0, False))
        blocks[key] = (int(statements), previous[1] or int(count) > 0)
    return blocks


def compare(own, e2e):
    """Per file: [total, own, e2e, only e2e, neither], from {file: {unit: (weight, hit)}}."""
    rows = {}
    for file in set(own) | set(e2e):
        a, b = own.get(file, {}), e2e.get(file, {})
        row = [0, 0, 0, 0, 0]
        for unit in set(a) | set(b):
            weight = (a.get(unit) or b.get(unit))[0]
            in_a = a.get(unit, (0, False))[1]
            in_b = b.get(unit, (0, False))[1]
            row[0] += weight
            row[1] += weight * in_a
            row[2] += weight * in_b
            row[3] += weight * (in_b and not in_a)
            row[4] += weight * (not in_a and not in_b)
        rows[file] = row
    return rows


def load_coverage(out):
    coverage = {}
    cov = out / "coverage"
    engine_own = cov / "engine" / "coverage-final.json"
    engine_e2e = cov / "engine-e2e" / "coverage-final.json"
    if engine_own.exists() or engine_e2e.exists():

        def lines(path):
            if not path.exists():
                return {}
            return {
                f: {line: (1, hits > 0) for line, hits in ls.items()}
                for f, ls in _istanbul_lines(path, ROOT / "engine").items()
            }

        coverage["engine"] = {
            "unit": "lines",
            "rows": compare(lines(engine_own), lines(engine_e2e)),
            "has": (engine_own.exists(), engine_e2e.exists()),
        }
    cli_own, cli_e2e = cov / "cli-unit.cov", cov / "cli-e2e.cov"
    if cli_own.exists() or cli_e2e.exists():
        module = re.search(
            r"^module\s+(\S+)", (ROOT / "cli" / "go.mod").read_text(), re.MULTILINE
        ).group(1)

        def blocks(path):
            files = collections.defaultdict(dict)
            if path.exists():
                for (file, block), value in read_go_profile(path, module).items():
                    files[file][block] = value
            return files

        coverage["cli"] = {
            "unit": "statements",
            "rows": compare(blocks(cli_own), blocks(cli_e2e)),
            "has": (cli_own.exists(), cli_e2e.exists()),
        }
    return coverage


# Fixed sleeps in the end-to-end tests


def find_sleeps(tests_dir):
    """Test id (without parameters) -> [(line, seconds)] for literal sleeps."""
    found = {}
    for path in sorted(tests_dir.glob("test_*.py")):
        try:
            tree = ast.parse(path.read_text())
        except SyntaxError:
            continue
        rel = _rel(path)

        def visit(node, prefix, rel=rel):
            for child in ast.iter_child_nodes(node):
                if isinstance(child, ast.ClassDef):
                    visit(child, [*prefix, child.name])
                elif isinstance(
                    child, (ast.FunctionDef, ast.AsyncFunctionDef)
                ) and child.name.startswith("test"):
                    sleeps = []
                    for call in ast.walk(child):
                        if not isinstance(call, ast.Call) or not call.args:
                            continue
                        func = call.func
                        name = (
                            func.attr
                            if isinstance(func, ast.Attribute)
                            else getattr(func, "id", None)
                        )
                        arg = call.args[0]
                        if (
                            name == "sleep"
                            and isinstance(arg, ast.Constant)
                            and isinstance(arg.value, (int, float))
                            and arg.value >= SLEEP_THRESHOLD
                        ):
                            sleeps.append((call.lineno, float(arg.value)))
                    if sleeps:
                        found["::".join([rel, *prefix, child.name])] = sleeps

        visit(tree, [])
    return found


# Rendering


def fmt_time(seconds):
    if seconds < 0.001:
        return "<1 ms"
    if seconds < 1:
        return f"{seconds * 1000:.0f} ms"
    if seconds < 60:
        return f"{seconds:.1f} s"
    return f"{int(seconds // 60)} min {seconds % 60:.0f} s"


def pct(part, whole):
    return f"{100 * part / whole:.1f}%" if whole else "–"


def slug(text):
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def esc(text):
    return html.escape(str(text), quote=True)


def inline(text):
    """Escaped text, with ``code`` and `code` from docstrings set as code."""
    return re.sub(
        r"``(.+?)``|`([^`]+)`",
        lambda m: f"<code>{m.group(1) or m.group(2)}</code>",
        esc(text),
    )


MARKS = {"pass": ("✓", "passed"), "fail": ("✕", "failed"), "skip": ("○", "skipped")}


def ordered_features(tests):
    names = {t["feature"] for t in tests}
    known = [f for f, _ in FEATURES if f in names]
    derived = sorted(n for n in names if n not in known and n != OTHER_FEATURE)
    return known + derived + ([OTHER_FEATURE] if OTHER_FEATURE in names else [])


def counts(tests):
    c = collections.Counter(t["status"] for t in tests)
    return c["pass"] + c["fail"] + c["skip"], c["fail"], c["skip"]


def git_describe():
    sha = os.environ.get("GITHUB_SHA")
    if not sha:
        try:
            sha = subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
        except (OSError, subprocess.CalledProcessError):
            sha = ""
    return sha[:10]


CSS = """
:root {
  --bg: #fbfbf9; --fg: #1f2023; --muted: #6a6c72; --faint: #9a9ca1;
  --line: #e3e3df; --panel: #ffffff; --code: #f3f3f0;
  --accent: #3156c4; --pass: #1d7a3a; --fail: #c0362c; --skip: #8a6a00;
  --own: #3156c4; --e2e: #d08a1c; --none: #dcdcd7;
  color-scheme: light;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #141517; --fg: #e6e6e3; --muted: #9c9ea4; --faint: #6f7177;
    --line: #2c2e32; --panel: #1b1c1f; --code: #232428;
    --accent: #8aa7ff; --pass: #5cc27e; --fail: #ff7b6e; --skip: #e0b84a;
    --own: #7d9cff; --e2e: #e6a33e; --none: #3a3c41;
    color-scheme: dark;
  }
}
* { box-sizing: border-box; }
html { -webkit-text-size-adjust: 100%; }
body {
  margin: 0; background: var(--bg); color: var(--fg);
  font: 15px/1.55 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
}
main { max-width: 1040px; margin: 0 auto; padding: 32px 16px 64px; }
h1 { font-size: 1.7rem; line-height: 1.2; margin: 0 0 4px; letter-spacing: -0.01em; }
h2 { font-size: 1.25rem; margin: 48px 0 6px; padding-top: 8px; border-top: 1px solid var(--line); }
h3 { font-size: 1rem; margin: 28px 0 8px; }
h4 { font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.06em; color: var(--muted); margin: 18px 0 4px; }
p { margin: 6px 0; }
a { color: var(--accent); text-decoration: none; }
a:hover { text-decoration: underline; }
.matrix td.n a { color: inherit; }
code { background: var(--code); border-radius: 3px; padding: 0 3px; }
code, .mono, pre { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.85em; }
.lede { color: var(--muted); margin: 0 0 20px; }
.meta { color: var(--muted); font-size: 0.85rem; }
.verdict { display: flex; flex-wrap: wrap; gap: 8px 24px; align-items: baseline; margin: 20px 0 8px; }
.verdict .big { font-size: 1.15rem; font-weight: 600; }
.verdict .ok { color: var(--pass); }
.verdict .bad { color: var(--fail); }
.suites { display: flex; flex-wrap: wrap; gap: 6px 18px; font-size: 0.85rem; color: var(--muted); margin: 0; padding: 0; list-style: none; }
.suites b { color: var(--fg); font-weight: 600; }
.scroll { overflow-x: auto; -webkit-overflow-scrolling: touch; margin: 12px 0; }
table { border-collapse: collapse; width: 100%; font-variant-numeric: tabular-nums; }
th, td { padding: 6px 10px; border-bottom: 1px solid var(--line); text-align: right; white-space: nowrap; }
th { font-size: 0.75rem; text-transform: uppercase; letter-spacing: 0.05em; color: var(--muted); font-weight: 600; }
th:first-child, td:first-child { text-align: left; white-space: normal; }
tfoot td, tfoot th { border-bottom: 0; border-top: 2px solid var(--line); font-weight: 600; color: var(--fg); }
.matrix td:first-child { position: sticky; left: 0; background: var(--bg); min-width: 11em; }
.matrix td.n { position: relative; }
.matrix td.n span.v { position: relative; }
.matrix td.n::before { content: ""; position: absolute; inset: 3px; border-radius: 4px; background: var(--accent); opacity: var(--w, 0); }
.matrix td.zero { color: var(--faint); }
.matrix td.failed { color: var(--fail); font-weight: 700; }
.matrix td.failed::before { background: var(--fail); opacity: 0.14; }
.matrix .total { color: var(--muted); }
.matrix .short { display: none; }
.note { color: var(--muted); font-size: 0.85rem; }
.tag { font-size: 0.72rem; color: var(--muted); border: 1px solid var(--line); border-radius: 3px; padding: 0 4px; margin-left: 6px; white-space: nowrap; }
details.feature { border-top: 1px solid var(--line); }
details.feature > summary { cursor: pointer; padding: 10px 0; list-style: none; display: flex; flex-wrap: wrap; gap: 4px 14px; align-items: baseline; }
details.feature > summary::-webkit-details-marker { display: none; }
details.feature > summary::before { content: "▸"; color: var(--faint); width: 1em; display: inline-block; transition: transform 0.15s; }
details.feature[open] > summary::before { transform: rotate(90deg); }
details.feature > summary .name { font-weight: 600; font-size: 1.02rem; }
details.feature > summary .by { color: var(--muted); font-size: 0.85rem; }
details.feature > summary .bad { color: var(--fail); font-weight: 600; font-size: 0.85rem; }
.body { padding: 0 0 16px 1.4em; }
.file { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.76rem; color: var(--faint); margin: 10px 0 2px; word-break: break-all; }
ul.tests { list-style: none; margin: 0; padding: 0; }
ul.tests li { display: grid; grid-template-columns: 1.3em 1fr auto; gap: 0 8px; padding: 2px 0; align-items: baseline; }
ul.tests .group { color: var(--muted); }
.mark { font-weight: 700; text-align: center; }
.pass .mark { color: var(--pass); }
.fail .mark { color: var(--fail); }
.skip .mark { color: var(--skip); }
.skip .title { color: var(--muted); }
.fail .title { color: var(--fail); font-weight: 600; }
.dur { color: var(--faint); font-size: 0.8rem; font-variant-numeric: tabular-nums; white-space: nowrap; }
pre.msg { grid-column: 2 / 4; background: var(--code); border-left: 3px solid var(--fail); padding: 8px 10px; margin: 4px 0 8px; overflow-x: auto; white-space: pre-wrap; word-break: break-word; max-height: 24em; }
.stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px; margin: 14px 0; }
.stat { background: var(--panel); border: 1px solid var(--line); border-radius: 6px; padding: 10px 12px; }
.stat .k { font-size: 0.75rem; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; }
.stat .v { font-size: 1.3rem; font-weight: 600; font-variant-numeric: tabular-nums; }
.stat .s { font-size: 0.8rem; color: var(--muted); }
.bar { display: flex; height: 8px; width: 120px; border-radius: 2px; overflow: hidden; background: var(--none); }
.bar i { display: block; height: 100%; }
.bar .o { background: var(--own); }
.bar .e { background: var(--e2e); background-image: repeating-linear-gradient(45deg, transparent 0 2px, rgba(0,0,0,0.18) 2px 4px); }
.legend { display: flex; flex-wrap: wrap; gap: 4px 16px; font-size: 0.8rem; color: var(--muted); }
.legend i { display: inline-block; width: 10px; height: 10px; border-radius: 2px; margin-right: 5px; vertical-align: -1px; }
.legend .o { background: var(--own); }
.legend .e { background: var(--e2e); background-image: repeating-linear-gradient(45deg, transparent 0 2px, rgba(0,0,0,0.18) 2px 4px); }
.legend .n { background: var(--none); }
details.more > summary { cursor: pointer; color: var(--accent); font-size: 0.9rem; margin: 6px 0; }
ol.slow { margin: 4px 0 0; padding-left: 1.6em; }
ol.slow li { padding: 2px 0; }
ol.slow .dur { margin-left: 6px; }
.cols { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 0 32px; }
@media (max-width: 560px) {
  body { font-size: 14px; }
  main { padding-top: 20px; }
  .bar { width: 64px; }
  .matrix td:first-child { min-width: 7.5em; }
  .matrix .long { display: none; }
  .matrix .short { display: inline; }
  th, td { padding: 5px 6px; }
}
@media print {
  body { background: #fff; color: #000; font-size: 11px; }
  main { max-width: none; padding: 0; }
  h2 { break-after: avoid; }
  details.feature, tr, li { break-inside: avoid; }
  details.feature > summary::before { content: ""; }
  .scroll { overflow: visible; }
  pre.msg { max-height: none; }
}
"""

PRINT_SCRIPT = (
    "addEventListener('beforeprint',()=>document.querySelectorAll('details')"
    ".forEach(d=>{d.dataset.closed=d.open?'':'1';d.open=true}));"
    "addEventListener('afterprint',()=>document.querySelectorAll('details[data-closed=\"1\"]')"
    ".forEach(d=>d.open=false));"
)


def render_matrix(tests, features, layers):
    by = collections.defaultdict(list)
    for t in tests:
        by[(t["feature"], t["layer"])].append(t)
    peak = max((len(v) for v in by.values()), default=1)

    def cell(group, link=None, total=False):
        n, failed, skipped = counts(group)
        if not n:
            return '<td class="n zero" title="none">·</td>'
        marks = ""
        if failed:
            marks += f" ✕{failed}"
        if skipped:
            marks += f" ○{skipped}"
        cls = "n" + (" failed" if failed else "") + (" total" if total else "")
        weight = 0 if total else round(0.06 + 0.22 * (n / peak) ** 0.5, 3)
        label = (
            f"{n} tests"
            + (f", {failed} failed" if failed else "")
            + (f", {skipped} skipped" if skipped else "")
        )
        value = f"{n}{marks}"
        if link:
            value = f'<a href="#{link}">{value}</a>'
        return f'<td class="{cls}" style="--w:{weight}" title="{label}"><span class="v">{value}</span></td>'

    short = {"conformance": "Conf.", "e2e": "E2E"}
    head = "".join(
        f'<th><span class="long">{esc(LAYER_NAMES[l])}</span><span class="short">{esc(short.get(l, LAYER_NAMES[l]))}</span></th>'
        for l in layers
    )
    rows = []
    for feature in features:
        name = esc(feature)
        tag = ""
        if any(t["derived"] for t in tests if t["feature"] == feature):
            tag = '<span class="tag" title="Named after its file; not in the feature table">from file name</span>'
        cells = "".join(cell(by[(feature, l)], slug(feature)) for l in layers)
        row_total = cell([t for t in tests if t["feature"] == feature], total=True)
        rows.append(
            f'<tr><td><a href="#{slug(feature)}">{name}</a>{tag}</td>{cells}{row_total}</tr>'
        )
    foot = "".join(
        cell([t for t in tests if t["layer"] == l], total=True) for l in layers
    )
    return (
        '<div class="scroll"><table class="matrix"><thead><tr><th>Feature</th>'
        f"{head}<th>Total</th></tr></thead><tbody>{''.join(rows)}</tbody>"
        f"<tfoot><tr><td>Total</td>{foot}{cell(tests, total=True)}</tr></tfoot></table></div>"
    )


def render_test(t):
    mark, word = MARKS[t["status"]]
    group = f'<span class="group">{esc(t["group"])} · </span>' if t.get("group") else ""
    hint = f' title="{esc(t["name"])}"' if t.get("name") else ""
    out = (
        f'<li class="{t["status"]}"><span class="mark" role="img" aria-label="{word}" title="{word}">{mark}</span>'
        f'<span class="title"{hint}>{group}{inline(t["title"])}</span><span class="dur">{fmt_time(t["time"])}</span>'
    )
    if t["status"] == "fail" and t.get("message"):
        lines = t["message"].rstrip().splitlines()
        if len(lines) > 80:
            lines = lines[:80] + [f"… {len(lines) - 80} more lines"]
        out += f'<pre class="msg">{esc(chr(10).join(lines))}</pre>'
    return out + "</li>"


def render_feature(feature, tests, layers):
    mine = [t for t in tests if t["feature"] == feature]
    n, failed, _skipped = counts(mine)
    by_layer = collections.defaultdict(list)
    for t in mine:
        by_layer[t["layer"]].append(t)
    summary_by = " · ".join(
        f"{LAYER_NAMES[l]} {len(by_layer[l])}" for l in layers if by_layer[l]
    )
    bad = f'<span class="bad">✕ {failed} failed</span>' if failed else ""
    parts = []
    for layer in layers:
        group = by_layer[layer]
        if not group:
            continue
        parts.append(f"<h4>{esc(LAYER_NAMES[layer])}</h4>")
        by_file = collections.defaultdict(list)
        for t in group:
            by_file[t["file"]].append(t)
        for file in sorted(by_file):
            parts.append(f'<p class="file">{esc(file)}</p><ul class="tests">')
            parts.extend(render_test(t) for t in by_file[file])
            parts.append("</ul>")
    note = ""
    if feature == OTHER_FEATURE:
        note = '<p class="note">Files that hold tests of many features, listed by file.</p>'
    elif any(t["derived"] for t in mine):
        note = '<p class="note">Named after its file: no entry in the feature table matches it.</p>'
    return (
        f'<details class="feature" id="{slug(feature)}"{" open" if failed else ""}>'
        f'<summary><span class="name">{esc(feature)}</span><span class="by">{n} tests: {summary_by}</span>{bad}</summary>'
        f'<div class="body">{note}{"".join(parts)}</div></details>'
    )


def render_coverage(name, data):
    rows = data["rows"]
    unit = data["unit"]
    total = [sum(r[i] for r in rows.values()) for i in range(5)]
    has_own, has_e2e = data["has"]
    combined = total[1] + total[3]
    stats = [
        (
            "Own tests",
            pct(total[1], total[0]),
            f"{total[1]:,} of {total[0]:,} {unit}" if has_own else "not collected",
        ),
        (
            "End to end",
            pct(total[2], total[0]),
            f"{total[2]:,} {unit}" if has_e2e else "not collected",
        ),
        ("Only end to end", f"{total[3]:,}", f"{pct(total[3], total[0])} of {unit}"),
        ("Neither", f"{total[4]:,}", f"{pct(total[4], total[0])} of {unit}"),
        ("Either", pct(combined, total[0]), f"{combined:,} {unit}"),
    ]
    cards = "".join(
        f'<div class="stat"><div class="k">{esc(k)}</div><div class="v">{esc(v)}</div><div class="s">{esc(s)}</div></div>'
        for k, v, s in stats
    )

    def row(file, r):
        own_w = 100 * r[1] / r[0] if r[0] else 0
        e2e_w = 100 * r[3] / r[0] if r[0] else 0
        return (
            f'<tr><td class="mono">{esc(file)}</td><td>{r[0]:,}</td><td>{pct(r[1], r[0])}</td>'
            f"<td>{r[3]:,}</td><td>{r[4]:,}</td>"
            f'<td><div class="bar" role="img" aria-label="{pct(r[1], r[0])} own, {pct(r[3], r[0])} only end to end">'
            f'<i class="o" style="width:{own_w:.1f}%"></i><i class="e" style="width:{e2e_w:.1f}%"></i></div></td></tr>'
        )

    ordered = sorted(rows.items(), key=lambda kv: (-kv[1][3], -kv[1][4], kv[0]))
    head = (
        f"<thead><tr><th>File</th><th>{unit.capitalize()}</th><th>Own tests</th>"
        "<th>Only e2e</th><th>Neither</th><th></th></tr></thead>"
    )
    first, rest = ordered[:20], ordered[20:]
    out = [
        f'<div class="stats">{cards}</div>',
        (
            '<p class="legend"><span><i class="o"></i>covered by its own tests</span>'
            '<span><i class="e"></i>covered only from end to end</span><span><i class="n"></i>covered by neither</span></p>'
        ),
        f'<div class="scroll"><table>{head}<tbody>{"".join(row(f, r) for f, r in first)}</tbody></table></div>',
    ]
    if rest:
        out.append(
            f'<details class="more"><summary>The other {len(rest)} files</summary>'
            f'<div class="scroll"><table>{head}<tbody>{"".join(row(f, r) for f, r in rest)}</tbody></table></div></details>'
        )
    return "".join(out)


def render_html(tests, present, coverage, sleeps, runs):
    layers = [l for l, _ in LAYERS if l in present]
    features = ordered_features(tests)
    n, failed, skipped = counts(tests)
    passed = n - failed - skipped
    when = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M UTC")
    sha = git_describe()

    suite_items = []
    for layer, label in LAYERS:
        run = runs.get(layer, {})
        if layer not in present:
            if run:
                suite_items.append(
                    f"<li><b>{esc(label)}</b> produced no results (exit {run.get('exit')})</li>"
                )
            continue
        group = [t for t in tests if t["layer"] == layer]
        gn, gf, _gs = counts(group)
        took = f", {fmt_time(run['seconds'])}" if run.get("seconds") else ""
        state = f"{gf} failed" if gf else "all passed"
        suite_items.append(f"<li><b>{esc(label)}</b> {gn} tests, {state}{took}</li>")

    verdict_cls = "bad" if failed else "ok"
    verdict = f"{failed} failed" if failed else "All passed"
    head = (
        f'<h1>Coflux tests</h1><p class="meta">{esc(when)}{" · " + esc(sha) if sha else ""}</p>'
        f'<div class="verdict"><span class="big {verdict_cls}">{"✕ " if failed else "✓ "}{esc(verdict)}</span>'
        f"<span>{n:,} tests: {passed:,} passed, {failed:,} failed, {skipped:,} skipped</span></div>"
        f'<ul class="suites">{"".join(suite_items)}</ul>'
    )

    failures = [t for t in tests if t["status"] == "fail"]
    failed_list = ""
    if failures:
        items = "".join(
            f'<li><a href="#{slug(t["feature"])}">{esc(t["title"])}</a> '
            f'<span class="note">{esc(LAYER_NAMES[t["layer"]])} · {esc(t["file"])}</span></li>'
            for t in failures[:50]
        )
        failed_list = f"<h3>Failures</h3><ul>{items}</ul>"

    sections = [
        head,
        failed_list,
        "<h2>Where each feature is tested</h2>",
        (
            '<p class="lede">Tests per feature and layer. ✕ counts failures and ○ skips. '
            "A feature is found from its test file's name.</p>"
        ),
        render_matrix(tests, features, layers),
        "<h2>What each feature does</h2>",
        '<p class="lede">Every test as one line, by layer and file.</p>',
        "".join(render_feature(f, tests, layers) for f in features),
    ]

    if coverage:
        sections.append("<h2>Coverage by suite</h2>")
        sections.append(
            '<p class="lede">What each component\'s own tests reach, and what only the end-to-end '
            "suite does. Files are ordered by what only end to end reaches.</p>"
        )
        for key, title in (("engine", "Engine"), ("cli", "CLI")):
            if key in coverage:
                sections.append(f"<h3>{title}</h3>")
                sections.append(render_coverage(key, coverage[key]))

    slow_blocks = []
    for layer in layers:
        group = sorted(
            (t for t in tests if t["layer"] == layer), key=lambda t: -t["time"]
        )[:10]
        if not group:
            continue
        items = "".join(
            f'<li>{esc(t["title"])}<span class="dur">{fmt_time(t["time"])}</span>'
            f'<div class="file">{esc(t["file"])}</div></li>'
            for t in group
        )
        total = sum(t["time"] for t in tests if t["layer"] == layer)
        slow_blocks.append(
            f'<div><h3>{esc(LAYER_NAMES[layer])} <span class="note">{fmt_time(total)} summed</span></h3>'
            f'<ol class="slow">{items}</ol></div>'
        )
    sections.append("<h2>Slowest tests</h2>")
    sections.append(f'<div class="cols">{"".join(slow_blocks)}</div>')

    if "e2e" in present or sleeps:
        times = {}
        for t in tests:
            if t["layer"] == "e2e":
                base = t["id"].split("[", 1)[0]
                times[base] = max(times.get(base, 0), t["time"])
        ordered = sorted(
            sleeps.items(), key=lambda kv: (-sum(s for _, s in kv[1]), kv[0])
        )
        total = sum(s for v in sleeps.values() for _, s in v)
        rows = "".join(
            f'<tr><td class="mono">{esc(test_id)}</td><td>{len(v)}</td><td>{sum(s for _, s in v):.1f} s</td>'
            f"<td>{fmt_time(times[test_id]) if test_id in times else '–'}</td>"
            f'<td class="mono">{esc(", ".join(f"L{line} {s:g}s" for line, s in v))}</td></tr>'
            for test_id, v in ordered
        )
        sections.append("<h3>Fixed sleeps in end-to-end tests</h3>")
        sections.append(
            f'<p class="lede">{len(sleeps)} tests sleep for a fixed {SLEEP_THRESHOLD:g} s or more, '
            f"{total:.1f} s between them, found by reading <code>tests/test_*.py</code>. "
            "These make the suite slow, and flaky under load.</p>"
        )
        if rows:
            sections.append(
                '<div class="scroll"><table><thead><tr><th>Test</th><th>Sleeps</th><th>Asleep</th>'
                f"<th>Took</th><th>Where</th></tr></thead><tbody>{rows}</tbody></table></div>"
            )

    return (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>Coflux tests</title><style>{CSS}</style></head><body><main>"
        + "".join(sections)
        + f"</main><script>{PRINT_SCRIPT}</script></body></html>\n"
    )


def render_markdown(tests, present, coverage, runs):
    layers = [l for l, _ in LAYERS if l in present]
    n, failed, skipped = counts(tests)
    lines = [
        f"## Tests: {'✕ ' + str(failed) + ' failed' if failed else '✓ all passed'}",
        "",
        f"{n} tests: {n - failed - skipped} passed, {failed} failed, {skipped} skipped.",
        "",
    ]
    missing = [LAYER_NAMES[l] for l in runs if l not in present]
    if missing:
        lines += [f"No results from: {', '.join(missing)}.", ""]

    def cell(group):
        gn, gf, gs = counts(group)
        if not gn:
            return "·"
        text = str(gn) + (f" ✕{gf}" if gf else "") + (f" ○{gs}" if gs else "")
        return f"**{text}**" if gf else text

    lines.append(
        "| Feature | " + " | ".join(LAYER_NAMES[l] for l in layers) + " | Total |"
    )
    lines.append("|---|" + "---:|" * (len(layers) + 1))
    for feature in ordered_features(tests):
        mine = [t for t in tests if t["feature"] == feature]
        cells = [cell([t for t in mine if t["layer"] == l]) for l in layers]
        lines.append(f"| {feature} | " + " | ".join(cells) + f" | {cell(mine)} |")
    foot = [cell([t for t in tests if t["layer"] == l]) for l in layers]
    lines.append("| **Total** | " + " | ".join(foot) + f" | {cell(tests)} |")

    failures = [t for t in tests if t["status"] == "fail"]
    if failures:
        lines += ["", "### Failures", ""]
        for t in failures[:30]:
            first = (t.get("message") or "").strip().splitlines()
            reason = f": {first[0][:160]}" if first else ""
            lines.append(f"- {LAYER_NAMES[t['layer']]}, `{t['id']}`{reason}")
        if len(failures) > 30:
            lines.append(f"- and {len(failures) - 30} more")

    if coverage:
        lines += ["", "### Coverage", ""]
        for key, title in (("engine", "Engine"), ("cli", "CLI")):
            if key not in coverage:
                continue
            rows = coverage[key]["rows"].values()
            t = [sum(r[i] for r in rows) for i in range(5)]
            unit = coverage[key]["unit"]
            lines.append(
                f"- **{title}** ({t[0]:,} {unit}): own tests {pct(t[1], t[0])}, end to end {pct(t[2], t[0])}, "
                f"only end to end {t[3]:,} ({pct(t[3], t[0])}), neither {t[4]:,} ({pct(t[4], t[0])})"
            )
    return "\n".join(lines) + "\n"


def build(out):
    tests, present = load_results(out)
    if not tests:
        print(f"No results in {out}", file=sys.stderr)
        return 1
    coverage = load_coverage(out)
    sleeps = find_sleeps(ROOT / "tests")
    runs = {}
    if (out / "runs.json").exists():
        runs = json.loads((out / "runs.json").read_text())
    (out / "report.html").write_text(
        render_html(tests, present, coverage, sleeps, runs)
    )
    (out / "summary.md").write_text(render_markdown(tests, present, coverage, runs))
    n, failed, skipped = counts(tests)
    print(f"{n} tests, {failed} failed, {skipped} skipped")
    print(f"Report: {out / 'report.html'}")
    print(f"Summary: {out / 'summary.md'}")
    return 0


# Running


SUITES = ["engine", "cli", "adapter", "conformance", "e2e"]


def _run(name, command, cwd, log, env=None, stdout=None):
    """Run a suite's command, its output to a log; returns the exit status."""
    print(f"== {name}: {shlex.join(str(c) for c in command)}", flush=True)
    started = time.monotonic()
    with open(log, "w") as log_file:
        try:
            status = subprocess.run(
                [str(c) for c in command],
                cwd=cwd,
                env={**os.environ, **(env or {})},
                stdout=stdout or log_file,
                stderr=log_file if stdout else subprocess.STDOUT,
                check=False,
            ).returncode
        except FileNotFoundError as error:
            log_file.write(f"{error}\n")
            status = 127
    seconds = time.monotonic() - started
    print(
        f"   {'ok' if status == 0 else f'failed (exit {status})'} in {fmt_time(seconds)}; log: {log}",
        flush=True,
    )
    if status != 0:
        tail = Path(log).read_text().splitlines()[-15:]
        for line in tail:
            print(f"   | {line}")
    return status, seconds


def _remove(*paths):
    for path in paths:
        if path.is_dir():
            shutil.rmtree(path)
        elif path.exists():
            path.unlink()


def run(args):
    out = args.out
    out.mkdir(parents=True, exist_ok=True)
    logs = out / "logs"
    logs.mkdir(exist_ok=True)
    cov = out / "coverage"
    suites = args.suite or [
        s
        for s in SUITES
        if s != "conformance" or (ROOT / "adapters" / "conformance").is_dir()
    ]
    runs = {}
    if (out / "runs.json").exists():
        runs = json.loads((out / "runs.json").read_text())

    def record(name, status, seconds):
        runs[name] = {"exit": status, "seconds": round(seconds, 2)}

    bin_dir = out / "bin"
    cli_bin = bin_dir / "coflux"
    if "e2e" in suites:
        bin_dir.mkdir(exist_ok=True)
        flags = ["-cover", "-coverpkg=./..."] if args.coverage else []
        status, _ = _run(
            "build CLI",
            ["go", "build", *flags, "-o", cli_bin, "./cmd/coflux"],
            ROOT / "cli",
            logs / "build-cli.log",
        )
        if status != 0:
            record("e2e", status, 0)
            suites = [s for s in suites if s != "e2e"]

    if "engine" in suites:
        _remove(out / "engine.xml", cov / "engine-v8", cov / "engine")
        env = {}
        if args.coverage:
            env["NODE_V8_COVERAGE"] = str((cov / "engine-v8").resolve())
        files = sorted(
            str(p.relative_to(ROOT / "engine" / "node"))
            for p in (ROOT / "engine" / "node" / "test").glob("*.test.ts")
        )
        command = [
            "node",
            "--import",
            "tsx",
            "--test",
            "--test-reporter=junit",
            f"--test-reporter-destination={(out / 'engine.xml').resolve()}",
            "--test-reporter=spec",
            "--test-reporter-destination=stdout",
            *files,
        ]
        record(
            "engine",
            *_run(
                "engine", command, ROOT / "engine" / "node", logs / "engine.log", env
            ),
        )

    if "cli" in suites:
        _remove(out / "cli.json", cov / "cli-unit.cov")
        command = ["go", "test", "-json", *(["-race"] if args.race else [])]
        if args.coverage:
            cov.mkdir(parents=True, exist_ok=True)
            command += [
                "-coverpkg=./...",
                f"-coverprofile={(cov / 'cli-unit.cov').resolve()}",
            ]
        command.append("./...")
        with open(out / "cli.json", "w") as results:
            record(
                "cli",
                *_run("cli", command, ROOT / "cli", logs / "cli.log", stdout=results),
            )

    if "adapter" in suites:
        _remove(out / "adapter.xml")
        command = [
            "uv",
            "run",
            "--with",
            "pytest",
            "--with",
            "pydantic",
            "pytest",
            "tests/",
            "-p",
            "no:cacheprovider",
            f"--junitxml={(out / 'adapter.xml').resolve()}",
        ]
        record(
            "adapter",
            *_run(
                "adapter", command, ROOT / "adapters" / "python", logs / "adapter.log"
            ),
        )

    if "conformance" in suites:
        _remove(out / "conformance.xml")
        # Against the Python adapter as it is in the tree. The adapter runs in the
        # fixture's directory, so the path it's imported from has to be absolute.
        # In an environment of its own, as an adapter installed in the active one
        # would give that one's version for the tree's.
        python_adapter = ROOT / "adapters" / "python"
        command = [
            "uv",
            "run",
            "--no-project",
            "--isolated",
            "--with",
            "pytest",
            "--with",
            "pytest-xdist",
            "--with",
            "jsonschema",
            "python",
            "-m",
            "pytest",
            "-n",
            "auto",
            "-p",
            "no:cacheprovider",
            "--adapter=python,-m,coflux",
            f"--fixture={(python_adapter / 'conformance').resolve()}",
            f"--junitxml={(out / 'conformance.xml').resolve()}",
            ".",
        ]
        record(
            "conformance",
            *_run(
                "conformance",
                command,
                ROOT / "adapters" / "conformance",
                logs / "conformance.log",
                env={"PYTHONPATH": str(python_adapter.resolve())},
            ),
        )

    if "e2e" in suites:
        _remove(
            out / "e2e.xml",
            cov / "e2e-v8",
            cov / "engine-e2e",
            cov / "cli-e2e-raw",
            cov / "cli-e2e.cov",
        )
        env = {"COFLUX_BIN": str(cli_bin.resolve())}
        if args.coverage:
            raw = (cov / "cli-e2e-raw").resolve()
            raw.mkdir(parents=True)
            env["NODE_V8_COVERAGE"] = str((cov / "e2e-v8").resolve())
            env["GOCOVERDIR"] = str(raw)
            # Workers started by the ECS and Lambda stand-ins get only the
            # environment a task gives them, so the coverage directory is
            # fixed in a wrapper rather than inherited.
            wrapper = bin_dir / "coflux-e2e"
            wrapper.write_text(
                f'#!/bin/sh\nexport GOCOVERDIR={shlex.quote(str(raw))}\nexec {shlex.quote(str(cli_bin.resolve()))} "$@"\n'
            )
            wrapper.chmod(0o755)
            env["COFLUX_BIN"] = str(wrapper.resolve())
        # The timeout is a guard against a test that hangs, so it's left out for an
        # interpreter without the plugin rather than failing the suite.
        has_timeout = (
            subprocess.run(
                [args.python, "-c", "import pytest_timeout"],
                capture_output=True,
                check=False,
            ).returncode
            == 0
        )
        if not has_timeout:
            print("   pytest-timeout isn't installed: running without a timeout")
        command = [
            args.python,
            "-m",
            "pytest",
            "tests",
            "-n",
            args.workers,
            *([f"--timeout={args.timeout}"] if has_timeout else []),
            "-p",
            "no:cacheprovider",
            f"--junitxml={(out / 'e2e.xml').resolve()}",
            *shlex.split(args.e2e_args or ""),
        ]
        record("e2e", *_run("e2e", command, ROOT, logs / "e2e.log", env))

    if args.coverage:
        reports = [("engine", "engine-v8", "engine"), ("e2e", "e2e-v8", "engine-e2e")]
        for suite, raw, report in reports:
            if suite in suites and (cov / raw).is_dir():
                command = [
                    "npx",
                    "--yes",
                    C8,
                    "report",
                    "--temp-directory",
                    (cov / raw).resolve(),
                    "--reports-dir",
                    (cov / report).resolve(),
                    "--reporter=json",
                    "--exclude",
                    "node/test/**",
                    "--exclude",
                    "**/node_modules/**",
                    "--exclude",
                    "bench/**",
                ]
                status, _ = _run(
                    f"engine coverage ({suite})",
                    command,
                    ROOT / "engine",
                    logs / f"c8-{suite}.log",
                )
                if status == 0:
                    shutil.rmtree(cov / raw)
        if "e2e" in suites and (cov / "cli-e2e-raw").is_dir():
            command = [
                "go",
                "tool",
                "covdata",
                "textfmt",
                f"-i={(cov / 'cli-e2e-raw').resolve()}",
                f"-o={(cov / 'cli-e2e.cov').resolve()}",
            ]
            status, _ = _run(
                "CLI coverage (e2e)", command, ROOT / "cli", logs / "covdata.log"
            )
            if status == 0:
                shutil.rmtree(cov / "cli-e2e-raw")

    (out / "runs.json").write_text(json.dumps(runs, indent=1) + "\n")
    build(out)
    failed = [name for name in suites if runs.get(name, {}).get("exit")]
    if "e2e" in (args.suite or SUITES) and "e2e" not in suites:
        failed.append("e2e")
    if failed:
        print(f"Failed: {', '.join(failed)}")
        return 1
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    default_out = ROOT / "test-results"

    p_run = sub.add_parser("run", help="run the suites and build the report")
    p_run.add_argument(
        "--out",
        type=Path,
        default=default_out,
        help="results directory (default: test-results/)",
    )
    p_run.add_argument(
        "--suite",
        action="append",
        choices=SUITES,
        help="a suite to run; repeat for more (default: all)",
    )
    p_run.add_argument(
        "--coverage", action="store_true", help="collect engine and CLI coverage"
    )
    p_run.add_argument(
        "--race", action="store_true", help="run the CLI's tests with the race detector"
    )
    p_run.add_argument(
        "--python", default=sys.executable, help="interpreter for the end-to-end suite"
    )
    p_run.add_argument(
        "--workers",
        default="auto",
        help="end-to-end workers, for pytest-xdist's -n (default: auto)",
    )
    p_run.add_argument(
        "--timeout",
        default="60",
        help="end-to-end per-test timeout in seconds (default: 60)",
    )
    p_run.add_argument(
        "--e2e-args", help="further arguments for the end-to-end pytest, as one string"
    )

    p_build = sub.add_parser("build", help="build the report from existing results")
    p_build.add_argument(
        "--out",
        type=Path,
        default=default_out,
        help="results directory (default: test-results/)",
    )

    args = parser.parse_args()
    args.out = args.out.resolve()
    if args.command == "run":
        return run(args)
    return build(args.out)


if __name__ == "__main__":
    sys.exit(main())
