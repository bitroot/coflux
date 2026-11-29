#!/usr/bin/env python3
"""What each end-to-end test contributes to CLI coverage.

    e2e-coverage.py collect [-j N] [--force] [TEST ...]
    e2e-coverage.py query --drop TEST ... | --cover | --files

`collect` runs each end-to-end test in a pytest session of its own, several at
a time, against a CLI built with coverage, and keeps the CLI statements each
test reaches. It also keeps the coverage of the CLI's own Go tests. Results
are kept per test, with a fingerprint of the test's file and of the CLI's
source, so a later `collect` reruns only the tests whose file or CLI has
changed (`--force` to rerun regardless; a change under `tests/support/` isn't
noticed). TEST narrows what's run to the ids, files or classes given.

`query` answers from what `collect` kept, without running anything:

  --drop TEST ...  The CLI statements that no remaining end-to-end test and
                   no Go test would reach if these tests were deleted. Exits
                   non-zero if there are any. A TEST is an id, a file, a
                   class, or a file of ids, one per line (`#` for comments).
  --cover          A small set of tests, chosen greedily, that reaches every
                   CLI statement the suite reaches now.
  --files          Per test file: the statements it reaches, those only it
                   reaches, and those only it reaches that no Go test does.

The end-to-end tests run with this interpreter (`--python` to choose
another), which needs pytest, pytest-xdist, pytest-timeout and jsonschema.
"""

import argparse
import collections
import concurrent.futures
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CLI = ROOT / "cli"


def _module():
    return re.search(
        r"^module\s+(\S+)", (CLI / "go.mod").read_text(), re.MULTILINE
    ).group(1)


def read_profile(path, module):
    """Covered blocks of a Go cover profile, as {"file:block": statements}."""
    blocks = {}
    for line in Path(path).read_text().splitlines():
        if line.startswith("mode:") or not line.strip():
            continue
        location, statements, count = line.rsplit(" ", 2)
        if int(count) > 0:
            blocks[location.removeprefix(module).lstrip("/")] = int(statements)
    return blocks


def read_all_blocks(path, module):
    """Every block of a Go cover profile, covered or not."""
    blocks = {}
    for line in Path(path).read_text().splitlines():
        if line.startswith("mode:") or not line.strip():
            continue
        location, statements, _ = line.rsplit(" ", 2)
        blocks[location.removeprefix(module).lstrip("/")] = int(statements)
    return blocks


def cli_fingerprint():
    """A digest of the CLI's source, leaving out its tests, which don't change the binary."""
    digest = hashlib.sha256()
    for path in sorted([*CLI.rglob("*.go"), CLI / "go.mod", CLI / "go.sum"]):
        if path.exists() and not path.name.endswith("_test.go"):
            digest.update(str(path.relative_to(CLI)).encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


def test_dir(data, test_id):
    return data / "tests" / hashlib.sha1(test_id.encode()).hexdigest()[:16]


def selected(test_id, patterns):
    """Whether an id is named by any of the patterns: an id, a file, or a class."""
    for pattern in patterns:
        if test_id == pattern or test_id.startswith((pattern + "::", pattern + "[")):
            return True
    return False


def expand(arguments):
    """Test patterns from the command line, reading any that name a file of ids."""
    patterns = []
    for argument in arguments:
        path = Path(argument)
        if path.is_file() and path.suffix != ".py":
            for line in path.read_text().splitlines():
                line = line.split("#", 1)[0].strip()
                if line:
                    patterns.append(line)
        else:
            patterns.append(argument.rstrip("/"))
    return patterns


def run_one(test_id, data, binary, python, tmp_root, timeout, fingerprint):
    directory = test_dir(data, test_id)
    directory.mkdir(parents=True, exist_ok=True)
    # The tests make Unix sockets under their temporary directory, so it's
    # kept short.
    scratch = Path(tempfile.mkdtemp(prefix="c", dir=tmp_root))
    try:
        covdir = scratch / "go"
        covdir.mkdir()
        wrapper = scratch / "coflux"
        # A wrapper rather than the environment, because workers started by
        # the ECS and Lambda stand-ins get only the environment a task gives
        # them.
        wrapper.write_text(
            f"#!/bin/sh\nexport GOCOVERDIR={shlex.quote(str(covdir))}\n"
            f'exec {shlex.quote(str(binary))} "$@"\n'
        )
        wrapper.chmod(0o755)
        started = time.monotonic()
        result = subprocess.run(
            [
                python,
                "-m",
                "pytest",
                test_id,
                "-n0",
                "-q",
                "-p",
                "no:cacheprovider",
                f"--timeout={timeout}",
                f"--basetemp={scratch / 't'}",
            ],
            cwd=ROOT,
            env={**os.environ, "COFLUX_BIN": str(wrapper), "GOCOVERDIR": str(covdir)},
            capture_output=True,
            text=True,
            check=False,
        )
        seconds = time.monotonic() - started
        profile = scratch / "go.cov"
        subprocess.run(
            ["go", "tool", "covdata", "textfmt", f"-i={covdir}", f"-o={profile}"],
            cwd=CLI,
            capture_output=True,
            check=False,
        )
        blocks = read_profile(profile, _module()) if profile.exists() else {}
        (directory / "blocks.txt").write_text(
            "".join(f"{b} {n}\n" for b, n in sorted(blocks.items()))
        )
        if result.returncode != 0:
            (directory / "output.txt").write_text(result.stdout + result.stderr)
        elif (directory / "output.txt").exists():
            (directory / "output.txt").unlink()
        meta = {
            "id": test_id,
            "fingerprint": fingerprint,
            "exit": result.returncode,
            "seconds": round(seconds, 2),
        }
        (directory / "meta.json").write_text(json.dumps(meta) + "\n")
        return meta, len(blocks)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def collect(args):
    data = args.data
    data.mkdir(parents=True, exist_ok=True)
    binary = data / "coflux-cov"
    print("Building the CLI with coverage", flush=True)
    subprocess.run(
        ["go", "build", "-cover", "-coverpkg=./...", "-o", binary, "./cmd/coflux"],
        cwd=CLI,
        check=True,
    )
    if not args.no_unit:
        print("Running the CLI's own tests with coverage", flush=True)
        unit = subprocess.run(
            [
                "go",
                "test",
                "-coverpkg=./...",
                f"-coverprofile={data / 'unit.cov'}",
                "./...",
            ],
            cwd=CLI,
            capture_output=True,
            text=True,
            check=False,
        )
        if unit.returncode != 0:
            print(unit.stdout[-2000:] + unit.stderr[-2000:], file=sys.stderr)
            print(
                "warning: the CLI's own tests failed; their coverage may be partial",
                file=sys.stderr,
            )

    print("Collecting the end-to-end tests", flush=True)
    listing = subprocess.run(
        [
            args.python,
            "-m",
            "pytest",
            "tests",
            "--collect-only",
            "-q",
            "-p",
            "no:cacheprovider",
        ],
        cwd=ROOT,
        env={**os.environ, "COFLUX_BIN": str(binary)},
        capture_output=True,
        text=True,
        check=False,
    )
    ids = [line.strip() for line in listing.stdout.splitlines() if "::" in line]
    if not ids:
        print(listing.stdout[-3000:] + listing.stderr[-3000:], file=sys.stderr)
        print("No tests collected", file=sys.stderr)
        return 1
    (data / "ids.txt").write_text("".join(f"{i}\n" for i in ids))

    patterns = expand(args.tests)
    chosen = [i for i in ids if selected(i, patterns)] if patterns else ids
    cli_print = cli_fingerprint()
    file_prints = {}

    def fingerprint(test_id):
        file = test_id.split("::", 1)[0]
        if file not in file_prints:
            file_prints[file] = hashlib.sha256((ROOT / file).read_bytes()).hexdigest()
        return hashlib.sha256(f"{cli_print}:{file_prints[file]}".encode()).hexdigest()[
            :24
        ]

    todo = []
    for test_id in chosen:
        meta_path = test_dir(data, test_id) / "meta.json"
        if not args.force and meta_path.exists():
            meta = json.loads(meta_path.read_text())
            if meta["fingerprint"] == fingerprint(test_id) and (
                meta["exit"] == 0 or not args.retry_failed
            ):
                continue
        todo.append(test_id)
    print(
        f"{len(chosen)} tests selected, {len(chosen) - len(todo)} already kept, {len(todo)} to run, {args.jobs} at a time",
        flush=True,
    )

    tmp_root = args.tmp or tempfile.gettempdir()
    failed = []
    started = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = {
            pool.submit(
                run_one,
                i,
                data,
                binary.resolve(),
                args.python,
                tmp_root,
                args.timeout,
                fingerprint(i),
            ): i
            for i in todo
        }
        for done, future in enumerate(concurrent.futures.as_completed(futures), 1):
            test_id = futures[future]
            try:
                meta, reached = future.result()
            except Exception as error:  # noqa: BLE001 - one test's trouble shouldn't stop the rest
                print(f"[{done}/{len(todo)}] error  {test_id}: {error}", flush=True)
                failed.append(test_id)
                continue
            state = "ok    " if meta["exit"] == 0 else f"exit {meta['exit']}"
            if meta["exit"] != 0:
                failed.append(test_id)
            print(
                f"[{done}/{len(todo)}] {state} {meta['seconds']:6.1f}s {reached:5} blocks  {test_id}",
                flush=True,
            )
    print(f"Ran {len(todo)} tests in {time.monotonic() - started:.0f}s")
    if failed:
        print(
            f"{len(failed)} failed; their coverage is kept but may be partial (see output.txt in each test's directory):"
        )
        for test_id in failed:
            print(f"  {test_id}")
    return 0


class Data:
    """What `collect` kept, for the tests currently collected."""

    def __init__(self, data, unit_path):
        module = _module()
        ids_path = data / "ids.txt"
        if not ids_path.exists():
            raise SystemExit(f"Nothing collected in {data}; run `collect` first")
        self.ids = ids_path.read_text().split()
        self.tests = {}
        self.weights = {}
        self.missing = []
        self.failed = []
        for test_id in self.ids:
            directory = test_dir(data, test_id)
            if not (directory / "meta.json").exists():
                self.missing.append(test_id)
                continue
            meta = json.loads((directory / "meta.json").read_text())
            if meta["exit"] != 0:
                self.failed.append(test_id)
            blocks = set()
            for line in (directory / "blocks.txt").read_text().splitlines():
                block, n = line.rsplit(" ", 1)
                blocks.add(block)
                self.weights[block] = int(n)
            self.tests[test_id] = blocks
        unit_path = unit_path or data / "unit.cov"
        self.unit = set()
        if Path(unit_path).exists():
            self.unit = set(read_profile(unit_path, module))
            self.weights.update(read_all_blocks(unit_path, module))
        else:
            print(
                f"warning: no Go unit coverage at {unit_path}; counting no statement as reached by Go tests",
                file=sys.stderr,
            )
        self.union = set().union(*self.tests.values()) if self.tests else set()

    def w(self, blocks):
        return sum(self.weights.get(b, 0) for b in blocks)

    def warn(self):
        if self.missing:
            print(
                f"warning: {len(self.missing)} collected tests have no coverage kept yet; run `collect`",
                file=sys.stderr,
            )
        if self.failed:
            print(
                f"warning: {len(self.failed)} tests failed when collected, so what they reach may be understated",
                file=sys.stderr,
            )


def _functions(file):
    """(start line, name) of each function in a Go file of the CLI."""
    path = CLI / file
    if not path.exists():
        return []
    found = []
    pattern = re.compile(r"^func\s*(?:\(\s*\w*\s*(\*?\w+)[^)]*\)\s*)?(\w+)")
    for number, line in enumerate(path.read_text().splitlines(), 1):
        match = pattern.match(line)
        if match:
            receiver, name = match.groups()
            found.append((number, f"({receiver}).{name}" if receiver else name))
    return found


def _ranges(lines):
    out = []
    for line in sorted(lines):
        if out and line <= out[-1][1] + 1:
            out[-1][1] = max(out[-1][1], line)
        else:
            out.append([line, line])
    return ", ".join(f"{a}" if a == b else f"{a}-{b}" for a, b in out)


def describe(blocks, weights):
    """Blocks as lines of `file`, then `function  lines (statements)`."""
    by_file = collections.defaultdict(list)
    for block in blocks:
        file, _, span = block.partition(":")
        start, end = span.split(",")
        by_file[file].append(
            (int(start.split(".")[0]), int(end.split(".")[0]), weights.get(block, 0))
        )
    out = []
    for file in sorted(by_file):
        functions = _functions(file)
        groups = collections.defaultdict(lambda: [set(), 0])
        for start, end, n in by_file[file]:
            name = "(top level)"
            for line, function in functions:
                if line <= start:
                    name = function
                else:
                    break
            groups[name][0].update(range(start, end + 1))
            groups[name][1] += n
        total = sum(n for _, _, n in by_file[file])
        out.append(f"{file}  ({total} statements)")
        for name, (lines, n) in sorted(groups.items(), key=lambda kv: min(kv[1][0])):
            out.append(f"  {name:40} lines {_ranges(lines)}  ({n})")
    return out


def greedy(data, candidates, target):
    remaining, order = set(target), []
    while remaining:
        best = max(candidates, key=lambda i: (data.w(data.tests[i] & remaining), i))
        gain = data.tests[best] & remaining
        if not gain:
            break
        remaining -= gain
        order.append((best, data.w(gain)))
    return order


def query(args):
    data = Data(args.data, args.unit)
    data.warn()
    total = data.w(data.union)
    if args.drop is not None:
        patterns = expand(args.drop)
        if not patterns:
            raise SystemExit("--drop needs at least one test")
        dropped = [i for i in data.ids if selected(i, patterns)]
        unmatched = [p for p in patterns if not any(selected(i, [p]) for i in data.ids)]
        for pattern in unmatched:
            print(f"warning: no collected test matches {pattern}", file=sys.stderr)
        remaining = set().union(
            *(data.tests[i] for i in data.tests if i not in dropped)
        )
        reached = set().union(*(data.tests.get(i, set()) for i in dropped))
        lost = reached - remaining - data.unit
        print(
            f"Dropping {len(dropped)} tests, which reach {data.w(reached)} CLI statements."
        )
        print(
            f"Kept by remaining end-to-end tests or by Go tests: {data.w(reached - lost)}."
        )
        if not lost:
            print("No CLI statement would be lost.")
            return 0
        print(f"Lost: {data.w(lost)} statements that nothing else reaches.\n")
        print("\n".join(describe(lost, data.weights)))
        return 1

    if args.cover:
        order = greedy(data, list(data.tests), data.union)
        print(
            f"# {len(order)} of {len(data.tests)} tests reach all {total} CLI statements the suite reaches."
        )
        running = 0
        marks = {1, 5, 10, 20, 30, 50, 75, 100, len(order)}
        for n, (test_id, gain) in enumerate(order, 1):
            running += gain
            if n in marks:
                print(
                    f"#   first {n:3}: {running:5} statements ({100 * running / total:.1f}%)"
                )
        for test_id, gain in order:
            print(f"{test_id}  # +{gain}")
        return 0

    if args.files:
        by_file = collections.defaultdict(list)
        for test_id in data.tests:
            by_file[test_id.split("::", 1)[0]].append(test_id)
        rows = []
        for file, ids in by_file.items():
            mine = set().union(*(data.tests[i] for i in ids))
            others = set().union(*(data.tests[i] for i in data.tests if i not in ids))
            only = mine - others
            rows.append(
                (
                    file,
                    len(ids),
                    data.w(mine),
                    data.w(only),
                    data.w(only - data.unit),
                    len(greedy(data, ids, mine)),
                )
            )
        print(
            f"{'file':38} {'tests':>5} {'reaches':>8} {'only it':>8} {'not Go':>7} {'needed':>7}"
        )
        for row in sorted(rows, key=lambda r: (-r[4], -r[3], r[0])):
            print(f"{row[0]:38} {row[1]:5} {row[2]:8} {row[3]:8} {row[4]:7} {row[5]:7}")
        print(
            f"\n{len(data.tests)} tests reach {total} CLI statements; Go tests reach {data.w(data.unit)}, "
            f"{data.w(data.union & data.unit)} of them also reached end to end."
        )
        print(
            "only it: reached by no test in another file. not Go: of those, not reached by the Go tests either."
            " needed: tests in the file that keep all it reaches."
        )
        if args.verbose:
            for file, *_ in sorted(rows):
                ids = by_file[file]
                mine = set().union(*(data.tests[i] for i in ids))
                others = set().union(
                    *(data.tests[i] for i in data.tests if i not in ids)
                )
                only = mine - others - data.unit
                if only:
                    print(f"\n== {file}")
                    print("\n".join(describe(only, data.weights)))
        return 0
    raise SystemExit("query needs --drop, --cover or --files")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--data",
        type=Path,
        default=ROOT / "test-results" / "e2e-coverage",
        help="where results are kept (default: test-results/e2e-coverage/)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_collect = sub.add_parser(
        "collect", help="run each test alone and keep what it reaches"
    )
    p_collect.add_argument(
        "tests", nargs="*", help="ids, files or classes to run (default: all)"
    )
    p_collect.add_argument(
        "-j", "--jobs", type=int, default=10, help="tests at a time (default: 10)"
    )
    p_collect.add_argument(
        "--force", action="store_true", help="rerun tests already kept"
    )
    p_collect.add_argument(
        "--retry-failed", action="store_true", help="rerun tests that failed last time"
    )
    p_collect.add_argument(
        "--no-unit", action="store_true", help="don't rerun the CLI's own tests"
    )
    p_collect.add_argument(
        "--python", default=sys.executable, help="interpreter for the end-to-end tests"
    )
    p_collect.add_argument(
        "--timeout", default="60", help="per-test timeout in seconds (default: 60)"
    )
    p_collect.add_argument(
        "--tmp",
        help="where each test's short-lived temporary directory goes (default: the system's)",
    )

    p_query = sub.add_parser("query", help="answer from what was kept")
    group = p_query.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--drop",
        nargs="+",
        metavar="TEST",
        help="statements lost if these tests were deleted",
    )
    group.add_argument(
        "--cover",
        action="store_true",
        help="a greedy set of tests that keeps everything reached",
    )
    group.add_argument(
        "--files",
        action="store_true",
        help="what each test file reaches that others don't",
    )
    p_query.add_argument(
        "--unit",
        type=Path,
        help="Go unit coverage profile (default: the one `collect` kept)",
    )
    p_query.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="with --files, list each file's statements",
    )

    args = parser.parse_args()
    args.data = args.data.resolve()
    if args.command == "collect":
        return collect(args)
    return query(args)


if __name__ == "__main__":
    sys.exit(main())
