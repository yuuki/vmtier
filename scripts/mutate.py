#!/usr/bin/env python3
"""Mutation testing of the verification itself.

Each mutant in specs/mutants.json is a small, deliberate defect in the Go
code: a check left out, an order reversed, an error swallowed, a guard
removed. This script applies one mutant at a time with a Go build overlay
(the working tree is never changed), runs the suites, and requires that a
suite fails and names a property of specs/properties.json.

A mutant counts as detected only when a suite fails with a verification
report that names the property which the manifest expects of that suite. One
property for each suite: a failure for another reason is not accepted in its
place. A mutant that
does not compile, a test binary that panics, a timeout or any other failure
is an error of the mutation run, never a detection.

A mutant that every suite passes has survived: the script fails, because a
check that the suites are relied on for does not hold.

Every suite runs on every mutant, except a suite that the manifest marks
"when": "expected": it runs only on the mutants that expect a detection of
it. That is for a slow suite about one mechanism, which says nothing about
the mutants of the other mechanisms.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time

from shard import shard_slice

REPO = pathlib.Path(__file__).resolve().parent.parent
REPORT_RE = re.compile(r"=== VERIFICATION FAILURE \((.*?)\) ===\s*\n\s*property:\s+(\S+)")


class MutationError(Exception):
    pass


def load(path: pathlib.Path) -> dict:
    data = json.loads(path.read_text())
    ids = set()
    for mutant in data["mutants"]:
        if mutant["id"] in ids:
            raise MutationError(f"mutant {mutant['id']} is listed twice")
        ids.add(mutant["id"])
        if not mutant.get("expect"):
            raise MutationError(f"mutant {mutant['id']} expects no detection")
        for suite in mutant["expect"]:
            if suite not in data["suites"]:
                raise MutationError(f"mutant {mutant['id']} names the unknown suite {suite}")
    for name, suite in data["suites"].items():
        if suite.get("when", "always") not in ("always", "expected"):
            raise MutationError(f"suite {name}: \"when\" is neither always nor expected")
        # A suite that no mutant expects would never run.
        if suite.get("when") == "expected" and not any(name in m["expect"] for m in data["mutants"]):
            raise MutationError(f"suite {name} runs only on the mutants that expect it, and none does")
    return data


def mutate(source: str, mutant: dict) -> str:
    """Apply the edits of a mutant; each text must occur exactly once."""
    for edit in mutant["edits"]:
        count = source.count(edit["find"])
        if count != 1:
            raise MutationError(f"mutant {mutant['id']}: the text to replace occurs {count} times in "
                                f"{mutant['file']}, want 1: {edit['find'][:80]!r}")
        source = source.replace(edit["find"], edit["replace"])
    return source


def classify(returncode: int | None, output: str, expected: str | None) -> tuple[str, str]:
    """Say how a suite ended on a mutant: (verdict, property or reason).

    Verdicts: "detected" (a verification report names an expected property),
    "survived" (the suite passed), "unexpected" (the reports name only other
    properties) and "invalid" (anything else: no evidence either way).
    """
    if returncode is None:
        return "invalid", "timeout"
    if "[build failed]" in output or "[setup failed]" in output:
        return "invalid", "the mutant does not compile"
    if re.search(r"^panic: ", output, re.M) or "test timed out" in output:
        return "invalid", "the test binary panicked or timed out"
    if returncode == 0:
        return "survived", ""
    reports = REPORT_RE.findall(output)
    if not reports:
        return "invalid", "the suite failed without a verification report"
    # The first report of the run decides: a suite must fail for the property
    # that the manifest names, not for any difference.
    named = sorted({prop for _, prop in reports})
    if expected in named:
        return "detected", expected
    return "unexpected", ", ".join(named)


def go_test(suite: dict, overlay: pathlib.Path | None, go: str, timeout: float) -> tuple[int | None, str]:
    cmd = [go, "test", "-mod=vendor", "-count=1", "-run", suite["run"]]
    if overlay is not None:
        cmd += ["-overlay", str(overlay)]
    cmd.append(suite["package"])
    env = dict(os.environ, **suite.get("env", {}))
    # A kept trace of an earlier failure must not decide a mutation run.
    for name in ("VMTIER_MBT_TRACES", "VMTIER_DST_SEED", "VMTIER_VERIFY_ARTIFACTS", "VMTIER_DST_TRACES"):
        env.pop(name, None)
    env.update(suite.get("env", {}))
    # Go resolves overlay paths against $PWD; a checkout reached through a
    # symbolic link must not make the overlay miss its file.
    env["PWD"] = str(REPO)
    try:
        proc = subprocess.run(cmd, cwd=REPO, env=env, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as err:
        return None, (err.stdout or b"").decode(errors="replace") if isinstance(err.stdout, bytes) else (err.stdout or "")
    return proc.returncode, proc.stdout + proc.stderr


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--manifest", type=pathlib.Path, default=REPO / "specs" / "mutants.json")
    parser.add_argument("--only", action="append", help="run only this mutant (repeatable)")
    parser.add_argument("--go", default=os.environ.get("GO", "go"))
    parser.add_argument("--timeout", type=float, default=600, help="seconds allowed for one suite")
    parser.add_argument("--report", type=pathlib.Path, help="write the results as JSON")
    parser.add_argument("--jobs", type=int, default=1, help="mutants to run at the same time")
    parser.add_argument("--shard", type=shard_slice, default=slice(None), metavar="I/N",
                        help="run shard I of N of the selected mutants (one-based, round-robin)")
    args = parser.parse_args(argv)
    try:
        data = load(args.manifest)
        mutants = [m for m in data["mutants"] if not args.only or m["id"] in args.only]
        mutants = mutants[args.shard]
        if not mutants:
            raise MutationError("no mutant matches")
        results = []
        failed = False
        for name, suite in data["suites"].items():
            start = time.monotonic()
            code, output = go_test(suite, None, args.go, args.timeout)
            if code != 0:
                print(output, file=sys.stderr)
                raise MutationError(f"suite {name} fails on the unchanged code; mutation results would mean nothing")
            print(f"ok   baseline {name}: passes on the unchanged code, {time.monotonic() - start:.1f}s", flush=True)
        with tempfile.TemporaryDirectory() as tmp:
            def run_mutant(mutant: dict) -> tuple[dict, list[str], list[str], bool]:
                """Run the suites on one mutant; return its row, the lines to
                print, the output of invalid runs, and whether it failed."""
                original = REPO / mutant["file"]
                mutated = pathlib.Path(tmp) / (mutant["id"] + ".go")
                mutated.write_text(mutate(original.read_text(), mutant))
                overlay = pathlib.Path(tmp) / (mutant["id"] + ".overlay.json")
                overlay.write_text(json.dumps({"Replace": {str(original): str(mutated)}}))
                row = {"id": mutant["id"], "class": mutant["class"], "model": mutant.get("model"), "suites": {}}
                lines, invalid, bad, detected = [], [], False, False
                for name, suite in data["suites"].items():
                    expected = mutant["expect"].get(name)
                    if expected is None and suite.get("when") == "expected":
                        row["suites"][name] = {"verdict": "not run", "detail": "", "required": False, "seconds": 0}
                        lines.append(f"     {mutant['id']} / {name}: not run (the suite runs only where a detection is expected of it)")
                        continue
                    start = time.monotonic()
                    code, output = go_test(suite, overlay, args.go, args.timeout)
                    verdict, detail = classify(code, output, expected)
                    row["suites"][name] = {"verdict": verdict, "detail": detail, "required": expected is not None,
                                           "seconds": round(time.monotonic() - start, 1)}
                    # A suite of which nothing is required may pass or fail.
                    ok = verdict == "detected" or (expected is None and verdict in ("survived", "unexpected"))
                    detected = detected or verdict == "detected"
                    bad = bad or not ok
                    label = {"detected": f"detected, names {detail}", "survived": "survived" + ("" if expected else " (not required of this suite)"),
                             "unexpected": (f"fails and names {detail} (not required of this suite)" if expected is None
                                            else f"failed, but names {detail}; expected {expected}"),
                             "invalid": f"INVALID: {detail}"}[verdict]
                    lines.append(f"{'ok  ' if ok else 'FAIL'} {mutant['id']} / {name}: {label}, {row['suites'][name]['seconds']}s")
                    if verdict == "invalid":
                        invalid.append(output[-3000:])
                if not detected:
                    bad = True
                    lines.append(f"FAIL {mutant['id']}: no suite detected it")
                return row, lines, invalid, bad

            # Mutants are independent builds and test runs; their results
            # are printed in the order of the manifest.
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
                for row, lines, invalid, bad in pool.map(run_mutant, mutants):
                    print("\n".join(lines), flush=True)
                    for output in invalid:
                        print(output, file=sys.stderr)
                    failed = failed or bad
                    results.append(row)
        if args.report:
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(json.dumps({"mutants": results}, indent=1) + "\n")
        # A mutant counts when every suite that the manifest requires of it
        # named its property.
        killed = sum(1 for r in results if all(s["verdict"] == "detected" for s in r["suites"].values() if s["required"])
                     and any(s["verdict"] == "detected" for s in r["suites"].values()))
        print(f"{killed} of {len(results)} mutants detected through the property that the manifest names, in every suite that it requires")
        return 1 if failed else 0
    except MutationError as err:
        print(err, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
