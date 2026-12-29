#!/usr/bin/env python3
"""Select the CI jobs whose result a change can alter.

The model checks of spec/ and specs/ read only the models, their runners
and the pinned tools: a change to other files gives the same result again.
The mutants read only the Go code, its tests and their own manifest. This
script names the jobs that the changed files of a push or a pull request
can affect (docs/adr/0032-ci-jobs-by-changed-inputs.md). Every other event,
and a change set that cannot be determined, selects every job. A push of a
tag is the exception: it selects no model check, so that a release does not
wait for one (docs/adr/0036-no-model-checks-on-release-tags.md). A job that
is not selected is skipped, and a skipped job counts as passed.

Output, one `name=value` line each (the format of $GITHUB_OUTPUT):

    tla       true or false
    veil      true or false
    mutation  true or false
    quint     the JSON matrix of the quint job ({"include": [...]})
    quint_run true or false: whether that matrix has an entry

Only the Python standard library and git are needed.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import subprocess
import sys

REPO = pathlib.Path(__file__).resolve().parent.parent

# Every Quint model and the number of runners that share its checks. This is
# the matrix of the quint job; scripts/test_ci_changes.py compares it with
# specs/checks.json.
QUINT_SHARDS = {
    "admission.qnt": 1,
    "groups.qnt": 1,
    "readahead.qnt": 1,
    "s3budget.qnt": 2,
    "sharedread.qnt": 1,
    "workers.qnt": 1,
    "lifecycle.qnt": 4,
    "coldread.qnt": 3,
}

# A change to one of these can alter any job.
EVERYTHING = (".github/workflows/ci.yml", "Makefile", "scripts/ci_changes.py")

# The runner of the Quint checks, what it imports, and the pinned Quint.
QUINT_ALL = (
    "specs/checks.json",
    "specs/package.json",
    "specs/package-lock.json",
    "scripts/quint.py",
    "scripts/shard.py",
    "scripts/spectrace.py",
)
# The kept traces that scripts/quint.py replays for the witnesses of a model.
QUINT_KEPT_TRACES = {"internal/archive/testdata/lifecycle/": "lifecycle.qnt"}


def docs_only(path: str) -> bool:
    return path.startswith("docs/") or path.endswith(".md")


def mutation_unaffected(path: str) -> bool:
    """Files that neither the mutants nor the suites that must detect them read."""
    return (
        docs_only(path)
        or path.startswith("spec/")
        or (path.startswith("specs/") and path.endswith(".qnt"))
        or path == "specs/checks.json"
    )


def quint_matrix(specs) -> dict:
    include = []
    for spec, count in QUINT_SHARDS.items():
        if spec not in specs:
            continue
        if count == 1:
            include.append({"spec": spec})
        else:
            include.extend({"spec": spec, "shard": f"{i}/{count}"} for i in range(1, count + 1))
    return {"include": include}


def select(changed) -> dict:
    """The jobs for a list of changed paths; None selects every job."""
    if changed is None or any(p in EVERYTHING for p in changed):
        return {"tla": True, "veil": True, "mutation": True, "quint": quint_matrix(QUINT_SHARDS)}
    specs = set()
    for path in changed:
        if path in QUINT_ALL:
            specs.update(QUINT_SHARDS)
        elif path.startswith("specs/") and path.endswith(".qnt"):
            # A model that is not in the matrix yet must not pass unchecked.
            specs.update([path.removeprefix("specs/")] if path.removeprefix("specs/") in QUINT_SHARDS else QUINT_SHARDS)
        for prefix, spec in QUINT_KEPT_TRACES.items():
            if path.startswith(prefix):
                specs.add(spec)
    return {
        # scripts/tlc.py checks the module with every configuration next to it.
        "tla": any(
            p == "scripts/tlc.py" or (p.startswith("spec/") and p.count("/") == 1 and p.endswith((".tla", ".cfg")))
            for p in changed
        ),
        "veil": any(p.startswith("spec/veil/") for p in changed),
        "mutation": any(not mutation_unaffected(p) for p in changed),
        "quint": quint_matrix(specs),
    }


def select_for_tag() -> dict:
    """The jobs for a push of a tag: every job but the model checks."""
    return {**select(None), "tla": False, "veil": False, "quint": quint_matrix(())}


def changed_files(event: str, before: str, sha: str):
    """The paths that the event changes, or None when they cannot be determined."""
    if event == "pull_request":
        # The checkout is the merge commit; its first parent is the base.
        revisions = ["HEAD^1", "HEAD"]
    elif event == "push" and before and set(before) != {"0"} and sha:
        revisions = [before, sha]
    else:
        return None
    proc = subprocess.run(
        ["git", "diff", "--name-only", "--no-renames", "-z", *revisions],
        cwd=REPO, capture_output=True, text=True, check=False,
    )
    if proc.returncode != 0:
        print(f"git diff failed, selecting every job: {proc.stderr.strip()}", file=sys.stderr)
        return None
    return [p for p in proc.stdout.split("\0") if p]


def render(selection: dict) -> str:
    lines = [f"{name}={'true' if selection[name] else 'false'}" for name in ("tla", "veil", "mutation")]
    lines.append("quint=" + json.dumps(selection["quint"], separators=(",", ":")))
    lines.append(f"quint_run={'true' if selection['quint']['include'] else 'false'}")
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--event", default=os.environ.get("GITHUB_EVENT_NAME", ""))
    parser.add_argument("--before", default="", help="the commit before a push")
    parser.add_argument("--sha", default=os.environ.get("GITHUB_SHA", ""))
    parser.add_argument("--output", type=pathlib.Path, help="append the result to this file (default: standard output)")
    parser.add_argument("--ref", default=os.environ.get("GITHUB_REF", ""))
    args = parser.parse_args()
    tag = args.event == "push" and args.ref.startswith("refs/tags/")
    changed = changed_files(args.event, args.before, args.sha)
    if tag:
        print("push of a tag: every job but the model checks is selected", file=sys.stderr)
    elif changed is None:
        print("every job is selected", file=sys.stderr)
    else:
        print("changed files:\n" + "\n".join(f"  {p}" for p in changed), file=sys.stderr)
    text = render(select_for_tag() if tag else select(changed))
    sys.stderr.write(text)
    if args.output:
        with args.output.open("a") as f:
            f.write(text)
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
