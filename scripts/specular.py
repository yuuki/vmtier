#!/usr/bin/env python3
"""Run Specular on vmtier with the existing TLA+ model (docs/specular.md).

Specular (https://github.com/specular-org/Specular) finds bugs in system
code with coding agents that write or adopt a TLA+ model, model-check it,
validate recorded runs of the code against it, and reproduce violations in
the code. vmtier has a model already, so every run here is a "bring your own
model" (BYOM) run on spec/VmtierPublication.tla.

Commands that use no AI and cost nothing (the Makefile's `test-specular`
and `specular-*` targets without AI in their comment):

    doctor     report what is installed and what a run would need
    install    install the pinned Specular release into a virtual environment
    model      model-check the derived modules of spec/specular with TLC
    convert    recorded runs of the code -> Specular's event lines (NDJSON)
    check      recorded runs of the code against the TLA+ model, with TLC
    controls   the same check on kept runs with a defect written into them
    mutants    the same check on runs of deliberately broken code
    byom       write the directory that a Specular run takes as --byom
    audit      compare model files of a Specular run with the canonical
               ones: every difference, and whether a check became weaker
    results    show the reports of the last Specular run and audit its model

Commands that start coding agents. They need an agent login, can take hours
and are billed by the agent's provider, so each refuses to start unless
--ai is given (the Makefile passes it for SPECULAR_AI=1 only):

    run        one BYOM run
    baseline   initialize a persistent baseline (specular run --ci-init)
    diff       check the changes since the baseline (specular run --incremental)

Only the Python standard library is needed by this script.
"""

from __future__ import annotations

import argparse
import difflib
import hashlib
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import venv

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import specular_trace  # noqa: E402
import tlc as tlc_runner  # noqa: E402  (scripts/tlc.py)

REPO = pathlib.Path(__file__).resolve().parent.parent
SPEC = REPO / "spec"
DERIVED = SPEC / "specular"
CANONICAL_MODULE = "VmtierPublication.tla"
# name | GitHub repository | language | the protocol or design that the model is of
TARGET = "vmtier|yuuki/vmtier|Go|archive publication with a lease, an object ledger and garbage collection"
AI_COMMANDS = ("run", "baseline", "diff")


class SpecularError(Exception):
    pass


def sha256_of(path: pathlib.Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def git(*args: str) -> str:
    return subprocess.run(["git", "-C", str(REPO), *args], capture_output=True, text=True, check=True).stdout.strip()


# ---------------------------------------------------------------------------
# Dependencies and installation


def version_of(cmd: list[str], pattern: str) -> str | None:
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        return None
    match = re.search(pattern, proc.stdout + proc.stderr)
    return match.group(1) if match else None


def specular_bin(args) -> pathlib.Path:
    return pathlib.Path(args.home) / "venv" / "bin" / "specular"


def doctor(args) -> int:
    """Report the tools of each kind of command. Nothing is installed or
    changed, no network is used and no agent is contacted."""
    java = version_of([args.java, "-version"], r'version "(\d+)')
    installed = version_of([str(specular_bin(args)), "--version"], r"(\d+\.\d+\.\d+)")
    rows = [
        # (needed by, tool, found, requirement met)
        ("trace validation, model checking", "python3", sys.version.split()[0], sys.version_info >= (3, 10)),
        ("trace validation, model checking", "java (11 or later)", java, java is not None and int(java) >= 11),
        ("recording runs", "go", version_of(["go", "version"], r"go(\d+\.\d+(?:\.\d+)?)"), None),
        ("Specular", f"specular-cli {args.version}", installed, installed == args.version),
        ("Specular", "java (21 or later)", java, java is not None and int(java) >= 21),
        ("Specular", "mvn", version_of(["mvn", "-version"], r"Apache Maven (\S+)"), None),
        ("Specular", "gh", version_of(["gh", "--version"], r"gh version (\S+)"), None),
        ("Specular (AI)", "claude", version_of(["claude", "--version"], r"(\d+\.\d+\.\d+)"), None),
    ]
    missing_free = False
    for needed, tool, found, ok in rows:
        ok = found is not None if ok is None else ok
        print(f"{'ok     ' if ok else 'MISSING'} {tool:28} {found or '-':12} for {needed}")
        missing_free = missing_free or (not ok and not needed.startswith("Specular"))
    print(f"\nInstallation and work files: {args.home}\nSpecular runs and baseline: {args.state}")
    print("The agent login is not checked: `claude` must be logged in before an AI run.")
    return 1 if missing_free else 0


def install(args) -> int:
    """Install the pinned release from PyPI, checked by its SHA-256 digest."""
    home = pathlib.Path(args.home)
    env_dir = home / "venv"
    if not (env_dir / "bin" / "pip").exists():
        venv.EnvBuilder(with_pip=True, clear=True).create(env_dir)
    requirements = home / "requirements.txt"
    requirements.write_text(f"specular-cli=={args.version} --hash=sha256:{args.sha256}\n")
    subprocess.run([str(env_dir / "bin" / "pip"), "install", "--quiet", "--disable-pip-version-check",
                    "--require-hashes", "--no-deps", "-r", str(requirements)], check=True)
    got = version_of([str(specular_bin(args)), "--version"], r"(\d+\.\d+\.\d+)")
    if got != args.version:
        raise SpecularError(f"installed specular-cli {got}, want {args.version}")
    print(f"specular-cli {got} in {env_dir}")
    if args.tools:
        # Downloads Specular's TLA+ jars and builds its analyzers (GitHub,
        # PyPI, Maven Central). It changes no agent profile and asks nothing.
        return subprocess.run([str(specular_bin(args)), "setup", "--tools-only"], env=specular_env(args)).returncode
    print("next: `make specular-install SPECULAR_TOOLS=1` prepares Specular's own tools (needs Maven and network)")
    return 0


def specular_env(args) -> dict:
    env = dict(os.environ)
    # Specular refuses run storage inside the source tree.
    env["SPECULAR_HOME"] = str(pathlib.Path(args.state).resolve() / "home")
    return env


# ---------------------------------------------------------------------------
# Model checking of the derived modules


def model(args) -> int:
    """TLC over spec/specular/VmtierPublicationImpl.tla: every configuration
    must end as its first line states, as `make test-tla` does for spec/."""
    work = pathlib.Path(args.home) / "model"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    shutil.copyfile(SPEC / CANONICAL_MODULE, work / CANONICAL_MODULE)
    for path in sorted(DERIVED.glob("VmtierPublicationImpl*")):
        shutil.copyfile(path, work / path.name)
    argv = ["--java", args.java, "--jar", args.jar, "--version", args.tla_version, "--sha256", args.tla_sha256]
    if args.only:
        argv += ["--only", args.only]
    return tlc_runner.main(argv + [str(work / "VmtierPublicationImpl.tla")])


# ---------------------------------------------------------------------------
# Recorded runs


def trace_files(paths: list[str]) -> list[pathlib.Path]:
    out = []
    for raw in paths:
        path = pathlib.Path(raw)
        if path.is_dir():
            out += sorted(p for p in path.iterdir() if p.suffix in (".json", ".ndjson") and not p.name.startswith("."))
        else:
            out.append(path)
    if not out:
        raise SpecularError("no trace file")
    return out


def convert(args) -> int:
    out = pathlib.Path(args.out)
    for path in trace_files(args.traces):
        try:
            projected = specular_trace.load(path)
        except specular_trace.TraceError as err:
            print(f"skip {path.name}: {err}")
            continue
        specular_trace.write_ndjson(out / (path.stem + ".ndjson"), projected)
        print(f"{path.name}: {len(projected['events'])} events, {len(projected['config']['attempts'])} attempts")
    return 0


def check(args) -> int:
    """Check each run with TLC. --expect rejected is for negative controls:
    then a run that the model accepts fails the command."""
    jar = pathlib.Path(args.jar).resolve()
    tlc_runner.ensure_jar(jar, args.tla_version, args.tla_sha256)
    work = pathlib.Path(args.home) / "trace"
    report, failed = [], []
    for path in trace_files(args.traces):
        try:
            projected = specular_trace.load(path)
        except specular_trace.TraceError as err:
            report.append({"trace": path.name, "outcome": "unprojected", "detail": str(err)})
            print(f"FAIL {path.name}: no projection onto the model: {err}", flush=True)
            failed.append(path.name)
            continue
        result = specular_trace.check(projected, work / path.stem, args.java, jar, args.workers, args.heap)
        result["trace"] = path.name
        report.append(result)
        outcome = result["outcome"]
        ok = outcome == "accepted" if args.expect == "accepted" else outcome in ("rejected", "violation")
        line = f"{'ok  ' if ok else 'FAIL'} {path.name}: {outcome}"
        if outcome == "accepted":
            line += f" by the {result['model']} model"
        elif outcome == "rejected":
            line += f" at call {result['step']} ({result['event']})"
        elif outcome == "violation":
            line += f" of {result['detail']}"
        print(f"{line}, {result['steps']} calls, {result['observations']} observations, "
              f"{result['states']} states, {result['seconds']}s", flush=True)
        if not ok:
            failed.append(path.name)
            if outcome == "rejected":
                print(f"     before: {json.dumps(result['before'], sort_keys=True)}\n"
                      f"     after:  {json.dumps(result['after'], sort_keys=True)}", file=sys.stderr)
            elif outcome == "error":
                print(result["detail"], file=sys.stderr)
    if args.report:
        pathlib.Path(args.report).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(args.report).write_text(json.dumps(report, indent=1, sort_keys=True) + "\n")
    if failed:
        print(f"expected {args.expect}: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


def controls(args) -> int:
    """Negative controls of the trace validation: write each defect of
    specular_trace.TAMPERS into the observations of kept runs, and require
    that the model has no behavior for the result. A defect that no kept
    run has a place for fails the command too."""
    jar = pathlib.Path(args.jar).resolve()
    tlc_runner.ensure_jar(jar, args.tla_version, args.tla_sha256)
    work = pathlib.Path(args.home) / "controls"
    runs = []
    for path in trace_files(args.traces):
        try:
            runs.append((path, specular_trace.load(path)))
        except specular_trace.TraceError:
            continue
    failed = []
    for name in specular_trace.TAMPERS:
        used = 0
        for path, projected in runs:
            changed = specular_trace.tampered(projected, name)
            if changed is None:
                continue
            used += 1
            result = specular_trace.check(changed, work / f"{name}-{path.stem}", args.java, jar, args.workers, args.heap)
            ok = result["outcome"] in ("rejected", "violation")
            where = f"at call {result['step']} ({result['event']})" if result["outcome"] == "rejected" else result["detail"]
            print(f"{'ok  ' if ok else 'FAIL'} {name} in {path.name}: {result['outcome']} {where}", flush=True)
            if not ok:
                failed.append(f"{name} in {path.name}")
            if used == args.runs:
                break
        if used == 0:
            print(f"FAIL {name}: no kept run has a place for it")
            failed.append(name)
    if failed:
        print(f"a defect was accepted: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


# ---------------------------------------------------------------------------
# Deliberate defects of the Go code


def mutants(args) -> int:
    """Run each deliberate defect of specs/mutants.json under one simulation
    suite, and check the run that the suite kept as its failure against the
    TLA+ model. This measures the trace validation itself: a defect whose
    failing run the model still accepts is one that this check cannot see.

    spec/specular/mutants.json states the expected verdict of every mutant;
    a different verdict fails the command, so the detection is not lost
    without notice. --write records the verdicts of this run instead."""
    import mutate  # scripts/mutate.py
    import tempfile
    data = mutate.load(REPO / "specs" / "mutants.json")
    expected_path = DERIVED / "mutants.json"
    expected = json.loads(expected_path.read_text())["verdicts"] if expected_path.exists() else {}
    jar = pathlib.Path(args.jar).resolve()
    tlc_runner.ensure_jar(jar, args.tla_version, args.tla_sha256)
    selected = [m for m in data["mutants"] if not args.only or m["id"] in args.only]
    selected = selected[mutate.shard_slice(args.shard)] if args.shard else selected
    verdicts, failed = {}, []
    with tempfile.TemporaryDirectory() as tmp:
        for mutant in selected:
            original = REPO / mutant["file"]
            mutated = pathlib.Path(tmp) / (mutant["id"] + ".go")
            mutated.write_text(mutate.mutate(original.read_text(), mutant))
            overlay = pathlib.Path(tmp) / (mutant["id"] + ".overlay.json")
            overlay.write_text(json.dumps({"Replace": {str(original): str(mutated)}}))
            # The suite that the manifest expects to detect the mutant, the
            # simulations before the replay of kept traces.
            name = next((n for n in ("pg", "s3", "dst", "mbt") if n in mutant["expect"]), "dst")
            suite = data["suites"][name]
            kept = pathlib.Path(args.home) / "mutants" / mutant["id"]
            shutil.rmtree(kept, ignore_errors=True)
            kept.mkdir(parents=True)
            env = dict(os.environ, **suite.get("env", {}), PWD=str(REPO), VMTIER_VERIFY_ARTIFACTS=str(kept))
            for variable in ("VMTIER_MBT_TRACES", "VMTIER_DST_SEED", "VMTIER_DST_TRACES"):
                env.pop(variable, None)
            proc = subprocess.run([args.go, "test", "-mod=vendor", "-count=1", "-run", suite["run"], "-overlay",
                                   str(overlay), suite["package"]], cwd=REPO, env=env, capture_output=True, text=True)
            traces = sorted(kept.glob("*.json"))
            row = {"suite": name, "suite_failed": proc.returncode != 0, "traces": len(traces)}
            if not traces:
                row["verdict"] = "no run kept"
            else:
                outcomes = []
                for path in traces[: args.traces]:
                    try:
                        result = specular_trace.check(specular_trace.load(path), kept / "tlc" / path.stem, args.java, jar,
                                                      args.workers, args.heap)
                    except specular_trace.TraceError as err:
                        result = {"outcome": "unprojected", "detail": str(err)}
                    outcomes.append(result)
                # Detected when the model has no behavior for a kept run.
                best = next((r for r in outcomes if r["outcome"] in ("rejected", "violation", "unprojected")), outcomes[0])
                row["verdict"] = best["outcome"]
                row["detail"] = best.get("event") or best.get("detail") or best.get("model", "")
            verdicts[mutant["id"]] = row
            want = expected.get(mutant["id"], {}).get("verdict")
            ok = args.write or want == row["verdict"]
            print(f"{'ok  ' if ok else 'FAIL'} {mutant['id']} / {name}: {row['verdict']}"
                  f"{' (' + str(row.get('detail')) + ')' if row.get('detail') else ''}"
                  f"{'' if ok else ', expected ' + str(want)}", flush=True)
            if not ok:
                failed.append(mutant["id"])
    if args.write:
        merged = {**expected, **verdicts}
        expected_path.write_text(json.dumps({
            "description": "The verdict of the TLA+ trace validation (scripts/specular.py mutants) on the run that a "
                           "simulation suite keeps as its failure, for every deliberate defect of specs/mutants.json. "
                           "'rejected' and 'violation': the search rejects the run or finds a broken property. "
                           "'accepted': the failing run is a behavior of the TLA+ model, so this check cannot see the "
                           "defect; the suite that kept the run detects it. "
                           "'no run kept': the simulation passes, because its windows have one series and are "
                           "never split, and it has no shards and one worker; the suites 'groups', 'shards', "
                           "'names' and 'workers' detect the defect. See docs/specular.md.",
            "verdicts": {k: {f: v for f, v in row.items() if f in ("suite", "verdict", "detail")}
                         for k, row in sorted(merged.items())}}, indent=1) + "\n")
    if args.report:
        pathlib.Path(args.report).write_text(json.dumps(verdicts, indent=1, sort_keys=True) + "\n")
    if failed:
        print(f"verdict differs from spec/specular/mutants.json: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


# ---------------------------------------------------------------------------
# The BYOM directory


TRACES_README = """# Recorded runs of the Go code

Each `.ndjson` file is one run of the real `Archiver`, `Collector`,
`Compactor` and `Backfiller` of `internal/archive` on a real SQLite or
PostgreSQL catalog, under faults that a simulation test injects
(`internal/simtest`, `docs/verification.md`). `scripts/specular.py convert`
wrote it from the trace that the test recorded.

Line 1 has `"tag": "config"`: the source test, its seed, whether the run has
the archiver lease, and for every attempt the key of the model, the archiver
of the model whose process recorded it (`starter`) and whether a compactor
or a backfiller did (`replaces`).

Every other line has `"tag": "trace"`. `event.name` is the call of the code
(the step names of `specs/lifecycle.qnt`: `archRecord`, `archPublish`,
`gcClaim`, `leaseAcquire`, ...), `event.outcome` what the test granted it
(`ok`, `fail`, `lost`, `torn`, `partial`), `event.nid` the archiver of the
model, and `event.state` the variables of `VmtierPublication` after the call:

| Field | Variable of the model |
| --- | --- |
| `gen`, `cov`, `start` | `gen`, `coverage`, `origin` of the one stream |
| `windows` | `windows` as `[idx, end, key]` |
| `ledger`, `upload`, `mpu` | `ledger`, `ledgerUpload`, `mpu`, by key |
| `obj` | `objects` by key: `absent`, `good`, `corrupt`, or `present` for a claimed key |
| `owner`, `token`, `live`, `held` | the lease row and the tokens held (runs with the lease) |
| `active` | the key of the attempt that each archiver has in progress (`stage`) |
| `gcdel` | attempts whose remaining ledger rows are all in the pending forget call |

`ts` is the number of the call, not a time: the simulation has a virtual
clock, and the order of the lines is the order in which the calls took
effect. An attempt of the code has two objects and two ledger records (index
and payload); the model has one. The index object stands for the pair.
"""

HARNESS_README = """# The existing harness

No instrumentation of production code is needed: the tests wrap the catalog
and the object store (`internal/simtest`), grant every call an outcome, and
record the trace. Run from the root of the source checkout.

Record runs (Go, and a PostgreSQL server for the runs with the lease, which
`scripts/with_postgres.py` starts when `VMTIER_TEST_POSTGRES_DSN` is unset):

    make specular-traces SPECULAR_SEEDS=3

Check recorded runs against `spec/VmtierPublication.tla` with TLC, without
an agent (Java 11 or later):

    make test-specular
    python3 scripts/specular.py check <trace.json or .ndjson> ...

Model-check the canonical model and the derived module:

    make test-tla
    make specular-model

One seed of the simulation, for a reproduction:

    VMTIER_DST_SEED=<n> go test -mod=vendor -count=1 -run 'TestLifecycleSimulation$' ./internal/archive

A kept trace replayed against the code (model to code):

    go test -mod=vendor -count=1 -run '^TestLifecycleTraces$' ./internal/archive

A deliberate defect of the Go code (`registry/mutants.json`) under a suite:

    python3 scripts/mutate.py --only <mutant id>
"""


def byom(args) -> int:
    """Write the BYOM directory: copies of the canonical model and of the
    derived modules, recorded runs, and a manifest with every digest."""
    out = pathlib.Path(args.out)
    if out.exists():
        shutil.rmtree(out)
    files: list[tuple[pathlib.Path, pathlib.Path]] = []
    for path in sorted(SPEC.glob("VmtierPublication*")):
        files.append((path, out / "spec" / path.name))
    files.append((SPEC / "README.md", out / "spec" / "README.md"))
    for path in sorted(DERIVED.glob("VmtierPublication*")):
        files.append((path, out / "spec" / path.name))
    files.append((DERIVED / "README.md", out / "spec" / "DERIVED.md"))
    for name in ("properties.json", "mutants.json"):
        files.append((REPO / "specs" / name, out / "registry" / name))
    manifest = {"commit": git("rev-parse", "HEAD"), "dirty": bool(git("status", "--porcelain", "--", "spec", "specs")),
                "files": {}}
    for source, target in files:
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        manifest["files"][str(target.relative_to(out))] = {
            "source": str(source.relative_to(REPO)), "sha256": sha256_of(source),
            "role": "canonical" if source.parent == SPEC and source.suffix in (".tla", ".cfg") else "derived"
            if source.parent == DERIVED else "reference"}
    (out / "traces").mkdir(parents=True)
    (out / "traces" / "README.md").write_text(TRACES_README)
    for path in trace_files(args.traces) if args.traces else []:
        try:
            projected = specular_trace.load(path)
        except specular_trace.TraceError as err:
            print(f"skip {path.name}: {err}")
            continue
        specular_trace.write_ndjson(out / "traces" / (path.stem + ".ndjson"), projected)
        manifest["files"][f"traces/{path.stem}.ndjson"] = {
            "source": projected["config"]["source"], "seed": projected["config"]["seed"],
            "sha256": sha256_of(out / "traces" / (path.stem + ".ndjson")), "role": "trace"}
    (out / "harness").mkdir()
    (out / "harness" / "README.md").write_text(HARNESS_README)
    (out / "MANIFEST.json").write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n")
    roles = [f["role"] for f in manifest["files"].values()]
    print(f"{out}: {roles.count('canonical')} canonical files, {roles.count('derived')} derived, "
          f"{roles.count('trace')} recorded runs, commit {manifest['commit'][:12]}")
    return 0


# ---------------------------------------------------------------------------
# Auditing the model files of a run


EXPECT_RE = re.compile(r"^\\\*\s*expect:.*$", re.M)
DEFINITION_RE = re.compile(r"^(\w+)(?:\([^)]*\))?\s*==", re.M)


def config_checks(text: str) -> dict[str, set[str]]:
    """The names under INVARIANTS and PROPERTIES of a TLC configuration."""
    out: dict[str, set[str]] = {"INVARIANTS": set(), "PROPERTIES": set()}
    section = None
    for line in text.splitlines():
        words = line.split("\\*")[0].split()
        if not words:
            continue
        if words[0].isupper() and not line.startswith((" ", "\t")):
            section = {"INVARIANT": "INVARIANTS", "PROPERTY": "PROPERTIES"}.get(words[0], words[0])
            words = words[1:]
        if section in out:
            out[section].update(words)
    return out


def next_actions(text: str) -> set[str]:
    """Steps dispatched by Next, including the collector's nested dispatch."""
    actions = set()
    for match in re.finditer(r"^(?:Next|GcStep\(c\)) ==\n(.*?)\n\n", text, re.S | re.M):
        actions.update(re.findall(r"\b([A-Z]\w*)\b(?=\(|\s|$)", match.group(1)))
    return actions - {"E", "Archivers", "Streams", "Keys", "Collectors", "IF", "THEN", "ELSE"}


def weakenings(canonical: pathlib.Path, candidate: pathlib.Path) -> list[str]:
    """What makes `candidate` a weaker check than the canonical file of the
    same name. An empty list does not show that it is as strong: a changed
    definition needs a person to read the difference."""
    before, after = canonical.read_text(), candidate.read_text()
    out = []
    if canonical.suffix == ".cfg":
        if EXPECT_RE.findall(before)[:1] != EXPECT_RE.findall(after)[:1]:
            out.append("the expected outcome changed")
        old, new = config_checks(before), config_checks(after)
        for section in old:
            for name in sorted(old[section] - new[section]):
                out.append(f"{section} no longer has {name}")
        old_constants = dict(re.findall(r"^\s+(\w+)\s*(?:=|<-)\s*(.+?)\s*$", before, re.M))
        new_constants = dict(re.findall(r"^\s+(\w+)\s*(?:=|<-)\s*(.+?)\s*$", after, re.M))
        for name, value in sorted(old_constants.items()):
            if new_constants.get(name) != value:
                out.append(f"the constant {name} changed from {value} to {new_constants.get(name)}")
    else:
        for name in sorted(set(DEFINITION_RE.findall(before)) - set(DEFINITION_RE.findall(after))):
            out.append(f"the definition {name} is gone")
        for name in sorted(next_actions(before) - next_actions(after)):
            out.append(f"Next no longer has the step {name}")
        if len(re.findall(r"^ASSUME\b", after, re.M)) > len(re.findall(r"^ASSUME\b", before, re.M)):
            out.append("an ASSUME was added")
    return out


def audit_dir(candidate: pathlib.Path, diff_out: pathlib.Path | None = None) -> tuple[list[str], list[str]]:
    """Compare every file of `candidate` that has the name of a canonical or
    derived model file. Returns (changed files, weakenings)."""
    originals = {p.name: p for p in list(SPEC.glob("VmtierPublication*")) + list(DERIVED.glob("VmtierPublication*"))}
    changed, weaker, diffs = [], [], []
    present = {p.name: p for p in candidate.rglob("*") if p.is_file()}
    for name, original in sorted(originals.items()):
        if name not in present:
            continue
        if sha256_of(present[name]) == sha256_of(original):
            continue
        changed.append(name)
        weaker += [f"{name}: {w}" for w in weakenings(original, present[name])]
        diffs += difflib.unified_diff(original.read_text().splitlines(True), present[name].read_text().splitlines(True),
                                      f"canonical/{original.relative_to(REPO)}", f"run/{name}")
    if diff_out is not None:
        diff_out.parent.mkdir(parents=True, exist_ok=True)
        diff_out.write_text("".join(diffs))
    return changed, weaker


def audit(args) -> int:
    candidate = pathlib.Path(args.dir)
    if not candidate.is_dir():
        raise SpecularError(f"{candidate} is not a directory")
    diff_out = pathlib.Path(args.diff) if args.diff else None
    changed, weaker = audit_dir(candidate, diff_out)
    added = sorted(p.name for p in candidate.rglob("*.tla")
                   if p.name not in {q.name for q in list(SPEC.glob("*.tla")) + list(DERIVED.glob("*.tla"))})
    print(f"changed copies of model files: {', '.join(changed) or 'none'}")
    print(f"modules that the run added: {', '.join(added) or 'none'}")
    if diff_out is not None:
        print(f"differences: {diff_out}")
    for line in weaker:
        print(f"WEAKER {line}")
    if weaker:
        print("a check of the run is weaker than the canonical one: do not adopt it (AGENTS.md, Verification rules)",
              file=sys.stderr)
        return 1
    return 0


# ---------------------------------------------------------------------------
# Specular runs


def specular_command(args, extra: list[str]) -> list[str]:
    binary = specular_bin(args)
    if not binary.exists():
        raise SpecularError(f"{binary} is missing: run `make specular-install`")
    return [str(binary), "run", *extra]


def run_specular(args, extra: list[str]) -> int:
    state = pathlib.Path(args.state).resolve()
    if state == REPO or REPO in state.parents:
        raise SpecularError(f"the state directory {state} must be outside the source checkout")
    if not args.ai and not args.dry_run:
        raise SpecularError(
            "this command starts coding agents: it needs an agent login, can take hours and is billed by the "
            "agent's provider.\nGive --ai (make: SPECULAR_AI=1) to start it, or --dry-run to see the plan.")
    cmd = specular_command(args, extra)
    if args.model:
        cmd.append(f"--model={args.model}")
    if args.effort:
        cmd.append(f"--effort={args.effort}")
    if args.dry_run:
        cmd.append("--dry-run")
    print("+ " + " ".join(cmd), flush=True)
    return subprocess.run(cmd, cwd=REPO, env=specular_env(args)).returncode


def byom_inputs(args) -> list[str]:
    byom_dir = pathlib.Path(args.byom).resolve()
    if not (byom_dir / "MANIFEST.json").exists():
        raise SpecularError(f"{byom_dir} has no MANIFEST.json: run `make specular-byom`")
    return [f"--byom={byom_dir}", f"--artifact={REPO}", f"--guidance={DERIVED / 'guidance.md'}"]


def run(args) -> int:
    # --keep-original: Specular works on a private copy of the checkout and
    # writes its changes as a patch; the working tree is not modified.
    return run_specular(args, [*byom_inputs(args), "--keep-original", TARGET])


def baseline(args) -> int:
    ci_dir = (pathlib.Path(args.state).resolve() / "ci")
    return run_specular(args, ["--ci-init", f"--ci-dir={ci_dir}", *byom_inputs(args),
                               TARGET])


def diff(args) -> int:
    ci_dir = (pathlib.Path(args.state).resolve() / "ci")
    if not ci_dir.is_dir() and not args.dry_run:
        raise SpecularError(f"{ci_dir} has no baseline: run `make specular-baseline SPECULAR_AI=1` once")
    return run_specular(args, ["--incremental", f"--ci-dir={ci_dir}"])


def latest_output(args) -> pathlib.Path | None:
    """The output directory of the newest run: of the persistent baseline
    when it has runs, else of the Specular home."""
    state = pathlib.Path(args.state).resolve()
    roots = [state / "ci" / "runs", state / "home" / "runs"]
    if args.run_id:
        candidates = [root / args.run_id for root in roots]
    else:
        candidates = [root / "latest" for root in roots]
        candidates += sorted((p for root in roots if root.is_dir() for p in root.iterdir() if p.is_dir()),
                             key=lambda p: p.stat().st_mtime, reverse=True)
    for run_dir in candidates:
        if not run_dir.is_dir():
            continue
        for output in [run_dir / "vmtier" / ".specular-output", *run_dir.glob("*/.specular-output")]:
            if output.is_dir():
                return output
    return None


STATUS_RE = re.compile(r"\b(REPRODUCED|ENV_LIMITED|MASKED|FALSE POSITIVE|NEEDS MORE INFO|DROPPED|PENDING REPAIR|DEFERRED|INCOMPLETE)\b")


def results(args) -> int:
    """Show where the reports of the last run are, count its confirmation
    statuses, and audit the model files of its workspace. Exit status 2 when
    a bug was reproduced, as Specular's own check, and 1 when a check of the
    run's model is weaker than the canonical one."""
    output = latest_output(args)
    if output is None:
        print(f"no Specular run under {args.state}: nothing to show")
        return 0
    print(f"run output: {output}")
    for name in ("summary.md", "confirmed-bugs.md", "bug-severity.md", "byom-modification-report.md",
                 "spec/bug-report.md", "spec/findings.json", "harness/trace-coverage.md"):
        print(f"  {'found  ' if (output / name).exists() else 'missing'} {name}")
    statuses: dict[str, int] = {}
    confirmed = output / "confirmed-bugs.md"
    if confirmed.exists():
        for status in STATUS_RE.findall(confirmed.read_text()):
            statuses[status] = statuses.get(status, 0) + 1
    print("confirmation statuses: " + (", ".join(f"{k} {v}" for k, v in sorted(statuses.items())) or "none"))
    for verdict in (output / "ci-verdict.json", output.parent.parent / "ci-result.json"):
        if verdict.exists():
            print(f"{verdict.name}: {verdict.read_text().strip()[:600]}")
    code = 0
    if (output / "spec").is_dir():
        changed, weaker = audit_dir(output / "spec", output / "model-audit.diff")
        print(f"model files changed by the run: {', '.join(changed) or 'none'} (differences: {output / 'model-audit.diff'})")
        for line in weaker:
            print(f"WEAKER {line}")
        code = 1 if weaker else 0
    if statuses.get("REPRODUCED") or statuses.get("ENV_LIMITED") or statuses.get("PENDING REPAIR"):
        code = 2
    return code


# ---------------------------------------------------------------------------


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--home", default=str(REPO / ".cache" / "specular"),
                        help="directory of the installation and of the work files of the commands without AI")
    parser.add_argument("--state", default=os.environ.get("SPECULAR_STATE", str(REPO.parent / "vmtier-specular")),
                        help="directory outside the checkout for Specular's runs (home/) and its persistent baseline (ci/)")
    parser.add_argument("--version", default="1.7.1", help="the pinned specular-cli release")
    parser.add_argument("--sha256", default="", help="SHA-256 of that release's wheel on PyPI")
    parser.add_argument("--java", default=os.environ.get("JAVA", "java"))
    parser.add_argument("--jar", default=str(REPO / ".cache" / "tla" / "tla2tools-1.7.4.jar"))
    parser.add_argument("--tla-version", default="1.7.4")
    parser.add_argument("--tla-sha256", default="936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("doctor")
    p = sub.add_parser("install")
    p.add_argument("--tools", action="store_true", help="also run `specular setup --tools-only`")
    p = sub.add_parser("model")
    p.add_argument("--only", help="check only this configuration file name")
    p = sub.add_parser("convert")
    p.add_argument("traces", nargs="+")
    p.add_argument("--out", required=True)
    p = sub.add_parser("check")
    p.add_argument("traces", nargs="+")
    p.add_argument("--expect", choices=("accepted", "rejected"), default="accepted")
    p.add_argument("--report")
    p.add_argument("--workers", default="auto")
    p.add_argument("--heap", default="4g")
    p = sub.add_parser("controls")
    p.add_argument("traces", nargs="+")
    p.add_argument("--runs", type=int, default=2, help="kept runs to write each defect into")
    p.add_argument("--workers", default="auto")
    p.add_argument("--heap", default="4g")
    p = sub.add_parser("mutants")
    p.add_argument("--only", action="append", help="run only this mutant (repeatable)")
    p.add_argument("--shard", help="I/N: every Nth mutant starting at I")
    p.add_argument("--go", default=os.environ.get("GO", "go"))
    p.add_argument("--traces", type=int, default=2, help="kept runs to check for one mutant")
    p.add_argument("--write", action="store_true", help="record the verdicts in spec/specular/mutants.json")
    p.add_argument("--report")
    p.add_argument("--workers", default="auto")
    p.add_argument("--heap", default="4g")
    p = sub.add_parser("byom")
    p.add_argument("--out", default=str(REPO / ".cache" / "specular" / "byom"))
    p.add_argument("traces", nargs="*", help="recorded runs to include")
    p = sub.add_parser("audit")
    p.add_argument("dir", help="a directory with model files of a Specular run")
    p.add_argument("--diff", help="write the differences to this file")
    for name in AI_COMMANDS:
        p = sub.add_parser(name)
        p.add_argument("--ai", action="store_true", help="start coding agents (billed)")
        p.add_argument("--dry-run", action="store_true", help="show Specular's plan; starts no agent")
        p.add_argument("--model", default=os.environ.get("SPECULAR_MODEL", ""))
        p.add_argument("--effort", default=os.environ.get("SPECULAR_EFFORT", ""))
        if name != "diff":
            p.add_argument("--byom", default=str(REPO / ".cache" / "specular" / "byom"))
    p = sub.add_parser("results")
    p.add_argument("--run-id")
    args = parser.parse_args(argv)
    try:
        return globals()[args.command](args)
    except (SpecularError, specular_trace.TraceError) as err:
        print(f"specular: {err}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
