#!/usr/bin/env python3
"""Move traces between the Quint models in specs/ and the Go tests.

Two directions, one file format (internal/simtest/trace.go):

    witnesses  model to code, the kept traces: for every `reachable` check of
               specs/checks.json, the trace that reaches the situation. They
               are committed and replayed by every `go test`.

    generate   model to code (model-based testing). Quint samples executions
               of a model; each becomes a trace file that a Go test replays
               against the code, comparing the code's state with the model's
               after every step. With --witness, the trace is the one that
               reaches the situation a `Never...` definition denies.

    validate   code to model (trace validation). A Go test recorded the steps
               that the code took and the state it observed after each; this
               command asks Quint whether the model allows that sequence and
               reaches the same states. A step the model does not allow, or a
               state that differs, fails the trace.

A trace names the steps of the model, never times: the order of the steps is
the order in which the calls took effect, which the simulation controls and
records. The validation does not sort events by a clock.

What a result means. `generate` samples: it does not enumerate the model's
executions. `validate` checks one recorded execution; it says nothing about
executions that were not recorded.

Only the Python standard library and Node.js (20 or later) are needed. Quint
comes from specs/package-lock.json, as for scripts/quint.py.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import zlib

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import quint as quint_checks  # noqa: E402  (scripts/quint.py)

REPO = pathlib.Path(__file__).resolve().parent.parent
SPECS = REPO / "specs"
# The constants of a model instance that the Go tests configure the code with.
CODE_PARAMS = ("NUM_WINDOWS", "BATCH")
# The implementation's switches of specs/lifecycle.qnt, for the instance that
# `validate` checks a recorded trace against.
LIFECYCLE_SWITCHES = ("RECORD_BEFORE_PUT", "READ_BACK", "REQUIRE_PENDING", "CONSUME_PENDING", "CHECK_GENERATION", "CLAIM_MARKS",
                      "CLAIM_REFUSES_PUBLISHED", "FORGET_ONLY_DELETED", "RETIRE_RECORDS")


class TraceError(Exception):
    pass


# ---------------------------------------------------------------------------
# ITF values


def plain(value):
    """Turn an ITF value into plain Python: ints, lists, dicts, variant tags."""
    if isinstance(value, dict):
        if "#bigint" in value:
            return int(value["#bigint"])
        if "#set" in value:
            return [plain(v) for v in value["#set"]]
        if "#tup" in value:
            return [plain(v) for v in value["#tup"]]
        if "#map" in value:
            return {plain(k): plain(v) for k, v in value["#map"]}
        if set(value) == {"tag", "value"}:
            return value["tag"]
        return {k: plain(v) for k, v in value.items() if k != "#meta"}
    if isinstance(value, list):
        return [plain(v) for v in value]
    return value


def variable(state: dict, name: str):
    """The value of a model variable, whatever module path Quint prefixes."""
    for key, value in state.items():
        if key == name or key.endswith("::" + name):
            return plain(value)
    raise TraceError(f"the trace has no variable {name}")


# ---------------------------------------------------------------------------
# specs/lifecycle.qnt


def lifecycle_state(s: dict) -> dict:
    """The abstract state as the Go tests observe it (lifecycleState)."""
    recorded = {k: at for k, at in s["at"].items() if s["ledger"][k] != "NoRec"}
    order = [sorted(k for k in recorded if recorded[k] == at) for at in sorted(set(recorded.values()))]
    gc = {"pc": s["gc"]["pc"]}
    todo = s["gc"]["todo"]
    if s["gc"]["pc"] == "GDeleting" and todo:
        gc["next"] = min(todo, key=lambda k: (s["gc"]["rank"][k], k))
    if s["gc"]["deleted"]:
        gc["deleted"] = sorted(s["gc"]["deleted"])
    if s["gc"]["failed"]:
        gc["failed"] = sorted(s["gc"]["failed"])
    return {
        "generation": s["generation"],
        "coverage": s["coverage"],
        "start": s["start"],
        "windows": {str(w["idx"]): w["att"] for w in s["windows"]},
        "objects": {str(k): v for k, v in sorted(s["objects"].items()) if v != "Absent"},
        "ledger": {str(k): v for k, v in sorted(s["ledger"].items()) if v != "NoRec"},
        "order": order,
        "arch": {str(a): x["pc"] for a, x in sorted(s["arch"].items())},
        "gc": gc,
    }


def lifecycle_steps(states: list[dict]) -> list[dict]:
    """The steps of an ITF trace of the life-cycle model."""
    steps = []
    previous = variable(states[0], "s")
    for state in states[1:]:
        s, last = variable(state, "s"), variable(state, "last")
        step = {"name": last["name"]}
        if last["name"].startswith("arch"):
            step["who"] = last["who"]
        if last["name"] not in ("archCrash", "gcCrash", "retire"):
            step["outcome"] = last["outcome"]
        if last["name"] == "gcClaim":
            # The claim's threshold as a key: the oldest key recorded at it.
            at = [k for k, rec in previous["ledger"].items()
                  if rec in ("Pending", "Retired") and previous["at"][k] == last["t"]]
            if at:
                step["upto"] = min(at)
        step["state"] = lifecycle_state(s)
        steps.append(step)
        previous = s
    return steps


def instance_params(spec: pathlib.Path, main: str) -> dict:
    """The integer constants that module `main` gives the model it imports."""
    text = spec.read_text()
    match = re.search(r"^module\s+" + re.escape(main) + r"\s*\{(.*?)^\}", text, re.S | re.M)
    if match is None:
        raise TraceError(f"{spec.name} has no module {main}")
    params = {name: int(value) for name, value in re.findall(r"\b([A-Z][A-Z_]*)\s*=\s*(\d+)\b", match.group(1))}
    missing = [p for p in CODE_PARAMS if p not in params]
    if missing:
        raise TraceError(f"module {main} does not set {', '.join(missing)}")
    return params


def trace_from_itf(itf: dict, spec: str, main: str, params: dict, seed: str, note: str = "") -> dict:
    trace = {"spec": spec, "main": main, "source": "quint", "seed": seed}
    if note:
        trace["note"] = note
    trace["params"] = {p: params[p] for p in CODE_PARAMS}
    trace["steps"] = lifecycle_steps(itf["states"])
    return trace


# ---------------------------------------------------------------------------
# generate


def quint_env(args) -> tuple[pathlib.Path, dict]:
    if (problem := quint_checks.check_node()) is not None:
        raise TraceError(problem)
    return quint_checks.ensure_quint(SPECS, args.npm), dict(os.environ)


def write_trace(path: pathlib.Path, trace: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(trace, indent=1) + "\n")


def generate(args) -> int:
    quint, env = quint_env(args)
    spec = SPECS / args.spec
    params = instance_params(spec, args.main)
    out = args.out.resolve()
    with tempfile.TemporaryDirectory() as tmp:
        raw = pathlib.Path(tmp)
        cmd = [str(quint), "run", "--backend", "typescript", "--seed", args.seed, "--max-steps", str(args.steps),
               "--main", args.main]
        if args.witness:
            # The run stops at the first execution that reaches the situation.
            cmd += ["--max-samples", str(args.samples), "--invariant", args.witness,
                    "--out-itf", str(raw / "trace_{seq}.itf.json")]
        else:
            cmd += ["--max-samples", str(max(args.samples, args.traces)), "--n-traces", str(args.traces),
                    "--invariant", args.invariant, "--out-itf", str(raw / "trace_{seq}.itf.json")]
        cmd.append(args.spec)
        proc = subprocess.run(cmd, cwd=SPECS, env=env, capture_output=True, text=True)
        files = sorted(raw.glob("trace_*.itf.json"), key=lambda p: int(re.search(r"_(\d+)\.itf", p.name).group(1)))
        violated = "[violation]" in proc.stdout
        if args.witness and not violated:
            print(proc.stdout + proc.stderr, file=sys.stderr)
            print(f"{args.main}: no sampled execution reached {args.witness}", file=sys.stderr)
            return 1
        if not args.witness and (proc.returncode != 0 or violated):
            # The model itself violates the invariant: keep the counterexample.
            print(proc.stdout + proc.stderr, file=sys.stderr)
            print(f"{args.main}: the model violates {args.invariant}", file=sys.stderr)
            return 1
        if not files:
            print(proc.stdout + proc.stderr, file=sys.stderr)
            print("quint wrote no trace", file=sys.stderr)
            return 1
        prefix = args.name or f"{args.main}-{args.seed}"
        for i, path in enumerate(files):
            note = f"reaches the situation that {args.witness} denies" if args.witness else ""
            trace = trace_from_itf(json.loads(path.read_text()), args.spec, args.main, params, args.seed, note)
            name = f"{prefix}.json" if len(files) == 1 else f"{prefix}-{i:03d}.json"
            write_trace(out / name, trace)
        print(f"wrote {len(files)} trace(s) of {args.main} to {out}")
    return 0


def witness_checks(spec: str) -> list[tuple[str, str]]:
    """The (module, definition) of every `reachable` check of a model."""
    checks = json.loads((SPECS / "checks.json").read_text())["checks"]
    return [(c["main"], c["property"]) for c in checks if c["spec"] == spec and c["expect"] == "reachable"]


def witness_name(main: str, definition: str) -> str:
    return f"witness-{main}-{definition}"


def witnesses(args) -> int:
    """Write, for every witness of the model in specs/checks.json, the trace
    that reaches it: the kept traces that the Go tests replay."""
    wanted = {witness_name(main, definition) + ".json" for main, definition in witness_checks(args.spec)}
    for stale in args.out.glob("witness-*.json"):
        if stale.name not in wanted:
            stale.unlink()
    for main, definition in witness_checks(args.spec):
        # A seed of its own for each witness, so that the kept traces are
        # different executions and not prefixes of one.
        seed = hex(int(args.seed, 0) + zlib.crc32(witness_name(main, definition).encode()))
        one = argparse.Namespace(**{**vars(args), "seed": seed}, main=main, witness=definition,
                                 name=witness_name(main, definition), traces=1, invariant="Safety")
        if (status := generate(one)) != 0:
            return status
    return 0


# ---------------------------------------------------------------------------
# validate


def quint_set(values) -> str:
    return "Set(" + ", ".join(str(v) for v in values) + ")"


def lifecycle_expectation(state: dict) -> str:
    """A Quint predicate that holds when the model is in the observed state."""
    objects = "".join(f"if (k == {k}) {v} else " for k, v in state.get("objects", {}).items())
    ledger = "".join(f"if (k == {k}) {v} else " for k, v in state.get("ledger", {}).items())
    windows = ", ".join(f"{{ idx: {idx}, att: {att} }}" for idx, att in sorted(state.get("windows", {}).items()))
    parts = [
        f"s.generation == {state['generation']}",
        f"s.coverage == {state['coverage']}",
        f"s.start == {state['start']}",
        f"s.windows == Set({windows})",
        f"KEYS.forall(k => s.objects.get(k) == ({objects}Absent))",
        f"KEYS.forall(k => s.ledger.get(k) == ({ledger}NoRec))",
    ]
    order = state.get("order", [])
    for group in order:
        parts += [f"s.at.get({group[0]}) == s.at.get({k})" for k in group[1:]]
    parts += [f"s.at.get({a[0]}) < s.at.get({b[0]})" for a, b in zip(order, order[1:])]
    parts += [f"s.arch.get({a}).pc == {pc}" for a, pc in sorted(state.get("arch", {}).items())]
    gc = state.get("gc", {})
    parts.append(f"s.gc.pc == {gc.get('pc', 'GIdle')}")
    if gc.get("pc") == "GDeleting" and gc.get("next"):
        k = gc["next"]
        parts.append(f"s.gc.todo.contains({k}) and s.gc.todo.forall(j => s.gc.rank.get({k}) <= s.gc.rank.get(j))")
    # The code shows these two sets only in the calls that pass them.
    if gc.get("pc") == "GForget":
        parts.append(f"s.gc.deleted == {quint_set(gc.get('deleted', []))}")
    if gc.get("pc") == "GDefer":
        parts.append(f"s.gc.failed == {quint_set(gc.get('failed', []))}")
    return "and { " + ", ".join(parts) + " }"


def lifecycle_action(step: dict) -> str:
    name, outcome = step["name"], step.get("outcome", "ok")
    who = step.get("who", 0)
    if name in ("archLoad", "archRecord", "archPutData", "archPutIndex", "archGetData", "archGetIndex", "archPublish"):
        return f'{name}({who}, "{outcome}")'
    if name == "archCrash":
        return f"archCrash({who})"
    if name == "gcClaim":
        upto = step.get("upto", 0)
        return f'gcClaim({"s.at.get(%d)" % upto if upto else "0"}, "{outcome}")'
    if name in ("gcDelete", "gcForget", "gcDefer"):
        return f'{name}("{outcome}")'
    if name in ("gcCrash", "retire"):
        return name
    raise TraceError(f"step {name} is no action of the model")


def lifecycle_module(trace: dict, module: str) -> str:
    """A Quint module whose run replays the trace and compares the states."""
    steps = trace["steps"]
    whos = sorted({s.get("who", 1) for s in steps if s["name"].startswith("arch")} | {1})
    keys = [int(k) for s in steps for part in ("objects", "ledger") for k in s.get("state", {}).get(part, {})]
    attempts = max([sum(1 for s in steps if s["name"] == "archLoad")] + [(k + 1) // 2 for k in keys] + [1])
    faults = sum(1 for s in steps if s.get("outcome", "ok") != "ok")
    crashes = sum(1 for s in steps if s["name"].endswith("Crash"))
    claims = sum(1 for s in steps if s["name"] == "gcClaim")
    consts = {
        "ARCHIVERS": quint_set(whos), "NUM_WINDOWS": trace["params"]["NUM_WINDOWS"], "BATCH": trace["params"]["BATCH"],
        "MAX_ATTEMPTS": attempts, "MAX_FAULTS": faults, "MAX_CRASHES": crashes, "MAX_CLAIMS": claims,
        **{switch: "true" for switch in LIFECYCLE_SWITCHES},
    }
    lines = [f"module {module} {{",
             "  import lifecycle(" + ", ".join(f"{k} = {v}" for k, v in consts.items()) + ').* from "./lifecycle"',
             "  run traceTest = init"]
    for step in steps:
        lines.append(f"    .then({lifecycle_action(step)})")
        if "state" in step:
            lines.append(f"    .expect({lifecycle_expectation(step['state'])})")
    lines.append("}")
    return "\n".join(lines) + "\n"


def rejection(trace: dict, output: str, frames: int) -> str:
    """Say which step of the trace the model rejected.

    `frames` counts the frames that Quint printed: one for the initial state
    and one for each step that it tried, the failed one included. A state
    that differs from the observed one is a failed `expect` (QNT508) after
    its step; any other failure is a step that the model cannot take. In both
    cases the last frame is the step.
    """
    total = len(trace["steps"])
    differs = "QNT508" in output
    i = frames - 1
    if not 1 <= i <= total:
        raise TraceError(f"quint did not run the trace:\n{output[:4000]}")
    step = trace["steps"][i - 1]
    shown = json.dumps({k: v for k, v in step.items() if k != "state"})
    if differs:
        return (f"step {i} of {total}: after {shown} the model is not in the state that the code observed: "
                f"{json.dumps(step.get('state'))}")
    return f"step {i} of {total}: the model cannot take {shown} here"


STATE_FIELDS = ("generation", "coverage", "start", "windows", "objects", "ledger", "order", "arch", "gc")


def check_recorded(path: pathlib.Path, trace: dict) -> None:
    """Refuse a trace that could pass without being compared: no step, a
    step without the observed state, or a state with a part left out."""
    if not trace.get("steps") or not all(p in trace.get("params", {}) for p in CODE_PARAMS):
        raise TraceError(f"{path}: a recorded trace needs steps and the parameters {', '.join(CODE_PARAMS)}")
    for i, step in enumerate(trace["steps"], start=1):
        state = step.get("state")
        if state is None:
            # Several calls that one timeout failed share the state after the last.
            if i < len(trace["steps"]) and step.get("outcome") == "fail":
                continue
            raise TraceError(f"{path}: step {i} has no observed state")
        missing = [f for f in STATE_FIELDS if f not in state]
        if missing or "pc" not in state["gc"]:
            raise TraceError(f"{path}: the state of step {i} lacks {', '.join(missing) or 'gc.pc'}")
        ordered = sorted(k for group in state["order"] for k in group)
        if ordered != sorted(int(k) for k in state["ledger"]):
            raise TraceError(f"{path}: step {i} orders the keys {ordered}, but the ledger holds {sorted(state['ledger'])}")
        if state["gc"]["pc"] == "GDeleting" and not state["gc"].get("next"):
            raise TraceError(f"{path}: step {i}: the collector deletes, but the state names no next key")


def validate_one(quint: pathlib.Path, env: dict, path: pathlib.Path) -> str | None:
    """Return why the model rejects the trace, or None when it allows it."""
    trace = json.loads(path.read_text())
    if trace.get("spec") != "lifecycle.qnt":
        raise TraceError(f"{path}: no validator for {trace.get('spec')}")
    check_recorded(path, trace)
    module = "trace_" + re.sub(r"\W", "_", path.stem)
    # Next to the model, so that the import resolves.
    with tempfile.NamedTemporaryFile("w", dir=SPECS, prefix=".trace-", suffix=".qnt", delete=False) as f:
        f.write(lifecycle_module(trace, module))
        generated = pathlib.Path(f.name)
    try:
        # Verbosity 3 prints a frame for the initial state and for every step
        # that the model took; Quint writes no trace file for a failed run.
        proc = subprocess.run([str(quint), "test", "--backend", "typescript", "--main", module, "--match", "traceTest",
                               "--max-samples", "1", "--verbosity", "3", generated.name],
                              cwd=SPECS, env=env, capture_output=True, text=True)
        output = proc.stdout + proc.stderr
        if proc.returncode == 0 and re.search(r"\b1 passing\b", output):
            return None
        frames = [int(n) for n in re.findall(r"^\[Frame (\d+)\]", output, re.M)]
        if not re.search(r"\b1 failed\b", output) or not frames:
            raise TraceError(f"{path}: quint did not run the trace:\n{output[:4000]}")
        return rejection(trace, output, max(frames) + 1)
    finally:
        generated.unlink()


def validate(args) -> int:
    quint, env = quint_env(args)
    failed = 0
    for path in args.traces:
        reason = validate_one(quint, env, path)
        if reason is None:
            steps = len(json.loads(path.read_text())["steps"])
            print(f"ok   {path}: the model allows all {steps} steps and reaches the observed states")
        else:
            failed += 1
            print(f"FAIL {path}: R-LIFE-1 LifecycleRefinement: {reason}")
    if failed:
        print(f"{failed} of {len(args.traces)} traces are not executions of the model", file=sys.stderr)
    return 1 if failed else 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--npm", default=os.environ.get("NPM", "npm"))
    sub = parser.add_subparsers(dest="command", required=True)
    gen = sub.add_parser("generate", help="sample traces of a model for the Go tests to replay")
    gen.add_argument("--spec", default="lifecycle.qnt")
    gen.add_argument("--main", required=True, help="the model instance (a Quint module)")
    gen.add_argument("--seed", default="0x5eed")
    gen.add_argument("--traces", type=int, default=10)
    gen.add_argument("--steps", type=int, default=40)
    gen.add_argument("--samples", type=int, default=10000, help="executions to sample at most")
    gen.add_argument("--invariant", default="Safety", help="invariant that the sampled executions must keep")
    gen.add_argument("--witness", help="a Never... definition: write the trace that refutes it")
    gen.add_argument("--name", help="file name of the trace(s), without .json")
    gen.add_argument("--out", type=pathlib.Path, required=True, help="directory for the trace files")
    gen.set_defaults(run=generate)
    wit = sub.add_parser("witnesses", help="write the trace that reaches each witness in specs/checks.json")
    wit.add_argument("--spec", default="lifecycle.qnt")
    wit.add_argument("--seed", default="0x5eed")
    wit.add_argument("--steps", type=int, default=40)
    wit.add_argument("--samples", type=int, default=200000, help="executions to sample at most")
    wit.add_argument("--out", type=pathlib.Path, default=REPO / "internal" / "archive" / "testdata" / "lifecycle")
    wit.set_defaults(run=witnesses)
    val = sub.add_parser("validate", help="check traces that the code recorded against the model")
    val.add_argument("traces", type=pathlib.Path, nargs="+")
    val.set_defaults(run=validate)
    args = parser.parse_args(argv)
    try:
        return args.run(args)
    except TraceError as err:
        print(err, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
