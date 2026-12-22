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
CODE_PARAMS = ("NUM_WINDOWS", "BATCH", "TARGET")
# The implementation's switches of specs/lifecycle.qnt, for the instance that
# `validate` checks a recorded trace against.
LIFECYCLE_SWITCHES = ("FRESH_KEYS", "RECORD_REFUSES_KNOWN", "RETIRE_KEEPS_OBJECTS", "RECORD_BEFORE_PUT", "READ_BACK", "REQUIRE_PENDING", "CONSUME_PENDING", "CHECK_GENERATION", "CLAIM_MARKS",
                      "CLAIM_REFUSES_PUBLISHED", "FORGET_ONLY_DELETED", "RETIRE_RECORDS", "RETAIN",
                      "CHECK_DIGESTS", "BACKFILL_MATCHES", "REPLACE_CONSUMES", "REPLACE_RECORDS", "COUNT_REPLACEMENTS",
                      "BACKFILL_KEEPS_STORED", "RECORD_UPLOAD", "UPLOAD_NEEDS_PENDING", "GC_ABORTS", "ABORT_BEFORE_DELETE",
                      "FENCE_PUBLICATION", "FENCE_REPLACEMENT", "FRESH_TOKENS", "ACQUIRE_REFUSES_HELD")
# The processes that only some instances of the model have. A recorded run
# may hold their steps, so `validate` checks it against a model with both.
PROCESS_SWITCHES = ("COMPACT", "BACKFILL")
# The store of a run: with MULTIPART the index of every attempt is a multipart
# upload, without it none is. `validate` takes it from the trace's parameters.
STORE_SWITCHES = ("MULTIPART", "LEASE")
# The steps of the archiver lease.
LEASE_STEPS = ("leaseAcquire", "leaseRenew", "leaseRelease")
# Steps that the model does not have together with the lease.
LEASE_EXCLUDES = ("retire", "lateWrite", "archCrash", "compCrash")
# The steps of the compactor and of the backfiller that take only an outcome.
# The steps of a multipart upload of the index, without the prefix of their
# process.
MULTIPART_STEPS = ("MpCreate", "MpRecord", "MpPart", "MpComplete", "MpAbort")
REPLACER_STEPS = tuple(prefix + suffix for prefix in ("comp", "bf")
                       for suffix in ("Select", "Get", "Record", "PutData", "PutIndex", "GetData", "GetIndex", "Commit")
                       + MULTIPART_STEPS) + ("compLoad",)
ARCHIVER_STEPS = ("archLoad", "archRecord", "archPutData", "archPutIndex", "archGetData", "archGetIndex", "archPublish") \
    + tuple("arch" + suffix for suffix in MULTIPART_STEPS)
# The steps that have no outcome.
NO_OUTCOME = ("archCrash", "gcCrash", "compCrash", "bfCrash", "retire", "lateWrite", "leaseExpire")


# The step action that samples the kept traces: the model's steps, with the
# calls that succeed chosen more often (specs/lifecycle.qnt, "Sampling").
WITNESS_STEP = "sampleStep"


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


def source_key(rep: dict) -> int:
    """The key of the source object that a compactor or a backfiller reads
    next (sourceKey in the model): for each source window in time order its
    index key, then its payload key."""
    window = sorted(rep["src"], key=lambda w: w["lo"])[rep["n"] // 2]
    return 2 * window["att"] - 1 + rep["n"] % 2


def process_pc(x: dict) -> str:
    """The program counter of a process as the Go tests name it: during a
    multipart upload, the state of the upload follows it ("APutData/MCreated")."""
    return x["pc"] if x.get("mp", "MNo") == "MNo" else x["pc"] + "/" + x["mp"]


def replacer_state(rep: dict) -> dict:
    out = {"pc": process_pc(rep)}
    if rep["pc"] == "RSelected":
        out["next"] = source_key(rep)
    return out


def lifecycle_state(s: dict, lease: bool = False) -> dict:
    """The abstract state as the Go tests observe it (lifecycleState). With
    `lease` it has the lease row and the tokens that the processes hold,
    which the Go tests observe on a PostgreSQL catalog only."""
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
    multipart = {}
    if any(n >= 0 for n in s.get("mpu", {}).values()):
        multipart["mpu"] = {str(k): n for k, n in sorted(s["mpu"].items()) if n >= 0}
    if s.get("uploads"):
        multipart["uploads"] = sorted(s["uploads"])
    # The search positions of the compactors, by process; one at the start is left out.
    resume = {str(a): p for a, p in sorted(s.get("resume", {}).items()) if p}
    return {
        "generation": s["generation"],
        "coverage": s["coverage"],
        "start": s["start"],
        "windows": [{"lo": w["lo"], "hi": w["hi"], "att": w["att"], "fill": sorted(w["fill"])}
                    for w in sorted(s["windows"], key=lambda w: w["lo"])],
        "objects": {str(k): v for k, v in sorted(s["objects"].items()) if v != "Absent"},
        "ledger": {str(k): v for k, v in sorted(s["ledger"].items()) if v != "NoRec"},
        "order": order,
        "arch": {str(a): process_pc(x) for a, x in sorted(s["arch"].items())},
        "gc": gc,
        "comp": replacer_state(s["comp"]),
        "bf": replacer_state(s["bf"]),
        "late": sorted(s["late"]),
        **({"resume": resume} if resume else {}),
        **multipart,
        **({"lease": {"owner": s["lease"]["owner"], "token": s["lease"]["token"], "live": s["lease"]["live"]},
            "held": {str(a): t for a, t in sorted(s["held"].items())}} if lease else {}),
    }


def lifecycle_steps(states: list[dict], lease: bool = False) -> list[dict]:
    """The steps of an ITF trace of the life-cycle model."""
    steps = []
    previous = variable(states[0], "s")
    for state in states[1:]:
        s, last = variable(state, "s"), variable(state, "last")
        step = {"name": last["name"]}
        if last["name"].startswith("arch") or last["name"] in LEASE_STEPS or (last["name"] == "compLoad" and last["who"]):
            step["who"] = last["who"]
        if last["name"] not in NO_OUTCOME:
            step["outcome"] = last["outcome"]
        if last["name"] in ("bfLoad", "lateWrite"):
            step["lo"], step["hi"] = last["lo"], last["hi"]
        if last["name"] == "gcClaim":
            # The claim's threshold as a key: the oldest key recorded at it.
            at = [k for k, rec in previous["ledger"].items()
                  if rec in ("Pending", "Retired") and previous["at"][k] == last["t"]]
            if at:
                step["upto"] = min(at)
        step["state"] = lifecycle_state(s, lease)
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
    # The Go tests run a trace with multipart uploads on the S3 store.
    if re.search(r"\bMULTIPART\s*=\s*true\b", match.group(1)):
        params["MULTIPART"] = 1
    # And a trace with the archiver lease on a PostgreSQL catalog.
    if re.search(r"\bLEASE\s*=\s*true\b", match.group(1)):
        params["LEASE"] = 1
    missing = [p for p in CODE_PARAMS if p not in params]
    if missing:
        raise TraceError(f"module {main} does not set {', '.join(missing)}")
    return params


def trace_from_itf(itf: dict, spec: str, main: str, params: dict, seed: str, note: str = "") -> dict:
    trace = {"spec": spec, "main": main, "source": "quint", "seed": seed}
    if note:
        trace["note"] = note
    trace["params"] = {p: params[p] for p in CODE_PARAMS + STORE_SWITCHES if p in params}
    trace["steps"] = lifecycle_steps(itf["states"], params.get("LEASE") == 1)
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
               "--main", args.main, "--step", args.step]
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
        if not args.witness and violated:
            # The model itself violates the invariant: keep the counterexample.
            print(proc.stdout + proc.stderr, file=sys.stderr)
            print(f"{args.main}: the model violates {args.invariant}", file=sys.stderr)
            return 1
        if not violated and proc.returncode != 0:
            # Quint stopped without a verdict, for example out of memory: no
            # statement about the model, and no trace is kept.
            print(proc.stdout + proc.stderr, file=sys.stderr)
            how = f"was stopped by signal {-proc.returncode}" if proc.returncode < 0 \
                else f"failed with exit status {proc.returncode}"
            print(f"{args.main}: quint {how} and reported no violation", file=sys.stderr)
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
    # A witness that the sampling does not reach is checked by the model
    # checker only: its check says "keptTrace": false, and why.
    return [(c["main"], c["property"]) for c in checks if c["spec"] == spec and c["expect"] == "reachable"
            and c.get("keptTrace", True)]


def witness_sampling(spec: str, main: str, definition: str, steps: int, seed: str) -> tuple[int, str]:
    """The steps of one sampled execution and the seed of the sampling. A
    situation that needs more calls than the others, or that the sampling
    rarely reaches, says so in its check ("traceSteps", "traceSeed"). The
    trace proves its claim whatever the seed: reaches_witness replays it."""
    checks = json.loads((SPECS / "checks.json").read_text())["checks"]
    check = next((c for c in checks if (c["spec"], c["main"], c["property"]) == (spec, main, definition)), {})
    return check.get("traceSteps", steps), check.get("traceSeed", seed)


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
        if args.only and definition not in args.only:
            continue
        # A seed of its own for each witness, so that the kept traces are
        # different executions and not prefixes of one.
        seed = hex(int(args.seed, 0) + zlib.crc32(witness_name(main, definition).encode()))
        steps, seed = witness_sampling(args.spec, main, definition, args.steps, seed)
        one = argparse.Namespace(**{**vars(args), "seed": seed, "steps": steps}, main=main, witness=definition,
                                 name=witness_name(main, definition), traces=1, invariant="Safety", step=WITNESS_STEP)
        if (status := generate(one)) != 0:
            return status
    return 0


# ---------------------------------------------------------------------------
# validate


def quint_set(values) -> str:
    return "Set(" + ", ".join(str(v) for v in values) + ")"


def pc_expectation(process: str, pc: str) -> str:
    """The predicate for a program counter that process_pc wrote."""
    pc, _, mp = pc.partition("/")
    return f"{process}.pc == {pc} and {process}.mp == {mp or 'MNo'}"


def lifecycle_expectation(state: dict) -> str:
    """A Quint predicate that holds when the model is in the observed state."""
    objects = "".join(f"if (k == {k}) {v} else " for k, v in state.get("objects", {}).items())
    ledger = "".join(f"if (k == {k}) {v} else " for k, v in state.get("ledger", {}).items())
    windows = ", ".join(f"{{ lo: {w['lo']}, hi: {w['hi']}, att: {w['att']}, fill: {quint_set(w['fill'])} }}"
                        for w in state.get("windows", []))
    parts = [
        f"s.generation == {state['generation']}",
        f"s.coverage == {state['coverage']}",
        f"s.start == {state['start']}",
        f"s.windows == Set({windows})",
        f"KEYS.forall(k => s.objects.get(k) == ({objects}Absent))",
        f"KEYS.forall(k => s.ledger.get(k) == ({ledger}NoRec))",
    ]
    # A run with the lease observes no order of the record times: its
    # database stamps every key at its own statement, and it has no collector.
    order = [] if "lease" in state else state.get("order", [])
    for group in order:
        parts += [f"s.at.get({group[0]}) == s.at.get({k})" for k in group[1:]]
    parts += [f"s.at.get({a[0]}) < s.at.get({b[0]})" for a, b in zip(order, order[1:])]
    parts += [pc_expectation(f"s.arch.get({a})", pc) for a, pc in sorted(state.get("arch", {}).items())]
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
    for name in ("comp", "bf"):
        rep = state.get(name, {})
        parts.append(pc_expectation(f"s.{name}", rep.get("pc", "RIdle")))
        if rep.get("pc") == "RSelected":
            parts.append(f"sourceKey(s.{name}) == Set({rep.get('next', 0)})")
    # A state without "mpu" or "uploads" has no open upload and no recorded
    # upload ID: the Go tests leave an empty one out.
    mpu = "".join(f"if (k == {k}) {n} else " for k, n in state.get("mpu", {}).items())
    parts.append(f"KEYS.forall(k => s.mpu.get(k) == ({mpu}-1))")
    parts.append(f"s.uploads == {quint_set(state.get('uploads', []))}")
    # The search position of every compactor: the Go tests leave out one that
    # is at the start.
    resume = "".join(f"if (a == {a}) {p} else " for a, p in state.get("resume", {}).items())
    parts.append(f"s.resume.keys().forall(a => s.resume.get(a) == ({resume}0))")
    # The lease row and the held tokens, which only a run on a PostgreSQL
    # catalog observes (check_recorded requires them of such a run).
    if "lease" in state:
        lease = state["lease"]
        parts.append(f"s.lease == {{ owner: {lease['owner']}, token: {lease['token']}, live: {'true' if lease['live'] else 'false'} }}")
        parts += [f"s.held.get({a}) == {t}" for a, t in sorted(state.get("held", {}).items())]
    parts.append(f"s.late == {quint_set(state.get('late', []))}")
    # The recorded run may be longer and wider than any instance that TLC
    # checked: the model's invariants must hold in every state of it, the
    # history variables of the step properties among them.
    parts.append("Safety")
    return "and { " + ", ".join(parts) + " }"


def lifecycle_action(step: dict) -> str:
    name, outcome = step["name"], step.get("outcome", "ok")
    who = step.get("who", 0)
    if name in ARCHIVER_STEPS:
        return f'{name}({who}, "{outcome}")'
    if name == "archCrash":
        return f"archCrash({who})"
    if name == "gcClaim":
        upto = step.get("upto", 0)
        return f'gcClaim({"s.at.get(%d)" % upto if upto else "0"}, "{outcome}")'
    if name in ("gcDelete", "gcAbort", "gcForget", "gcDefer"):
        return f'{name}("{outcome}")'
    if name in ("gcCrash", "retire", "compCrash", "bfCrash", "leaseExpire"):
        return name
    if name in LEASE_STEPS:
        return f'{name}({who}, "{outcome}")'
    if name == "compLoad":
        return f'compLoad({who}, "{outcome}")'
    if name in REPLACER_STEPS:
        return f'{name}("{outcome}")'
    if name == "bfLoad":
        return f'bfLoad({step.get("lo", 0)}, {step["hi"]}, "{outcome}")'
    if name == "lateWrite":
        return f'lateWrite({step.get("lo", 0)})'
    raise TraceError(f"step {name} is no action of the model")


def attempts_taken(steps: list[dict]) -> int:
    """The attempts that the steps take: one for each pass of an archiver that
    read the catalog, and one for each compactor or backfiller that read its
    last source object and stages a pack. A bound that is too large allows
    nothing more, because the steps are given; it only makes the check slow."""
    taken = 0
    for step in steps:
        if step.get("outcome", "ok") != "ok":
            continue
        if step["name"] == "archLoad":
            taken += 1
        if step["name"] in ("compGet", "bfGet"):
            who = "comp" if step["name"] == "compGet" else "bf"
            # A step without a state is a call that a timeout failed.
            if step.get("state", {}).get(who, {}).get("pc") == "RStaged":
                taken += 1
    return taken


def instance_constants(spec: pathlib.Path, main: str) -> str:
    """The constants that module `main` gives the model, as its text."""
    match = re.search(r"^module\s+" + re.escape(main) + r"\s*\{\s*import\s+\w+\((.*?)\)\.\*", spec.read_text(), re.S | re.M)
    if match is None:
        raise TraceError(f"{spec.name} has no instance {main}")
    return " ".join(match.group(1).split()).rstrip(",")


def lifecycle_module(trace: dict, module: str, upto: int | None = None,
                     constants: str | None = None, reaches: str | None = None) -> str:
    """A Quint module whose run replays the trace and compares the states.

    The state that the code observed after a step is a condition of the next
    step, and a last step that changes nothing carries the condition of the
    final state.

    With `upto`, the run takes the first `upto` steps only and ends with an
    `expect` of the state after the last of them: `rejection` uses it to tell
    a state that differs from a step that the model cannot take.

    With `constants` the run is one of that instance and not of a model whose
    bounds follow the trace, and with `reaches` its final state must refute
    that definition: the check of a kept witness trace (`reaches_witness`).
    """
    steps = trace["steps"]
    whos = sorted({s.get("who", 1) for s in steps if s["name"].startswith("arch") or s["name"] in LEASE_STEPS} | {1}
                  | {int(a) for s in steps for a in s.get("state", {}).get("arch", {})})
    keys = [int(k) for s in steps for part in ("objects", "ledger", "mpu") for k in s.get("state", {}).get(part, {})]
    attempts = max([attempts_taken(steps)] + [(k + 1) // 2 for k in keys] + [1])
    faults = sum(1 for s in steps if s.get("outcome", "ok") != "ok")
    crashes = sum(1 for s in steps if s["name"].endswith("Crash"))
    claims = sum(1 for s in steps if s["name"] == "gcClaim")
    consts = {
        "ARCHIVERS": quint_set(whos), "NUM_WINDOWS": trace["params"]["NUM_WINDOWS"], "BATCH": trace["params"]["BATCH"],
        "MAX_ATTEMPTS": attempts, "MAX_FAULTS": faults, "MAX_CRASHES": crashes, "MAX_CLAIMS": claims,
        "TARGET": trace["params"]["TARGET"], "MAX_LATE": sum(1 for s in steps if s["name"] == "lateWrite"),
        **{switch: "true" for switch in LIFECYCLE_SWITCHES + PROCESS_SWITCHES},
        # With MULTIPART the index of every attempt is a multipart upload, and
        # without it none is: the run says which store it had.
        "MULTIPART": "true" if trace["params"].get("MULTIPART") == 1 else "false",
        # The same for the lease: the run says whether its catalog had one.
        "LEASE": "true" if trace["params"].get("LEASE") == 1 else "false",
        "MAX_TOKENS": sum(1 for s in steps if s["name"] == "leaseAcquire"),
    }
    lines = [f"module {module} {{",
             "  import lifecycle(" + (constants or ", ".join(f"{k} = {v}" for k, v in consts.items())) + ').* from "./lifecycle"']
    taken = steps if upto is None else steps[:upto]
    # One definition for each step: Quint's analysis of one expression that
    # holds the whole run takes time that grows faster than the run.
    run = ["  run traceTest = init"]
    before = None
    for i, step in enumerate(taken, start=1):
        action = lifecycle_action(step)
        lines.append(f"  action step{i} = {action}" if before is None else f"  action step{i} = all {{ {before}, {action} }}")
        run.append(f"    .then(step{i})")
        before = lifecycle_expectation(step["state"]) if "state" in step else None
    if before is not None and upto is None:
        refuted = f", not({reaches})" if reaches else ""
        lines.append(f"  action finalState = all {{ {before}{refuted}, s' = s, last' = last }}")
        run.append("    .then(finalState)")
    if before is not None and upto is not None:
        run.append(f"    .expect({before})")
    return "\n".join(lines + run + ["}"]) + "\n"


def failed_step(trace: dict, frames: int) -> int:
    """The number of the step at which the replay stopped.

    `frames` counts the frames that Quint printed: one for the initial state
    and one for each step that it tried, the failed one included. The step
    after the last one is the comparison of the final state.
    """
    i = frames - 1
    if not 1 <= i <= len(trace["steps"]) + 1:
        raise TraceError(f"quint printed {frames} frames for a trace of {len(trace['steps'])} steps")
    return i


def rejection(trace: dict, i: int, differs: bool) -> str:
    """Say what the model rejected. The replay stopped at step i: either the
    state after step i-1 is not the observed one (`differs`), or the model
    cannot take step i from it."""
    total = len(trace["steps"])

    def shown(step: dict) -> str:
        return json.dumps({k: v for k, v in step.items() if k != "state"})

    if differs:
        step = trace["steps"][i - 2]
        return (f"step {i - 1} of {total}: after {shown(step)} the model is not in the state that the code observed: "
                f"{json.dumps(step.get('state'))}")
    return f"step {i} of {total}: the model cannot take {shown(trace['steps'][i - 1])} here"


STATE_FIELDS = ("generation", "coverage", "start", "windows", "objects", "ledger", "order", "arch", "gc", "comp", "bf", "late")


def check_recorded(path: pathlib.Path, trace: dict) -> None:
    """Refuse a trace that could pass without being compared: no step, a
    step without the observed state, or a state with a part left out."""
    if not trace.get("steps") or not all(p in trace.get("params", {}) for p in CODE_PARAMS):
        raise TraceError(f"{path}: a recorded trace needs steps and the parameters {', '.join(CODE_PARAMS)}")
    for i, step in enumerate(trace["steps"], start=1):
        state = step.get("state")
        if state is None:
            # Several calls that one timeout failed share the state after the last.
            if i < len(trace["steps"]) and step.get("outcome") == "fail" and step["name"] not in NO_OUTCOME:
                continue
            raise TraceError(f"{path}: step {i} has no observed state")
        missing = [f for f in STATE_FIELDS if f not in state]
        if missing or "pc" not in state["gc"]:
            raise TraceError(f"{path}: the state of step {i} lacks {', '.join(missing) or 'gc.pc'}")
        # A value that is not a number would be copied into the model's text.
        for field in ("generation", "coverage", "start"):
            if type(state[field]) is not int:
                raise TraceError(f"{path}: step {i}: {field} is not a number")
        if not state["arch"]:
            raise TraceError(f"{path}: step {i} names no archiver, so none would be compared")
        # The open uploads and the recorded upload IDs are copied into the
        # model's text too: keys and counts must be numbers, and an upload
        # belongs to a key that the state names (its ledger record, or its
        # object after the collector forgot the key of an empty upload).
        if trace["params"].get("LEASE") == 1:
            lease, held = state.get("lease"), state.get("held")
            if (not isinstance(lease, dict) or type(lease.get("owner")) is not int or type(lease.get("token")) is not int
                    or type(lease.get("live")) is not bool):
                raise TraceError(f"{path}: step {i}: a run with the lease must observe the lease row")
            if (not isinstance(held, dict) or set(held) != {str(a) for a in state["arch"]}
                    or not all(k.isdigit() and type(t) is int for k, t in held.items())):
                raise TraceError(f"{path}: step {i}: a run with the lease must observe the token of every process")
            # The model has the lease with publication and compaction only:
            # a backfill there commits without the lease check, and the
            # order of the record times that a claim needs is not observed.
            if step["name"] in LEASE_EXCLUDES or step["name"].startswith(("bf", "gc")):
                raise TraceError(f"{path}: step {i}: {step['name']} is not modeled together with the lease")
        elif "lease" in state or "held" in state:
            raise TraceError(f"{path}: step {i}: the state has a lease, and the run's parameters have none")
        mpu, uploads = state.get("mpu", {}), state.get("uploads", [])
        if not isinstance(mpu, dict) or not all(k.isdigit() and type(n) is int and n >= 0 for k, n in mpu.items()):
            raise TraceError(f"{path}: step {i}: mpu does not map keys to numbers of parts")
        if not isinstance(uploads, list) or not all(type(k) is int for k in uploads):
            raise TraceError(f"{path}: step {i}: uploads is not a list of keys")
        resume = state.get("resume", {})
        if not isinstance(resume, dict) or not all(a.isdigit() and type(p) is int and p > 0 for a, p in resume.items()):
            raise TraceError(f"{path}: step {i}: resume does not map processes to base windows")
        # A process that the model does not have would not be compared.
        if any(a not in (state["arch"] if trace["params"].get("LEASE") == 1 else ("0",)) for a in resume):
            raise TraceError(f"{path}: step {i}: resume names a process without a compactor")
        if any(str(k) not in state["ledger"] for k in uploads):
            raise TraceError(f"{path}: step {i}: uploads names a key without a ledger record")
        for name in ("comp", "bf"):
            if "pc" not in state[name] or (state[name]["pc"] == "RSelected" and type(state[name].get("next")) is not int):
                raise TraceError(f"{path}: step {i}: {name} lacks its pc or the key that it reads next")
        ordered = sorted(k for group in state["order"] for k in group)
        if trace["params"].get("LEASE") == 1:
            if state["order"]:
                raise TraceError(f"{path}: step {i}: a run with the lease observes no order of the record times")
        elif ordered != sorted(int(k) for k in state["ledger"]):
            raise TraceError(f"{path}: step {i} orders the keys {ordered}, but the ledger holds {sorted(state['ledger'])}")
        if state["gc"]["pc"] == "GDeleting" and not state["gc"].get("next"):
            raise TraceError(f"{path}: step {i}: the collector deletes, but the state names no next key")


def run_trace(quint: pathlib.Path, env: dict, text: str, module: str) -> tuple[bool, str]:
    """Run the generated module; return whether its run passed, and Quint's output."""
    # Next to the model, so that the import resolves.
    with tempfile.NamedTemporaryFile("w", dir=SPECS, prefix=".trace-", suffix=".qnt", delete=False) as f:
        f.write(text)
        generated = pathlib.Path(f.name)
    try:
        # Verbosity 3 prints a frame for the initial state and for every step
        # that the model took; Quint writes no trace file for a failed run.
        proc = subprocess.run([str(quint), "test", "--backend", "typescript", "--main", module, "--match", "traceTest",
                               "--max-samples", "1", "--verbosity", "3", generated.name],
                              cwd=SPECS, env=env, capture_output=True, text=True)
        output = proc.stdout + proc.stderr
        if proc.returncode == 0 and re.search(r"\b1 passing\b", output):
            return True, output
        if not re.search(r"\b1 failed\b", output):
            raise TraceError(f"quint did not run the trace:\n{output[:4000]}")
        return False, output
    finally:
        generated.unlink()


def reaches_witness(quint: pathlib.Path, env: dict, spec: str, main: str, definition: str, kept: pathlib.Path) -> str | None:
    """Check a `reachable` claim by its kept trace: the trace must be an
    execution of the instance `main`, with that instance's bounds, and its
    final state must refute `definition`. One execution that a tool checked
    proves that a situation is reachable; no search is needed for it.
    Return why the claim is not shown, or None."""
    path = kept / (witness_name(main, definition) + ".json")
    if not path.exists():
        return f"{path.name} is missing; run `make lifecycle-witnesses`"
    trace = json.loads(path.read_text())
    if trace.get("spec") != spec or trace.get("main") != main:
        return f"{path.name} is a trace of {trace.get('spec')} {trace.get('main')}"
    if not trace.get("steps") or "state" not in trace["steps"][-1]:
        return f"{path.name} has no final state"
    module = "witness_" + re.sub(r"\W", "_", path.stem)
    text = lifecycle_module(trace, module, constants=instance_constants(SPECS / spec, main), reaches=definition)
    passed, output = run_trace(quint, env, text, module)
    if passed:
        return None
    frames = [int(n) for n in re.findall(r"^\[Frame (\d+)\]", output, re.M)]
    at = failed_step(trace, max(frames) + 1) if frames else 0
    if at > len(trace["steps"]):
        return f"{path.name}: the final state is not the kept one, or it does not refute {definition}"
    return f"{path.name} is not an execution of {main}: the replay stopped at step {at}"


def validate_one(quint: pathlib.Path, env: dict, path: pathlib.Path) -> str | None:
    """Return why the model rejects the trace, or None when it allows it."""
    trace = json.loads(path.read_text())
    if trace.get("spec") != "lifecycle.qnt":
        raise TraceError(f"{path}: no validator for {trace.get('spec')}")
    check_recorded(path, trace)
    module = "trace_" + re.sub(r"\W", "_", path.stem)
    passed, output = run_trace(quint, env, lifecycle_module(trace, module), module)
    if passed:
        return None
    frames = [int(n) for n in re.findall(r"^\[Frame (\d+)\]", output, re.M)]
    if not frames:
        raise TraceError(f"{path}: quint did not run the trace:\n{output[:4000]}")
    i = failed_step(trace, max(frames) + 1)
    # The replay stopped at step i. Take the steps before it again, with the
    # state after them as an expectation: if that fails, the state differs;
    # if it holds, the model cannot take step i.
    differs = False
    if i > 1 and "state" in trace["steps"][i - 2]:
        holds, output = run_trace(quint, env, lifecycle_module(trace, module, upto=i - 1), module)
        differs = not holds
        if differs and "QNT508" not in output:
            raise TraceError(f"{path}: the first {i - 1} steps ran once and not twice:\n{output[:4000]}")
    if not differs and i > len(trace["steps"]):
        raise TraceError(f"{path}: the final comparison failed, but the final state holds")
    return rejection(trace, i, differs)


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
    gen.add_argument("--step", default="step", help="the step action to sample: step, or sampleStep for deeper executions")
    gen.add_argument("--name", help="file name of the trace(s), without .json")
    gen.add_argument("--out", type=pathlib.Path, required=True, help="directory for the trace files")
    gen.set_defaults(run=generate)
    wit = sub.add_parser("witnesses", help="write the trace that reaches each witness in specs/checks.json")
    wit.add_argument("--spec", default="lifecycle.qnt")
    wit.add_argument("--seed", default="0x5eed")
    wit.add_argument("--steps", type=int, default=60)
    wit.add_argument("--samples", type=int, default=200000, help="executions to sample at most")
    wit.add_argument("--out", type=pathlib.Path, default=REPO / "internal" / "archive" / "testdata" / "lifecycle")
    wit.add_argument("--only", action="append", help="write only the trace of this witness definition (repeatable)")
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
