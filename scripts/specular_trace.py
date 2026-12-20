#!/usr/bin/env python3
"""Check recorded runs of the Go code against the TLA+ publication model.

The simulation tests of internal/archive record what the code did as a trace
of specs/lifecycle.qnt (internal/simtest/trace.go): one step for every call
on the catalog or the object store, with the state that the test observed
after it. scripts/spectrace.py checks such a run against the Quint model.
This module checks the same run against spec/VmtierPublication.tla, which
the code otherwise never runs against (docs/specular.md):

    convert   a recorded run to the event lines that Specular reads
              (NDJSON, one observation of the model's variables per call)

    check     ask TLC whether the canonical model has a behavior that passes
              through the observations in order
              (spec/specular/VmtierPublicationTrace.tla)

What a result means. "accepted": TLC found a behavior of the canonical Next
whose observed variables equal the run's, observation by observation, and no
canonical invariant or action property failed on any state it explored on
the way. That is a tested run, not a verified program: it says nothing about
runs that were not recorded. "rejected at step n": no behavior of the model
shows the state after call n; the code or the model is wrong, or the model
has no step for what the code did. "violates P": a behavior that follows the
run breaks the canonical property P.

No AI and no network are used, apart from the pinned tla2tools.jar that
scripts/tlc.py also downloads. Only the Python standard library and Java
(11 or later) are needed.
"""

from __future__ import annotations

import hashlib
import json
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import tlc as tlc_runner  # noqa: E402  (scripts/tlc.py)

REPO = pathlib.Path(__file__).resolve().parent.parent
CANONICAL = REPO / "spec" / "VmtierPublication.tla"
IMPL_SPEC = REPO / "spec" / "specular" / "VmtierPublicationImpl.tla"
TRACE_SPEC = REPO / "spec" / "specular" / "VmtierPublicationTrace.tla"
DATA_MODULE = "VmtierTraceData"

# Steps of specs/lifecycle.qnt after which a key is first in the ledger.
RECORD_STEPS = ("archRecord", "compRecord", "bfRecord")
LEDGER_STATES = {"Pending": "pending", "Retired": "retired", "Deleting": "deleting"}
# The canonical safety properties. Those of the lease are checked only on a
# run that has the lease: a run on the SQLite catalog is checked with
# FencePublication = FALSE, as VmtierPublication_NoFencingCatalog.cfg is.
INVARIANTS = ("TypeOK", "CoverageContiguous", "GenerationCounts", "ReferencedObjectsVerified",
              "PublishedKeysUnrecorded", "StoredObjectsAccounted", "MultipartUploadsAccounted", "TokensUnique")
LEASE_INVARIANTS = ("MonotoneFencing",)
PROPERTIES = ("WindowsAppendOnly", "ReferencedObjectsImmutable")
LEASE_PROPERTIES = ("PublicationAuthorized", "ReplayMatchesDigest")

REACHED_RE = re.compile(r'<<"reached", (\d+)>>')
VIOLATION_RE = re.compile(r"Error: (?:Invariant|Action property) (\w+) is violated")


class TraceError(Exception):
    """A run that this module cannot project onto the model."""


def sha256_of(path: pathlib.Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ---------------------------------------------------------------------------
# A recorded run -> observations of the model's variables


def attempt_of(key: int | str) -> int:
    """The attempt of an object key of the life-cycle model: attempt a
    stores its index under key 2a-1 and its payload under key 2a."""
    return (int(key) + 1) // 2


def process_of(step: dict, archivers: int, lease: bool, compactor: int) -> int:
    """The archiver of the TLA+ model that stands for the process of a step.

    The TLA+ model has archivers only; each has one attempt in progress. On
    a run with the lease the compactor is the archiver process that holds
    the lease for its pass. On a run without it, the compactor and the
    backfiller of the one owner process are two more archivers."""
    name = step["name"]
    if name.startswith("arch") or name.startswith("lease"):
        return int(step.get("who") or 1)
    if name.startswith("comp"):
        return compactor if lease else archivers + 1
    if name.startswith("bf"):
        if lease:
            raise TraceError("a backfill under the lease has no projection")
        return archivers + 2
    return 0


def observe(state: dict, keys: dict[int, int], lease: bool) -> dict:
    """Project a recorded state onto the variables of VmtierPublication.

    An attempt of the code has two objects and two ledger records; the
    model has one of each. The index object stands for the pair: the pair is
    absent until the index is stored, "good" when both objects hold the
    right bytes, "corrupt" otherwise, and "present" while the collector,
    which deletes the two objects one by one, holds the key."""
    ledger_of: dict[int, set[str]] = {}
    for key, rec in state.get("ledger", {}).items():
        ledger_of.setdefault(attempt_of(key), set()).add(rec)
    objects = state.get("objects", {})
    mpu = state.get("mpu", {})
    uploads = {int(k) for k in state.get("uploads", [])}
    out = {"gen": state["generation"], "cov": state["coverage"], "start": state["start"],
           "windows": sorted([w["lo"], w["hi"], keys[w["att"]]] for w in state["windows"]),
           "ledger": [], "upload": [], "mpu": [], "obj": []}
    for attempt, _ in sorted(keys.items(), key=lambda item: item[1]):
        index, payload = 2 * attempt - 1, 2 * attempt
        recs = ledger_of.get(attempt, set())
        # A record of the pair is consumed, retired and claimed with the
        # other, except by the collector, whose claim and whose forgetting
        # can take one record of a pair. A pair that is not whole can no
        # longer be published: it is "deleting" until both records are gone.
        both = [state.get("ledger", {}).get(str(k)) for k in (index, payload)]
        if not recs:
            ledger = "none"
        elif both[0] == both[1] and both[0] in ("Pending", "Retired"):
            ledger = LEDGER_STATES[both[0]]
        else:
            ledger = "deleting"
        if str(payload) in mpu or payload in uploads:
            raise TraceError(f"key {payload}: a multipart upload of a payload has no projection")
        if str(index) not in objects:
            obj = "absent"
        elif ledger == "deleting":
            obj = "present"
        elif objects[str(index)] == "Good" and objects.get(str(payload)) == "Good":
            obj = "good"
        else:
            obj = "corrupt"
        parts = mpu.get(str(index))
        out["ledger"].append(ledger)
        out["upload"].append(index in uploads)
        out["mpu"].append("none" if parts is None else "created" if parts == 0 else "parts")
        out["obj"].append(obj)
    if lease:
        row = state["lease"]
        out.update(owner=row["owner"], token=row["token"], live=bool(row["live"]),
                   held=[state["held"][a] for a in sorted(state["held"], key=int)])
    for kind, used in (("an object", objects), ("an upload", mpu)):
        for key in used:
            if attempt_of(key) not in keys:
                raise TraceError(f"key {key} has {kind} and was never in the ledger")
    return out


def holds_key(pc: str) -> bool:
    """Whether a process at this program counter has recorded the keys of
    its attempt and has not ended it."""
    return pc.split("/")[0][1:] in ("Recorded", "PutData", "PutIndex", "GotData", "GotIndex")


def active_keys(state: dict, step: int, attempts: list[dict], processes: int, archivers: int, lease: bool,
                compactor: int) -> list[int]:
    """For every archiver of the model, the key of the attempt that its
    process has in progress after call `step`, or 0."""
    out = [0] * processes
    def latest(process: int, replaces: bool) -> int:
        mine = [a["key"] for a in attempts if a["starter"] == process and a["replaces"] == replaces
                and a["step"] <= step]
        if not mine:
            # The model records the key when an attempt starts.
            raise TraceError(f"call {step}: archiver {process} is past the record of its keys, "
                             "and the ledger never had a key of it")
        return max(mine)
    for name, pc in state["arch"].items():
        if holds_key(pc):
            out[int(name) - 1] = latest(int(name), False)
    for pc, process in ((state["comp"]["pc"], compactor if lease else archivers + 1),
                        (state["bf"]["pc"], archivers + 2)):
        if holds_key(pc):
            if process > processes or out[process - 1]:
                raise TraceError("a process with two attempts in progress has no projection")
            out[process - 1] = latest(process, True)
    return out


def project(trace: dict) -> dict:
    """The observations of a recorded run, as `convert` writes them."""
    if trace.get("spec") != "lifecycle.qnt" or not trace.get("steps"):
        raise TraceError("not a trace of specs/lifecycle.qnt")
    # Several calls that one timeout failed share the state after the last
    # of them (scripts/spectrace.py, check_recorded): each takes that state.
    steps, following = [], None
    for i, step in reversed(list(enumerate(trace["steps"], 1))):
        if "state" not in step:
            if following is None or step.get("outcome") != "fail":
                raise TraceError(f"step {i} has no observed state")
            step = {**step, "state": following}
        following = step["state"]
        steps.insert(0, step)
    lease = bool(trace.get("params", {}).get("LEASE")) or any("lease" in s["state"] for s in steps)
    archivers = max(len(s["state"]["arch"]) for s in steps)
    # Attempts get the keys 1, 2, ... of the model in the order in which the
    # ledger first holds them: the model numbers attempts as it records them.
    keys: dict[int, int] = {}
    attempts = []
    compactor = 1
    processes = archivers if lease else archivers + 2
    for i, step in enumerate(steps):
        if step["name"] == "compLoad" and step.get("who"):
            compactor = int(step["who"])
        new = sorted({attempt_of(k) for k in step["state"].get("ledger", {})} - set(keys))
        if not new:
            continue
        if len(new) > 1 or step["name"] not in RECORD_STEPS:
            raise TraceError(f"step {i + 1} ({step['name']}): the ledger gains the attempts {new}")
        keys[new[0]] = len(keys) + 1
        attempts.append({"key": keys[new[0]], "attempt": new[0], "step": i + 1,
                         "starter": process_of(step, archivers, lease, compactor),
                         "replaces": not step["name"].startswith("arch")})
    for step in steps:
        for window in step["state"]["windows"]:
            if window["att"] not in keys:
                raise TraceError(f"attempt {window['att']} is published and was never in the ledger")
    events = []
    # The keys that the collector deleted in its batch and will forget: the
    # index key of an attempt after a deletion of it that succeeded. The
    # recorded state before a deletion names its key (gc.next).
    gcdel: set[int] = set()
    for i, step in enumerate(steps):
        if step["name"] == "gcDelete" and step.get("outcome") in ("ok", "lost") and i > 0:
            key = steps[i - 1]["state"]["gc"].get("next")
            if key and int(key) % 2 == 1 and attempt_of(key) in keys:
                gcdel.add(keys[attempt_of(key)])
        elif step["name"] in ("gcForget", "gcClaim", "gcCrash"):
            gcdel = set()
        state = observe(step["state"], keys, lease)
        state["gcdel"] = sorted(gcdel)
        state["active"] = active_keys(step["state"], i + 1, attempts, processes, archivers, lease, compactor)
        events.append({"step": i + 1, "name": step["name"],
                       "nid": process_of(step, archivers, lease, compactor),
                       **({"outcome": step["outcome"]} if step.get("outcome") else {}),
                       "state": state})
    states = [e["state"] for e in events]
    config = {
        "source": trace.get("source", ""), "seed": trace.get("seed", ""), "main": trace.get("main", ""),
        "params": trace.get("params", {}), "lease": lease, "archivers": processes, "attempts": attempts,
        "multipart": any("created" in s["mpu"] or "parts" in s["mpu"] or any(s["upload"]) for s in states),
        # The windows that the run could archive: an attempt for a window
        # that never was published shows in no state.
        "windows": max([1, trace.get("params", {}).get("NUM_WINDOWS", 1)] + [s["cov"] for s in states]
                       + [w[1] for s in states for w in s["windows"]]),
        "tokens": max([0] + [max([s["token"]] + s["held"]) for s in states]) if lease else processes,
        "expiries": sum(1 for s in steps if s["name"] == "leaseExpire"),
        "lost": sum(1 for s in steps if s.get("outcome") == "lost"),
    }
    return {"config": config, "events": events}


def write_ndjson(path: pathlib.Path, projected: dict) -> None:
    """Write the observations as Specular's event lines. `ts` is the number
    of the call: the simulation has a virtual clock, and the order of the
    lines is the order in which the calls took effect."""
    lines = [json.dumps({"tag": "config", "ts": 0, "config": projected["config"]}, sort_keys=True)]
    for event in projected["events"]:
        lines.append(json.dumps({"tag": "trace", "ts": event["step"], "event": event}, sort_keys=True))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


def read_ndjson(path: pathlib.Path) -> dict:
    config, events = None, []
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if not line.strip():
            continue
        row = json.loads(line)
        if row.get("tag") == "config":
            config = row["config"]
        elif row.get("tag") == "trace":
            events.append(row["event"])
        else:
            raise TraceError(f"{path}:{number}: a line without the tag config or trace")
    if config is None or not events:
        raise TraceError(f"{path}: no config line or no event")
    return {"config": config, "events": events}


def load(path: pathlib.Path) -> dict:
    """Observations from a recorded run (.json) or from event lines (.ndjson)."""
    if path.suffix == ".ndjson":
        return read_ndjson(path)
    return project(json.loads(path.read_text()))


# ---------------------------------------------------------------------------
# Observations -> a TLC run


def tla(value) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, (list, tuple)):
        return "<<" + ", ".join(tla(v) for v in value) + ">>"
    raise TraceError(f"no TLA+ form of {value!r}")


def observation_tla(state: dict, lease: bool) -> str:
    fields = [f"gen |-> {state['gen']}", f"cov |-> {state['cov']}", f"start |-> {state['start']}",
              "windows |-> {" + ", ".join(tla(w) for w in state["windows"]) + "}",
              f"ledger |-> {tla(state['ledger'])}", f"upload |-> {tla(state['upload'])}",
              f"mpu |-> {tla(state['mpu'])}", f"obj |-> {tla(state['obj'])}",
              "gcdel |-> {" + ", ".join(str(k) for k in state.get("gcdel", [])) + "}",
              f"active |-> {tla(state['active'])}"]
    if lease:
        fields += [f"owner |-> {state['owner']}", f"token |-> {state['token']}",
                   f"live |-> {tla(state['live'])}", f"held |-> {tla(state['held'])}"]
    return "[" + ", ".join(fields) + "]"


def observations(projected: dict) -> tuple[list[dict], list[int]]:
    """The distinct observations in order, the first being the empty state,
    and for each the number of the first call that shows it."""
    config = projected["config"]
    n = len(config["attempts"])
    empty = {"gen": 0, "cov": 0, "start": 0, "windows": [], "ledger": ["none"] * n,
             "upload": [False] * n, "mpu": ["none"] * n, "obj": ["absent"] * n, "gcdel": [],
             "active": [0] * config["archivers"]}
    if config["lease"]:
        empty.update(owner=0, token=0, live=False, held=[0] * config["archivers"])
    out, first = [empty], [0]
    for event in projected["events"]:
        if event["state"] != out[-1]:
            out.append(event["state"])
            first.append(event["step"])
    return out, first


def data_module(projected: dict, batch: bool = False, locate: bool = False) -> str:
    config = projected["config"]
    obs, _ = observations(projected)
    starters = [a["starter"] for a in config["attempts"]]
    replaces = [a["replaces"] for a in config["attempts"]]
    rows = ",\n    ".join(observation_tla(o, config["lease"]) for o in obs)
    return "\n".join([
        f"---- MODULE {DATA_MODULE} ----",
        "\\* Generated by scripts/specular_trace.py from a recorded run. Do not edit.",
        f"\\* source {config['source']} seed {config['seed']}",
        f"HasLease == {tla(config['lease'])}",
        f"Starter == {tla(starters)}",
        f"Replaces == {tla(replaces)}",
        f"Upto == {len(obs)}",
        f"Locate == {tla(locate)}",
        f"Derived == {tla(batch)}",
        "Observations == <<\n    " + rows + "\n>>",
        "====", ""])


def trace_config(projected: dict) -> str:
    """The TLC configuration of one run: the switches of the code as in
    VmtierPublication.cfg, and bounds just large enough for the run."""
    config = projected["config"]
    lease = config["lease"]
    n = config["archivers"]
    constants = {
        "Archivers": "{" + ", ".join(str(i) for i in range(1, n + 1)) + "}",
        "Streams": "{s1}",
        "NumWindows": config["windows"],
        "MaxAttempts": len(config["attempts"]),
        "FreshKeys": "TRUE", "ReadBack": "TRUE",
        # The SQLite catalog has no lease (spec/README.md, "Not modeled").
        "FencePublication": tla(lease), "CheckExpiry": "TRUE", "CheckDigest": "TRUE",
        "Ledger": "TRUE", "CheckPending": "TRUE", "Retain": "TRUE", "RecordRetired": "TRUE",
        "Collect": "TRUE", "Compact": "TRUE", "Backfill": "TRUE",
        "Multipart": tla(config["multipart"]), "RecordUpload": "TRUE",
        "MaxTokens": max(1, config["tokens"]),
        "TTL": 1,
        # One tick for every expiry of the run; without the lease, one for
        # every process that becomes a leader after the first.
        "MaxTime": config["expiries"] + 1 if lease else n - 1,
        "MaxLostReplies": config["lost"],
        "NoOwner": "NoOwner", "Absent": "Absent", "Corrupt": "Corrupt",
    }
    invariants = INVARIANTS + (LEASE_INVARIANTS if lease else ())
    properties = PROPERTIES + (LEASE_PROPERTIES if lease else ())
    lines = ["\\* Generated by scripts/specular_trace.py. Do not edit.", "SPECIFICATION TraceSpec", "CONSTANTS"]
    lines += [f"    {name} = {value}" for name, value in constants.items()]
    lines += ["INVARIANTS", "    TraceUnfinished"] + [f"    {name}" for name in invariants]
    lines += ["PROPERTIES"] + [f"    {name}" for name in properties]
    return "\n".join(lines) + "\n"


def run_tlc(java: str, jar: pathlib.Path, work: pathlib.Path, workers: str, heap: str) -> tuple[int, str, float]:
    with tempfile.TemporaryDirectory(prefix="tlc-") as metadir:
        cmd = [java, "-XX:+UseParallelGC", f"-Xmx{heap}", "-cp", str(jar), "tlc2.TLC", "-workers", workers,
               "-deadlock", "-cleanup", "-metadir", metadir, "-config", "Trace.cfg", TRACE_SPEC.name]
        start = time.monotonic()
        proc = subprocess.run(cmd, cwd=work, capture_output=True, text=True)
        return proc.returncode, proc.stdout + proc.stderr, time.monotonic() - start


def outcome_of(returncode: int, output: str) -> tuple[str, str]:
    """("accepted" | "rejected" | "violation" | "error", detail)."""
    match = VIOLATION_RE.search(output)
    if match:
        return ("accepted", "") if match.group(1) == "TraceUnfinished" else ("violation", match.group(1))
    if returncode == 0 and tlc_runner.PASS_MESSAGE in output:
        return "rejected", ""
    return "error", "\n".join(output.splitlines()[-40:])


def prepare(work: pathlib.Path, projected: dict, batch: bool = False, locate: bool = False) -> None:
    work.mkdir(parents=True, exist_ok=True)
    # The canonical module is copied byte for byte; TLC reads the modules of
    # one directory.
    shutil.copyfile(CANONICAL, work / CANONICAL.name)
    shutil.copyfile(IMPL_SPEC, work / IMPL_SPEC.name)
    shutil.copyfile(TRACE_SPEC, work / TRACE_SPEC.name)
    (work / (DATA_MODULE + ".tla")).write_text(data_module(projected, batch, locate))
    (work / "Trace.cfg").write_text(trace_config(projected))


def check(projected: dict, work: pathlib.Path, java: str, jar: pathlib.Path,
          workers: str = "auto", heap: str = "4g") -> dict:
    """Check one run, first against the canonical steps alone and, when
    they have no behavior for it, with the batch collector's added step
    (`model` says which accepted it). For a rejected run the result names
    the call after which no behavior of the model shows the code's state."""
    obs, first = observations(projected)
    result = {"observations": len(obs), "steps": len(projected["events"]), "seconds": 0.0}
    for model, batch in (("canonical", False), ("derived", True)):
        prepare(work, projected, batch=batch)
        code, output, seconds = run_tlc(java, jar, work, workers, heap)
        outcome, detail = outcome_of(code, output)
        states = tlc_runner.STATES_RE.findall(output)
        result.update(outcome=outcome, detail=detail, model=model, seconds=round(result["seconds"] + seconds, 1),
                      states=int(states[-1][1].replace(",", "")) if states else None)
        (work / f"tlc-{model}.out").write_text(output)
        if outcome != "rejected":
            return result
    # The furthest observation that a behavior reaches, from the lines that
    # the trace specification prints. Observation 1 is the initial state.
    prepare(work, projected, batch=True, locate=True)
    _, output, seconds = run_tlc(java, jar, work, workers, heap)
    result["seconds"] = round(result["seconds"] + seconds, 1)
    low = max([1] + [int(n) for n in REACHED_RE.findall(output)])
    prepare(work, projected, batch=True)
    step = first[low]  # the observation after observation `low`, counted from 1
    event = projected["events"][step - 1]
    result.update(step=step, event=event["name"] + (" " + event["outcome"] if event.get("outcome") else ""),
                  before=obs[low - 1], after=obs[low])
    return result


# ---------------------------------------------------------------------------
# Negative controls: a run with a defect written into its observations


def _states_from(projected: dict, index: int) -> list[dict]:
    return [e["state"] for e in projected["events"][index:]]


def _first(projected: dict, test) -> int | None:
    previous = None
    for i, event in enumerate(projected["events"]):
        if test(previous, event["state"]):
            return i
        previous = event["state"]
    return None


def tamper_published_corrupt(p: dict) -> bool:
    """A published window references an object with wrong bytes."""
    i = _first(p, lambda _, s: bool(s["windows"]))
    if i is None:
        return False
    key = p["events"][i]["state"]["windows"][0][2]
    for s in _states_from(p, i):
        if any(w[2] == key for w in s["windows"]):
            s["obj"][key - 1] = "corrupt"
    return True


def tamper_published_claimed(p: dict) -> bool:
    """The collector holds the key of a published window."""
    i = _first(p, lambda _, s: bool(s["windows"]))
    if i is None:
        return False
    key = p["events"][i]["state"]["windows"][0][2]
    for s in _states_from(p, i):
        if any(w[2] == key for w in s["windows"]):
            s["ledger"][key - 1] = "deleting"
    return True


def tamper_coverage_without_window(p: dict) -> bool:
    """Coverage advances past the published windows."""
    i = _first(p, lambda before, s: before is not None and s["cov"] > before["cov"])
    if i is None:
        return False
    for s in _states_from(p, i):
        s["cov"] += 1
    p["config"]["windows"] += 1
    return True


def tamper_generation_skips(p: dict) -> bool:
    """One commit advances the generation by two."""
    i = _first(p, lambda before, s: before is not None and s["gen"] > before["gen"])
    if i is None:
        return False
    for s in _states_from(p, i):
        s["gen"] += 1
    return True


def tamper_forgotten_without_deletion(p: dict) -> bool:
    """The collector forgets a key whose object it never deleted."""
    for k in range(len(p["config"]["attempts"])):
        claimed = _first(p, lambda before, s: before is not None and before["obj"][k] in ("good", "corrupt")
                         and s["ledger"][k] == "deleting")
        if claimed is None:
            continue
        states = _states_from(p, claimed)
        if not any(s["ledger"][k] == "none" for s in states):
            continue
        for s in states:
            s["obj"][k] = "present" if s["ledger"][k] == "deleting" else "good"
            s["gcdel"] = [key for key in s["gcdel"] if key != k + 1]
        return True
    return False


def tamper_token_not_fresh(p: dict) -> bool:
    """A second acquisition of the lease gets the token of the first."""
    if not p["config"]["lease"]:
        return False
    i = _first(p, lambda before, s: before is not None and s["token"] > before["token"] and before["token"] > 0)
    if i is None:
        return False
    token = p["events"][i]["state"]["token"]
    for s in _states_from(p, i):
        s["token"] -= 1 if s["token"] >= token else 0
        s["held"] = [h - 1 if h >= token else h for h in s["held"]]
    return True


def tamper_lease_stolen(p: dict) -> bool:
    """An archiver takes a lease that another one holds and that is live."""
    if not p["config"]["lease"]:
        return False
    i = _first(p, lambda before, s: before is not None and before["live"] and s["live"]
               and before["owner"] == s["owner"] != 0)
    if i is None or p["config"]["archivers"] < 2:
        return False
    state = p["events"][i]["state"]
    thief = 1 if state["owner"] != 1 else 2
    token = state["token"] + 1
    for s in _states_from(p, i):
        s.update(owner=thief, token=max(s["token"], token), live=True)
        s["held"][thief - 1] = token
    p["config"]["tokens"] = max(p["config"]["tokens"], token) + 1
    return True


TAMPERS = {
    "published-corrupt": tamper_published_corrupt,
    "published-claimed": tamper_published_claimed,
    "coverage-without-window": tamper_coverage_without_window,
    "generation-skips": tamper_generation_skips,
    "forgotten-without-deletion": tamper_forgotten_without_deletion,
    "token-not-fresh": tamper_token_not_fresh,
    "lease-stolen": tamper_lease_stolen,
}


def tampered(projected: dict, name: str) -> dict | None:
    """A copy of the observations with the defect `name`, or None when the
    run has no place for it."""
    copy = json.loads(json.dumps(projected))
    return copy if TAMPERS[name](copy) else None
