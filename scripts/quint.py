#!/usr/bin/env python3
"""Check the Quint models in specs/ against the expectations in a manifest.

Every check names a model instance (a Quint module), one property and the
outcome it must have:

    pass       the property holds;
    violation  a counterexample exists: the check configuration removes a
               mechanism of the implementation, and the property must catch
               it, so that a passing model cannot pass vacuously;
    reachable  a counterexample exists for a property that claims a situation
               never happens: the situation is reachable, so the checks above
               do not hold only because the model cannot get there.

Each check runs on one or more backends, which give different guarantees:

    simulate   `quint run`: random executions. A pass means only that no
               sampled execution violated the property; it proves nothing.
    apalache   `quint verify`: bounded symbolic model checking. A pass covers
               every execution up to the given number of steps.
    tlc        `quint verify --backend tlc`: explicit-state model checking of
               every reachable state of the finite instance.
    trace      for `reachable` only: Quint replays the kept trace of the
               witness as an execution of the instance and requires that its
               final state is the situation. One checked execution proves
               that the situation is reachable, at a fraction of the cost of
               a search.

Quint comes from specs/package-lock.json (npm ci). Apalache, which also
provides the TLC that Quint runs, is a pinned release whose SHA-256 digest is
checked before it is unpacked into QUINT_HOME. Only the Python standard
library, Node.js (20 or later) and a Java runtime (17 or later) are needed.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import hashlib
import json
import os
import pathlib
import re
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request

from shard import shard_slice

APALACHE_URL = "https://github.com/apalache-mc/apalache/releases/download/v{version}/apalache.tgz"
BACKENDS = ("simulate", "apalache", "tlc", "trace")
# Where the kept witness traces of a model are, for the backend `trace`.
KEPT_TRACES = {"lifecycle.qnt": pathlib.Path(__file__).resolve().parent.parent / "internal" / "archive" / "testdata" / "lifecycle"}
EXPECTATIONS = ("pass", "violation", "reachable")
STATES_RE = re.compile(r"(\d[\d,]*) states generated, (\d[\d,]*) distinct states found")
TRACE_RE = re.compile(r"Trace length statistics: max=(\d+), min=(\d+)")
MIN_NODE_MAJOR = 20


@dataclasses.dataclass(frozen=True)
class Check:
    spec: str
    main: str
    properties: tuple[str, ...]
    expect: str
    backends: tuple[str, ...]
    steps: int
    note: str
    simulate_steps: int = 40
    simulate_step: str = "step"

    @property
    def label(self) -> str:
        return f"{self.main} {'+'.join(self.properties)}"


def parse_manifest(data: dict) -> list[Check]:
    """Validate a manifest and return its checks."""
    checks = []
    defaults = data.get("defaults", {})
    for i, item in enumerate(data.get("checks", [])):
        where = f"check {i}"
        props = item.get("property")
        if isinstance(props, str):
            props = [props]
        if not props or not all(isinstance(p, str) and re.fullmatch(r"\w+", p) for p in props):
            raise ValueError(f"{where}: property must name one or more definitions")
        expect = item.get("expect")
        if expect not in EXPECTATIONS:
            raise ValueError(f"{where}: expect must be one of {', '.join(EXPECTATIONS)}")
        if expect != "pass" and len(props) != 1:
            raise ValueError(f"{where}: a {expect} check must name exactly one property")
        backends = tuple(item.get("backends", defaults.get("backends", ["tlc"])))
        if not backends or any(b not in BACKENDS for b in backends):
            raise ValueError(f"{where}: backends must be a nonempty subset of {', '.join(BACKENDS)}")
        if expect != "pass" and "simulate" in backends:
            raise ValueError(f"{where}: random simulation cannot be relied on to find a {expect}")
        spec, main = item.get("spec"), item.get("main")
        if not isinstance(spec, str) or not spec.endswith(".qnt") or not isinstance(main, str):
            raise ValueError(f"{where}: spec must be a .qnt file and main a module name")
        if "trace" in backends and (expect != "reachable" or spec not in KEPT_TRACES):
            raise ValueError(f"{where}: the backend trace is for a reachable property of a model with kept traces")
        steps = int(item.get("steps", defaults.get("steps", 10)))
        simulate_steps = int(item.get("simulateSteps", defaults.get("simulateSteps", 40)))
        if steps < 1 or simulate_steps < 1:
            raise ValueError(f"{where}: steps and simulateSteps must be positive")
        checks.append(Check(spec, main, tuple(props), expect, backends, steps, item.get("note", ""),
                            simulate_steps, str(item.get("simulateStep", defaults.get("simulateStep", "step")))))
    if not checks:
        raise ValueError("manifest has no checks")
    return checks


def outcome_matches(backend: str, expect: str, returncode: int, output: str) -> bool:
    """Report whether a Quint run ended as the check expects.

    A violation must be a property violation: a deadlock, a type error or a
    crash of the tool is never the expected counterexample.
    """
    clean = "[ok] No violation found" in output
    if backend == "simulate":
        return expect == "pass" and returncode == 0 and clean
    if backend == "tlc":
        if expect == "pass":
            return returncode == 0 and clean and "Model checking completed. No error has been found." in output
        # "... is violated." or "... is violated by the initial state:".
        return (returncode != 0 and re.search(r"Error: Invariant \w+ is violated", output) is not None
                and "found a counterexample" in output)
    # Apalache.
    if expect == "pass":
        return returncode == 0 and clean
    return (returncode != 0 and re.search(r"state invariant \d+ violated", output) is not None
            and "found a counterexample" in output and "reached a deadlock" not in output)


def made_progress(backend: str, output: str) -> bool:
    """Report whether a passing run explored more than the initial state.

    Quint runs TLC with deadlock checking off, and its simulator reports
    success when no step is ever enabled, so a model whose steps are all
    disabled would otherwise pass. Apalache's bounded runs cannot tell; the
    same check's other backends do.
    """
    if backend == "simulate":
        trace = TRACE_RE.search(output)
        return trace is not None and int(trace.group(2)) > 1
    if backend == "tlc":
        states = STATES_RE.findall(output)
        return bool(states) and int(states[-1][1].replace(",", "")) > 1
    return True


def describe(backend: str, expect: str, check: Check, output: str) -> str:
    """Say what a matching outcome establishes, and what it does not."""
    states = STATES_RE.findall(output)
    counted = f", {states[-1][1]} distinct states" if states else ""
    if expect != "pass":
        what = "counterexample found" if expect == "violation" else "situation reached"
        return f"{what} ({backend}{counted})"
    if backend == "simulate":
        return f"no violation in random executions of {check.simulate_steps} steps (simulation, not a proof)"
    if backend == "apalache":
        return f"no violation in any execution of up to {check.steps} steps (bounded model checking)"
    return f"no violation in any reachable state{counted} (exhaustive model checking)"


def sha256_of(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def ensure_apalache(home: pathlib.Path, version: str, sha256: str) -> None:
    """Unpack the pinned Apalache release where Quint looks for it.

    The marker records the archive's digest and the digest of the jar it
    contained; the jar is hashed again on every run, so an unpacked copy that
    changed since is replaced.
    """
    dist = home / f"apalache-dist-{version}"
    marker = dist / ".sha256"
    jar = dist / "apalache" / "lib" / "apalache.jar"
    if jar.exists() and marker.exists():
        recorded = marker.read_text().split()
        if len(recorded) == 2 and recorded[0] == sha256 and recorded[1] == sha256_of(jar):
            return
    home.mkdir(parents=True, exist_ok=True)
    url = APALACHE_URL.format(version=version)
    print(f"downloading {url}", flush=True)
    with tempfile.TemporaryDirectory(dir=home) as tmp:
        archive = pathlib.Path(tmp) / "apalache.tgz"
        with archive.open("wb") as out, urllib.request.urlopen(url, timeout=300) as resp:
            while chunk := resp.read(1 << 20):
                out.write(chunk)
        got = sha256_of(archive)
        if got != sha256:
            raise SystemExit(f"apalache {version}: SHA-256 {got}, want {sha256}")
        staging = pathlib.Path(tmp) / "dist"
        with tarfile.open(archive) as tar:
            tar.extractall(staging, filter="data")
        staged_jar = staging / "apalache" / "lib" / "apalache.jar"
        if not staged_jar.exists():
            raise SystemExit(f"apalache {version}: archive lacks apalache/lib/apalache.jar")
        (staging / ".sha256").write_text(f"{sha256} {sha256_of(staged_jar)}\n")
        shutil.rmtree(dist, ignore_errors=True)
        os.replace(staging, dist)


def ensure_quint(specs: pathlib.Path, npm: str) -> pathlib.Path:
    """Install the Quint version that specs/package-lock.json pins."""
    quint = specs / "node_modules" / ".bin" / "quint"
    lock = specs / "package-lock.json"
    stamp = specs / "node_modules" / ".lock.sha256"
    want = sha256_of(lock)
    if not (quint.exists() and stamp.exists() and stamp.read_text().strip() == want):
        subprocess.run([npm, "ci", "--no-audit", "--no-fund", "--ignore-scripts"], cwd=specs, check=True)
        stamp.write_text(want + "\n")
    return quint


def check_node() -> str | None:
    """Return why the Node.js on PATH cannot run Quint, or None."""
    node = shutil.which("node")
    if node is None:
        return "no Node.js on PATH"
    out = subprocess.run([node, "--version"], capture_output=True, text=True).stdout.strip()
    match = re.fullmatch(r"v(\d+)\.\d+\.\d+", out)
    if match is None or int(match.group(1)) < MIN_NODE_MAJOR:
        return f"Quint needs Node.js {MIN_NODE_MAJOR} or later, found {out or 'nothing'}"
    return None


def run(cmd: list[str], cwd: pathlib.Path, env: dict[str, str], timeout: float) -> tuple[int | None, str]:
    """Run cmd in its own process group; on timeout kill the whole group (TLC
    and Apalache run in child JVMs) and return None as the status."""
    proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, start_new_session=True)
    try:
        output, _ = proc.communicate(timeout=timeout)
        return proc.returncode, output
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        output, _ = proc.communicate()
        return None, output


def free_port() -> int:
    """A free local port for this run's Apalache server. Quint uses that server
    for Apalache and also to translate a model to TLA+ for TLC; a fresh port
    keeps it from reusing a server another run left (another directory,
    another version)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def failure_output(output: str, tail: int = 80, around: int = 15) -> str:
    """What to show of a failed run: its last lines, and before them the
    lines around the first error, which a long counterexample or a Java
    stack trace would otherwise push out of the tail."""
    lines = output.splitlines()
    first = next((i for i, line in enumerate(lines) if re.search(r"error|exception|\[failure\]", line, re.I)), None)
    if first is None or first >= len(lines) - tail:
        return "\n".join(lines[-tail:])
    return "\n".join(lines[max(first - around, 0):first + around] + ["[...]"] + lines[-tail:])


MODULE_RE = re.compile(r"^module\s+(\w+)\s*\{", re.M)


def isolated(text: str, main: str) -> str:
    """The text of a model file with only the modules that `main` needs.

    A model file holds one module with the model and one small module for
    each instance. Quint's work before a check grows with the number of
    modules in the file: with 27 instances in lifecycle.qnt a check of nine
    states took 54 seconds, and 12 with only its own two modules. The modules
    are kept whole and in their order, so the check is of the same model.
    """
    starts = [(m.start(), m.group(1)) for m in MODULE_RE.finditer(text)]
    if main not in [name for _, name in starts]:
        raise ValueError(f"no module {main}")
    bodies = {name: text[start:(starts[i + 1][0] if i + 1 < len(starts) else len(text))]
              for i, (start, name) in enumerate(starts)}
    needed, todo = set(), [main]
    while todo:
        name = todo.pop()
        if name in needed:
            continue
        needed.add(name)
        todo += [other for other in bodies if other not in needed and re.search(r"\b" + re.escape(other) + r"\b", bodies[name])]
    return text[:starts[0][0]] + "".join(body for name, body in bodies.items() if name in needed)


def command(quint: pathlib.Path, backend: str, check: Check, seed: str, samples: int,
            port: int = 0, apalache_version: str = "", spec: str = "") -> list[str]:
    base = [str(quint)]
    if backend == "simulate":
        cmd = base + ["run", "--backend", "typescript", "--seed", seed, "--max-samples", str(samples),
                      "--max-steps", str(check.simulate_steps), "--step", check.simulate_step]
    else:
        # The pinned Apalache and a private server, also for TLC.
        cmd = base + ["verify", "--apalache-version", apalache_version,
                      "--server-endpoint", f"127.0.0.1:{port}"]
        if backend == "tlc":
            cmd += ["--backend", "tlc"]
        else:
            cmd += ["--max-steps", str(check.steps)]
    cmd += ["--main", check.main, spec or check.spec]
    if len(check.properties) == 1:
        cmd += ["--invariant", check.properties[0]]
    else:
        cmd += ["--invariants", *check.properties]
    return cmd


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("manifest", type=pathlib.Path, help="checks.json next to the .qnt files")
    parser.add_argument("--apalache-version", required=True)
    parser.add_argument("--apalache-sha256", required=True)
    parser.add_argument("--quint-home", type=pathlib.Path, required=True)
    parser.add_argument("--npm", default=os.environ.get("NPM", "npm"))
    parser.add_argument("--java", default=os.environ.get("JAVA", "java"),
                        help="Java 17 or later, for Apalache and the TLC that Quint runs")
    parser.add_argument("--backend", action="append", choices=BACKENDS, help="run only these backends")
    parser.add_argument("--only", help="run only checks whose module name contains this text")
    parser.add_argument("--spec", action="append", help="run only the checks of this .qnt file (repeatable)")
    parser.add_argument("--seed", default="0x5eed", help="simulation seed, for reproducible runs")
    parser.add_argument("--samples", type=int, default=2000, help="simulation samples per check")
    parser.add_argument("--timeout", type=float, default=1800, help="seconds allowed for one run")
    parser.add_argument("--jobs", type=int, default=1, help="checks to run at the same time")
    parser.add_argument("--shard", type=shard_slice, default=slice(None), metavar="I/N",
                        help="run shard I of N of the selected checks (one-based, round-robin)")
    args = parser.parse_args(argv)

    manifest = args.manifest.resolve()
    specs = manifest.parent
    checks = parse_manifest(json.loads(manifest.read_text()))
    if args.only:
        checks = [c for c in checks if args.only in c.main]
    if args.spec:
        checks = [c for c in checks if c.spec in args.spec]
    checks = checks[args.shard]
    if not checks:
        print("no check matches", file=sys.stderr)
        return 1
    if (problem := check_node()) is not None:
        print(problem, file=sys.stderr)
        return 1
    home = args.quint_home.resolve()
    ensure_apalache(home, args.apalache_version, args.apalache_sha256)
    quint = ensure_quint(specs, args.npm)
    env = dict(os.environ, QUINT_HOME=str(home))
    java = shutil.which(args.java)
    if java is None:
        print(f"no Java runtime at {args.java}", file=sys.stderr)
        return 1
    # Quint and Apalache run the `java` on PATH.
    env["PATH"] = os.pathsep.join([str(pathlib.Path(java).resolve().parent), env.get("PATH", "")])

    failed = []
    ran = 0
    for spec in sorted({c.spec for c in checks}):
        proc = subprocess.run([str(quint), "typecheck", spec], cwd=specs, env=env, capture_output=True, text=True)
        print(f"{'ok  ' if proc.returncode == 0 else 'FAIL'} typecheck {spec}", flush=True)
        if proc.returncode != 0:
            failed.append(f"typecheck {spec}")
            print(proc.stdout + proc.stderr, file=sys.stderr)
    def one(job: tuple[Check, str]) -> tuple[bool, str, str, str]:
        """Run one check on one backend: (ok, the line to print, the name of
        the run, the output to show when it failed)."""
        check, backend = job
        if backend == "trace":
            import spectrace  # scripts/spectrace.py imports this module
            start = time.monotonic()
            problem = spectrace.reaches_witness(quint, env, check.spec, check.main, check.properties[0], KEPT_TRACES[check.spec])
            ok = problem is None
            result = "situation reached (the kept trace is an execution of the instance and ends in it)" if ok else problem
            return ok, f"{check.label}: expected reachable, {result}, {time.monotonic() - start:.1f}s", f"{check.label} [trace]", ""
        # The whole file was type-checked above; the check runs on a copy
        # with the modules of this instance only, next to the file so
        # that its imports resolve.
        with tempfile.NamedTemporaryFile("w", dir=specs, prefix=".check-", suffix=".qnt", delete=False) as f:
            f.write(isolated((specs / check.spec).read_text(), check.main))
            copy = pathlib.Path(f.name)
        cmd = command(quint, backend, check, args.seed, args.samples, free_port(), args.apalache_version, copy.name)
        start = time.monotonic()
        try:
            status, output = run(cmd, specs, env, args.timeout)
        finally:
            copy.unlink()
        seconds = time.monotonic() - start
        if status is None:
            ok, result = False, f"timed out after {args.timeout:.0f}s ({backend})"
        elif not outcome_matches(backend, check.expect, status, output):
            ok, result = False, f"did not end as expected ({backend})"
        elif check.expect == "pass" and not made_progress(backend, output):
            ok, result = False, f"passed without taking a step ({backend})"
        else:
            ok, result = True, describe(backend, check.expect, check, output)
        return (ok, f"{check.label}: expected {check.expect}, {result}, {seconds:.1f}s", f"{check.label} [{backend}]",
                "" if ok else failure_output(output))

    # Apalache's server, which Quint starts for a check on TLC too, creates
    # this directory when it is missing, and two servers that start at the
    # same time fail on it ("Could not find or create directory").
    (specs / "_apalache-out" / "server").mkdir(parents=True, exist_ok=True)
    jobs = [(check, backend) for check in checks for backend in check.backends
            if not args.backend or backend in args.backend]
    # The runs are independent processes; their results are printed in the
    # order of the manifest. Most of a small check is the start of Quint and
    # of the Java machine, which several runs can do at the same time.
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(args.jobs, 1)) as pool:
        for ok, line, name, output in pool.map(one, jobs):
            ran += 1
            print(f"{'ok  ' if ok else 'FAIL'} {line}", flush=True)
            if not ok:
                failed.append(name)
                if output:
                    print(output, file=sys.stderr)
    if ran == 0:
        print("no check ran: the filters exclude every backend of the selected checks", file=sys.stderr)
        return 1
    if failed:
        print(f"unexpected Quint outcome: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
