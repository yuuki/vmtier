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

Quint comes from specs/package-lock.json (npm ci). Apalache, which also
provides the TLC that Quint runs, is a pinned release whose SHA-256 digest is
checked before it is unpacked into QUINT_HOME. Only the Python standard
library, Node.js and a Java runtime (17 or later) are needed.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import os
import pathlib
import re
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request

APALACHE_URL = "https://github.com/apalache-mc/apalache/releases/download/v{version}/apalache.tgz"
BACKENDS = ("simulate", "apalache", "tlc")
EXPECTATIONS = ("pass", "violation", "reachable")
STATES_RE = re.compile(r"(\d[\d,]*) states generated, (\d[\d,]*) distinct states found")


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
        steps = int(item.get("steps", defaults.get("steps", 10)))
        simulate_steps = int(item.get("simulateSteps", defaults.get("simulateSteps", 40)))
        if steps < 1 or simulate_steps < 1:
            raise ValueError(f"{where}: steps and simulateSteps must be positive")
        checks.append(Check(spec, main, tuple(props), expect, backends, steps, item.get("note", ""),
                            simulate_steps))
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
        return (returncode != 0 and re.search(r"Error: Invariant \w+ is violated\.", output) is not None
                and "found a counterexample" in output)
    # Apalache.
    if expect == "pass":
        return returncode == 0 and clean
    return (returncode != 0 and re.search(r"state invariant \d+ violated", output) is not None
            and "found a counterexample" in output and "reached a deadlock" not in output)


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
    """Unpack the pinned Apalache release where Quint looks for it."""
    dist = home / f"apalache-dist-{version}"
    marker = dist / ".sha256"
    if (dist / "apalache" / "lib" / "apalache.jar").exists() and marker.exists() \
            and marker.read_text().strip() == sha256:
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
        if not (staging / "apalache" / "lib" / "apalache.jar").exists():
            raise SystemExit(f"apalache {version}: archive lacks apalache/lib/apalache.jar")
        (staging / ".sha256").write_text(sha256 + "\n")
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


def free_port() -> int:
    """A free local port for this run's Apalache server, so that a server
    left by another run (another directory, another version) is never reused."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def command(quint: pathlib.Path, backend: str, check: Check, seed: str, samples: int,
            port: int = 0, apalache_version: str = "") -> list[str]:
    base = [str(quint)]
    if backend == "simulate":
        cmd = base + ["run", "--backend", "typescript", "--seed", seed, "--max-samples", str(samples),
                      "--max-steps", str(check.simulate_steps)]
    else:
        # The pinned Apalache, also for TLC, whatever Quint's default is.
        cmd = base + ["verify", "--apalache-version", apalache_version]
        if backend == "tlc":
            cmd += ["--backend", "tlc"]
        else:
            cmd += ["--max-steps", str(check.steps), "--server-endpoint", f"127.0.0.1:{port}"]
    cmd += ["--main", check.main, check.spec]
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
    parser.add_argument("--seed", default="0x5eed", help="simulation seed, for reproducible runs")
    parser.add_argument("--samples", type=int, default=2000, help="simulation samples per check")
    args = parser.parse_args(argv)

    manifest = args.manifest.resolve()
    specs = manifest.parent
    checks = parse_manifest(json.loads(manifest.read_text()))
    if args.only:
        checks = [c for c in checks if args.only in c.main]
    if not checks:
        print("no check matches", file=sys.stderr)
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
    for spec in sorted({c.spec for c in checks}):
        proc = subprocess.run([str(quint), "typecheck", spec], cwd=specs, env=env, capture_output=True, text=True)
        print(f"{'ok  ' if proc.returncode == 0 else 'FAIL'} typecheck {spec}", flush=True)
        if proc.returncode != 0:
            failed.append(f"typecheck {spec}")
            print(proc.stdout + proc.stderr, file=sys.stderr)
    for check in checks:
        for backend in check.backends:
            if args.backend and backend not in args.backend:
                continue
            cmd = command(quint, backend, check, args.seed, args.samples, free_port(), args.apalache_version)
            start = time.monotonic()
            proc = subprocess.run(cmd, cwd=specs, env=env, capture_output=True, text=True)
            seconds = time.monotonic() - start
            output = proc.stdout + proc.stderr
            ok = outcome_matches(backend, check.expect, proc.returncode, output)
            result = describe(backend, check.expect, check, output) if ok else f"did not end as expected ({backend})"
            print(f"{'ok  ' if ok else 'FAIL'} {check.label}: expected {check.expect}, {result}, {seconds:.1f}s",
                  flush=True)
            if not ok:
                failed.append(f"{check.label} [{backend}]")
                print("\n".join(output.splitlines()[-80:]), file=sys.stderr)
    if failed:
        print(f"unexpected Quint outcome: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
