#!/usr/bin/env python3
"""Check and render the property registry, specs/properties.json.

The registry is the one list of the properties that vmtier must satisfy. It
adds no second copy of what other files already hold: for every property it
only names where the formal statement, the code and the tests are. This
script checks that every name it uses exists:

    check    every formal statement is defined in its model and is checked
             (a Quint definition must be covered by specs/checks.json, a TLA+
             definition by a .cfg file, a Lean theorem must exist); every
             code symbol and Go test exists; every property identifier in the
             Go tests and in specs/mutants.json is in the registry; every
             mutant's model variant is a `violation` check of
             specs/checks.json; docs/properties.md is up to date.
    render   write docs/properties.md from the registry.

It checks references, not the properties themselves: the tools named in the
registry do that (`make test-quint`, `make test-tla`, `make test-lean`,
`make test-veil`, `go test`, `make test-mutation`).
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys

REPO = pathlib.Path(__file__).resolve().parent.parent
CLASSES = ("safety", "invariant", "liveness", "refinement")
STATUSES = ("checked", "tested", "unverified")
METHODS = {
    "model-checking": "model checking of a finite instance (TLC, Apalache)",
    "proof": "Lean proof, checked by the Lean kernel",
    "inductive": "inductive invariant for any number of keys (Veil); each condition is a theorem checked by the Lean kernel",
    "mbt": "model-based test: traces of the model replayed against the code",
    "dst": "deterministic simulation of the code with injected faults",
    "trace-validation": "recorded executions of the code checked against the model",
    "mutation": "a deliberate defect in the code or the model is detected",
    "crash-test": "a real process killed with SIGKILL, then recovery",
    "unit-test": "Go test of chosen executions",
}
# The tests that apply each method of the life-cycle path: a property that
# lists the method names one of them. The simulation has a test for the
# directory store, one for the S3 endpoint with multipart uploads and one
# for the PostgreSQL catalog with the archiver lease.
SIMULATIONS = ("TestLifecycleSimulation", "TestLifecycleSimulationMultipart", "TestLifecycleSimulationLease")
METHOD_TESTS = {
    "mbt": ("TestLifecycleTraces",),
    "dst": SIMULATIONS,
    "trace-validation": SIMULATIONS,
    "crash-test": ("TestLifecycleProcessCrash",),
}
# The simulation on the S3 endpoint is the only one with multipart uploads:
# a property whose Quint statement names such an instance must name it.
MULTIPART_SIMULATION = "TestLifecycleSimulationMultipart"
# The same for the archiver lease and the simulation on PostgreSQL.
LEASE_SIMULATION = "TestLifecycleSimulationLease"
# The properties of the archiver lease hold for no reason in an instance
# without the lease, so their Quint statement must name one that has it.
LEASE_PREFIX = "S-LEASE-"
ID_RE = re.compile(r"^[SLRT]-[A-Z]+-\d+$")
GO_PROPERTY_RE = re.compile(r'"([SLRT]-[A-Z]+-\d+) (\w+)"')


def quint_defined(text: str, name: str) -> bool:
    return re.search(r"^\s*val\s+" + re.escape(name) + r"\b", text, re.M) is not None


def quint_conjuncts(text: str, name: str) -> set[str]:
    """The definitions that `val name = and { ... }` joins."""
    match = re.search(r"^\s*val\s+" + re.escape(name) + r"\s*=\s*and\s*\{(.*?)\}", text, re.S | re.M)
    return set(re.findall(r"\b([A-Z]\w*)\b", match.group(1))) if match else set()


def quint_checked(checks: list[dict], spec: str, text: str, name: str, instance: str | None = None) -> bool:
    """A `pass` check of an implementation instance covers the definition,
    directly or as a conjunct of a definition that it checks. A module that
    also has a `violation` check is a variant with a mechanism removed; what
    passes there says nothing about the implementation. With `instance`, the
    check must be one of that module: a statement about a mechanism that
    only some instances have holds for no reason in the others."""
    variants = {c["main"] for c in checks if c["expect"] == "violation"}
    for check in checks:
        if check["spec"] != spec or check["expect"] != "pass" or check["main"] in variants:
            continue
        if instance is not None and check["main"] != instance:
            continue
        props = check["property"] if isinstance(check["property"], list) else [check["property"]]
        if name in props or any(name in quint_conjuncts(text, p) for p in props):
            return True
    return False


def tla_checked(spec: pathlib.Path, name: str) -> bool:
    """A configuration next to the model that expects success lists the name."""
    for cfg in sorted(spec.parent.glob(spec.stem + "*.cfg")):
        text = cfg.read_text()
        section = re.search(r"^(INVARIANTS?|PROPERT(Y|IES))\b(.*)", text, re.S | re.M)
        if section and re.search(r"^\s+" + re.escape(name) + r"\s*$", text, re.M) and "pass" in text.splitlines()[0].lower():
            return True
    return False


def symbol_exists(path: pathlib.Path, symbol: str) -> bool:
    return re.search(r"^func\s+(\([^)]*\)\s*)?" + re.escape(symbol) + r"\b", path.read_text(), re.M) is not None


def lease_instance(text: str, instance: str | None) -> bool:
    """Whether `instance` is a module of the model file that sets LEASE = true."""
    if not instance:
        return False
    module = re.search(r"^module\s+" + re.escape(instance) + r"\s*\{(.*?)^\}", text, re.M | re.S)
    return module is not None and re.search(r"\bLEASE = true\b", module.group(1)) is not None


def test_exists(package: pathlib.Path, name: str) -> bool:
    pattern = re.compile(r"^func\s+" + re.escape(name) + r"\(", re.M)
    return any(pattern.search(p.read_text()) for p in package.glob("*_test.go"))


def problems(repo: pathlib.Path) -> list[str]:
    out: list[str] = []
    registry = json.loads((repo / "specs" / "properties.json").read_text())
    checks = json.loads((repo / "specs" / "checks.json").read_text())["checks"]
    assumptions = {a["id"] for a in registry["assumptions"]}
    mutants_file = repo / "specs" / "mutants.json"
    required_by_mutants = set()
    if mutants_file.exists():
        for mutant in json.loads(mutants_file.read_text())["mutants"]:
            for expected in mutant["expect"].values():
                required_by_mutants.add(expected)
    ids: dict[str, str] = {}
    for prop in registry["properties"]:
        pid = prop.get("id", "?")
        where = f"property {pid}"
        if not ID_RE.match(pid) or pid in ids:
            out.append(f"{where}: the identifier is malformed or repeated")
        ids[pid] = prop.get("name", "")
        if prop.get("class") not in CLASSES or prop.get("status") not in STATUSES:
            out.append(f"{where}: class must be one of {CLASSES} and status one of {STATUSES}")
        if not prop.get("statement") or not re.fullmatch(r"\w+", prop.get("name", "")):
            out.append(f"{where}: needs a name and a statement")
        for method in prop.get("methods", []):
            if method not in METHODS:
                out.append(f"{where}: unknown method {method}")
        for assumed in prop.get("assumes", []):
            if assumed not in assumptions:
                out.append(f"{where}: unknown assumption {assumed}")
        formal_methods = {"quint": "model-checking", "tla": "model-checking", "lean": "proof", "veil": "inductive"}
        for ref in prop.get("formal", []):
            spec = repo / ref["spec"]
            if not spec.exists():
                out.append(f"{where}: {ref['spec']} does not exist")
                continue
            text, name = spec.read_text(), ref["name"]
            if formal_methods.get(ref["tool"]) not in prop.get("methods", []) and prop["class"] != "refinement":
                out.append(f"{where}: lists a {ref['tool']} statement but not the method {formal_methods.get(ref['tool'])}")
            if ref["tool"] == "quint":
                if not quint_defined(text, name):
                    out.append(f"{where}: {ref['spec']} does not define {name}")
                elif pid.startswith(LEASE_PREFIX) and not lease_instance(text, ref.get("instance")):
                    out.append(f"{where}: a property of the archiver lease must name an instance of {spec.name} with LEASE = true")
                elif not quint_checked(checks, spec.name, text, name, ref.get("instance")):
                    out.append(f"{where}: no pass check of specs/checks.json covers {name} of {spec.name}"
                               + (f" on the instance {ref['instance']}" if ref.get("instance") else ""))
            elif ref["tool"] == "tla":
                if not re.search(r"^" + re.escape(name) + r"\s*==", text, re.M):
                    out.append(f"{where}: {ref['spec']} does not define {name}")
                elif not tla_checked(spec, name):
                    out.append(f"{where}: no passing .cfg of {spec.name} lists {name}")
            elif ref["tool"] == "lean":
                if not re.search(r"^theorem\s+" + re.escape(name) + r"\b", text, re.M):
                    out.append(f"{where}: {ref['spec']} has no theorem {name}")
            elif ref["tool"] == "veil":
                # A clause of the invariant, not any word of the file.
                if not re.search(r"^\s*(invariant|safety)\s*\[" + re.escape(name) + r"\]", text, re.M):
                    out.append(f"{where}: {ref['spec']} has no invariant clause {name}")
            else:
                out.append(f"{where}: unknown tool {ref['tool']}")
        if prop.get("status") == "checked" and not prop.get("formal"):
            out.append(f"{where}: is 'checked' without a formal statement")
        for ref in prop.get("code", []):
            path, _, symbol = ref.partition(":")
            if not (repo / path).exists() or not symbol or not symbol_exists(repo / path, symbol):
                out.append(f"{where}: {path} has no function {symbol}")
        # A method needs its evidence: the test that applies it.
        named = {ref.partition(":")[2] for ref in prop.get("tests", [])}
        for method, tests in METHOD_TESTS.items():
            if method in prop.get("methods", []) and not named & set(tests):
                out.append(f"{where}: lists the method {method} without the test {' or '.join(tests)}")
            multipart = any("multipart" in ref.get("instance", "") for ref in prop.get("formal", []))
            if method in prop.get("methods", []) and tests == SIMULATIONS and multipart and MULTIPART_SIMULATION not in named:
                out.append(f"{where}: lists the method {method} for multipart uploads without the test {MULTIPART_SIMULATION}")
            lease = any("lease" in ref.get("instance", "") for ref in prop.get("formal", []))
            if method in prop.get("methods", []) and tests == SIMULATIONS and lease and LEASE_SIMULATION not in named:
                out.append(f"{where}: lists the method {method} for the archiver lease without the test {LEASE_SIMULATION}")
        if "unit-test" in prop.get("methods", []) and not named - {test for tests in METHOD_TESTS.values() for test in tests}:
            out.append(f"{where}: lists the method unit-test without a test")
        if "mutation" in prop.get("methods", []) and pid not in required_by_mutants:
            out.append(f"{where}: lists the method mutation, but no mutant of specs/mutants.json requires it")
        if (prop.get("status") == "unverified") != (not prop.get("methods")):
            out.append(f"{where}: 'unverified' means no method, and a property with a method is not 'unverified'")
        if prop.get("status") != "checked" and any(m in prop.get("methods", []) for m in ("model-checking", "proof", "inductive")):
            out.append(f"{where}: is not 'checked' but lists a method that checks a formal statement")
        for ref in prop.get("tests", []):
            package, _, name = ref.partition(":")
            if not (repo / package).is_dir() or not test_exists(repo / package, name):
                out.append(f"{where}: {package} has no test {name}")
    # Identifiers that the Go tests print must be the registry's.
    for path in sorted((repo / "internal").rglob("*_test.go")):
        for pid, name in GO_PROPERTY_RE.findall(path.read_text()):
            if ids.get(pid) != name:
                out.append(f"{path.relative_to(repo)}: names {pid} {name}, which is not in the registry")
    mutants_path = repo / "specs" / "mutants.json"
    if mutants_path.exists():
        violation_mains = {c["main"] for c in checks if c["expect"] == "violation"}
        for mutant in json.loads(mutants_path.read_text())["mutants"]:
            for pid in mutant["expect"].values():
                if pid not in ids:
                    out.append(f"mutant {mutant['id']}: expects the unknown property {pid}")
            if mutant.get("model") and mutant["model"] not in violation_mains:
                out.append(f"mutant {mutant['id']}: {mutant['model']} is no violation check of specs/checks.json")
            if not (repo / mutant["file"]).exists():
                out.append(f"mutant {mutant['id']}: {mutant['file']} does not exist")
    rendered = repo / "docs" / "properties.md"
    if not rendered.exists() or rendered.read_text() != render(registry, repo):
        out.append("docs/properties.md is not the rendering of specs/properties.json; run `make properties`")
    return out


def render(registry: dict, repo: pathlib.Path) -> str:
    mutants_path = repo / "specs" / "mutants.json"
    mutants = json.loads(mutants_path.read_text())["mutants"] if mutants_path.exists() else []
    lines = [
        "# Property registry",
        "",
        "<!-- Generated by scripts/properties.py from specs/properties.json. Do not edit. -->",
        "",
        "This page lists the properties that vmtier must satisfy, where each is stated",
        "formally, which code it constrains and how it is checked. The source is",
        "[`specs/properties.json`](../specs/properties.json); `make test-properties`",
        "checks every reference in it. [Verification](verification.md) describes the",
        "methods.",
        "",
        "Status: **checked** means that a tool checks a formal statement of the",
        "property; **tested** means that only tests of sampled or chosen executions",
        "check it, and no tool checks a formal statement; **unverified** means that",
        "nothing checks it. A checked property is",
        "checked for its model, under the assumptions listed, not for every execution",
        "of the code.",
        "",
        "| Method | Meaning |",
        "|---|---|",
    ]
    lines += [f"| `{method}` | {meaning} |" for method, meaning in METHODS.items()]
    titles = {"safety": "Safety", "invariant": "State invariants", "liveness": "Liveness", "refinement": "Refinement"}
    for cls in CLASSES:
        props = [p for p in registry["properties"] if p["class"] == cls]
        if not props:
            continue
        lines += ["", f"## {titles[cls]}", ""]
        for prop in props:
            lines += [f"### {prop['id']} {prop['name']}", "", prop["statement"], ""]
            lines.append(f"- Status: **{prop['status']}**")
            if prop.get("formal"):
                lines.append("- Formal statement: " + "; ".join(
                    f"`{ref['name']}` in [`{ref['spec']}`](../{ref['spec']}) ({ref['tool']})" for ref in prop["formal"]))
            else:
                lines.append("- Formal statement: none")
            if prop.get("code"):
                lines.append("- Code: " + ", ".join(f"`{ref.split(':')[1]}` (`{ref.split(':')[0]}`)" for ref in prop["code"]))
            if prop.get("methods"):
                lines.append("- Checked by: " + ", ".join(f"`{m}`" for m in prop["methods"]))
            if prop.get("tests"):
                lines.append("- Tests: " + ", ".join(f"`{ref.split(':')[1]}`" for ref in prop["tests"]))
            killers = [f"`{m['id']}` ({suite})" for m in mutants for suite, pid in m["expect"].items() if pid == prop["id"]]
            if killers:
                lines.append("- Code mutants that a suite must detect through it: " + ", ".join(killers))
            if prop.get("assumes"):
                lines.append("- Assumes: " + ", ".join(prop["assumes"]))
            if prop.get("note"):
                lines.append(f"- Note: {prop['note']}")
            lines.append("")
    lines += ["## Assumptions about the environment", "",
              "No tool checks these. A property that lists one holds only while it holds.", "",
              "| Assumption | Statement |", "|---|---|"]
    lines += [f"| {a['id']} | {a['statement']} |" for a in registry["assumptions"]]
    return "\n".join(lines).rstrip() + "\n"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=("check", "render"))
    args = parser.parse_args(argv)
    if args.command == "render":
        registry = json.loads((REPO / "specs" / "properties.json").read_text())
        (REPO / "docs" / "properties.md").write_text(render(registry, REPO))
        return 0
    found = problems(REPO)
    for problem in found:
        print(problem, file=sys.stderr)
    if not found:
        registry = json.loads((REPO / "specs" / "properties.json").read_text())
        print(f"ok   {len(registry['properties'])} properties and {len(registry['assumptions'])} assumptions: every reference exists")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
