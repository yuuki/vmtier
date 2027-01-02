"""The rules of the Lean package of the object life cycle that need no Lean.

The proofs are about `step` of Model.lean, and so are the finite checks and
the replay of recorded runs. That holds only while all of them import the one
model, and while the model depends on nothing that could decide for it
(docs/lean-verification.md). `make test-lean` refuses `sorry` and every
axiom but the three standard ones; this test says so without a build.
"""

import json
import pathlib
import re
import unittest

REPO = pathlib.Path(__file__).resolve().parent.parent
LEAN = REPO / "spec" / "lean"
IMPORT_RE = re.compile(r"^import\s+(\S+)", re.M)
# What would weaken a proof or run other code than the one that it is about.
FORBIDDEN_RE = re.compile(r"\b(sorry|admit|native_decide|axiom|unsafe|implemented_by|extern|ofReduceBool|skipKernelTC)\b")


def code(path: pathlib.Path) -> str:
    """The file without comments and strings."""
    text = re.sub(r'"(\\.|[^"\\])*"', '""', path.read_text())
    return re.sub(r"--[^\n]*", "", re.sub(r"/-.*?-/", "", text, flags=re.S))


def imports(module: str) -> set[str]:
    """Every module of the package that `module` needs."""
    seen, todo = set(), [module]
    while todo:
        name = todo.pop()
        path = LEAN / (name.replace(".", "/") + ".lean")
        if name in seen or not path.exists():
            continue
        seen.add(name)
        todo += IMPORT_RE.findall(path.read_text())
    return seen


class LeanModelTest(unittest.TestCase):
    def setUp(self):
        self.files = sorted([*LEAN.glob("*.lean"), *(LEAN / "Lifecycle").rglob("*.lean")])

    def test_no_proof_is_assumed(self):
        self.assertGreater(len(self.files), 20)
        for path in self.files:
            with self.subTest(file=str(path.relative_to(LEAN))):
                self.assertIsNone(FORBIDDEN_RE.search(code(path)))

    def test_layers(self):
        self.assertEqual(IMPORT_RE.findall((LEAN / "Lifecycle" / "Model.lean").read_text()), [])
        self.assertEqual(imports("Lifecycle.Properties"), {"Lifecycle.Properties", "Lifecycle.Model"})
        # The checker knows no theorem, and no theorem relies on a check.
        for name in imports("Main"):
            self.assertFalse(name.startswith(("Lifecycle.Proofs", "Lifecycle.Theorems")), name)
        for name in imports("Lifecycle.Theorems"):
            self.assertFalse(name.startswith("Lifecycle.Check"), name)

    def test_one_step_function(self):
        defined = [p for p in self.files if re.search(r"^(partial )?def step\b", code(p), re.M)]
        self.assertEqual(defined, [LEAN / "Lifecycle" / "Model.lean"])

    def test_every_proof_is_built(self):
        """A file that the root does not import would not be checked."""
        built = imports("Lifecycle") | imports("Main")
        for path in (LEAN / "Lifecycle").rglob("*.lean"):
            self.assertIn(".".join(path.relative_to(LEAN).with_suffix("").parts), built)

    def test_every_violation_has_a_kernel_checked_run(self):
        """One theorem of Counterexamples.lean for each `violation` check."""
        checks = [c for c in json.loads((REPO / "specs" / "checks.json").read_text())["checks"]
                  if c["spec"] == "spec/lean/Lifecycle" and c["expect"] == "violation"]
        text = (LEAN / "Lifecycle" / "Counterexamples.lean").read_text()
        theorems = re.findall(r"^theorem (\w+) :\n    Breaks", text, re.M)
        mains = [c["main"] for c in checks]
        wanted = {c["main"].removeprefix("lifecycle_") + (f"_{c['property']}" if mains.count(c["main"]) > 1 else "")
                  for c in checks}
        self.assertEqual(set(theorems), wanted)


if __name__ == "__main__":
    unittest.main()
