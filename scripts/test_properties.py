import json
import pathlib
import shutil
import tempfile
import unittest

import properties

REPO = pathlib.Path(__file__).resolve().parent.parent


class PropertiesTest(unittest.TestCase):
    def test_the_registry_of_this_repository_is_consistent(self):
        self.assertEqual(properties.problems(REPO), [])

    def test_quint_conjuncts(self):
        text = "  val A = x > 0\n  val Safety = and {\n    A,\n    B,\n  }\n"
        self.assertEqual(properties.quint_conjuncts(text, "Safety"), {"A", "B"})
        self.assertTrue(properties.quint_defined(text, "A"))
        self.assertFalse(properties.quint_defined(text, "C"))
        checks = [{"spec": "m.qnt", "main": "m", "property": "Safety", "expect": "pass"},
                  {"spec": "m.qnt", "main": "v", "property": "C", "expect": "violation"}]
        self.assertTrue(properties.quint_checked(checks, "m.qnt", text, "B"))
        # A definition that only a variant violates is not checked to hold.
        self.assertFalse(properties.quint_checked(checks, "m.qnt", text, "C"))

    def copy(self, tmp: str) -> pathlib.Path:
        repo = pathlib.Path(tmp) / "repo"
        for part in ("specs", "spec", "docs/properties.md", "internal"):
            src = REPO / part
            if src.is_dir():
                shutil.copytree(src, repo / part, ignore=shutil.ignore_patterns("node_modules", "_apalache-out", ".lake", "*.db"))
            else:
                (repo / part).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(src, repo / part)
        return repo

    def test_broken_references_are_reported(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = self.copy(tmp)
            path = repo / "specs" / "properties.json"
            registry = json.loads(path.read_text())
            first = registry["properties"][0]
            first["formal"][0]["name"] = "NoSuchTheorem"
            first["formal"][1]["name"] = "NoSuchInvariant"
            first["tests"].append("internal/archive:TestThatDoesNotExist")
            first["code"].append("internal/archive/gc.go:noSuchFunction")
            first["assumes"].append("A-NONE-1")
            path.write_text(json.dumps(registry))
            found = "\n".join(properties.problems(repo))
            for expected in ("has no theorem NoSuchTheorem", "does not define NoSuchInvariant", "has no test TestThatDoesNotExist",
                             "has no function noSuchFunction", "unknown assumption A-NONE-1",
                             "docs/properties.md is not the rendering"):
                self.assertIn(expected, found)

    def test_a_theorem_needs_its_counterexample(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = self.copy(tmp)
            path = repo / "specs" / "checks.json"
            manifest = json.loads(path.read_text())
            manifest["checks"] = [c for c in manifest["checks"] if c["property"] != "TokensUnique" or c["expect"] != "violation"]
            path.write_text(json.dumps(manifest))
            path = repo / "spec" / "lean" / "Lifecycle" / "Theorems.lean"
            path.write_text(path.read_text().replace("theorem CoverageContiguous.holds", "theorem CoverageContiguous.holds_sometimes"))
            found = "\n".join(properties.problems(repo))
            self.assertIn("property S-LEASE-2: no violation check of specs/checks.json shows that TokensUnique can fail", found)
            self.assertIn("property S-COV-1: spec/lean/Lifecycle/Theorems.lean has no theorem CoverageContiguous.holds", found)

    def test_special_mechanisms_need_their_simulation(self):
        for pid, test in (("S-LEASE-1", properties.LEASE_SIMULATION), ("S-OBJ-5", properties.MULTIPART_SIMULATION)):
            with self.subTest(property=pid), tempfile.TemporaryDirectory() as tmp:
                repo = self.copy(tmp)
                path = repo / "specs" / "properties.json"
                registry = json.loads(path.read_text())
                prop = next(p for p in registry["properties"] if p["id"] == pid)
                prop["tests"] = [t for t in prop["tests"] if not t.endswith(test)] + ["internal/archive:TestLifecycleSimulation"]
                path.write_text(json.dumps(registry))
                self.assertRegex("\n".join(properties.problems(repo)), f"property {pid}: lists the method dst .* without the test {test}")

    def test_an_identifier_in_a_go_test_must_be_registered(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = self.copy(tmp)
            path = repo / "specs" / "properties.json"
            registry = json.loads(path.read_text())
            registry["properties"] = [p for p in registry["properties"] if p["id"] != "S-GC-1"]
            path.write_text(json.dumps(registry))
            found = "\n".join(properties.problems(repo))
            self.assertIn("names S-GC-1 CollectorSparesPublished, which is not in the registry", found)
            self.assertIn("expects the unknown property S-GC-1", found)


if __name__ == "__main__":
    unittest.main()
