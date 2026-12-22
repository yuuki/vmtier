"""A change must select every job whose result it can alter."""

import json
from pathlib import Path
import re
import unittest

import ci_changes
import quint
from shard import shard_slice

REPO = Path(__file__).resolve().parents[1]
ALL = ci_changes.quint_matrix(ci_changes.QUINT_SHARDS)


def specs_of(selection):
    return {entry["spec"] for entry in selection["quint"]["include"]}


class SelectTest(unittest.TestCase):
    def test_unknown_change_set_selects_everything(self):
        got = ci_changes.select(None)
        self.assertEqual(got, {"tla": True, "veil": True, "mutation": True, "quint": ALL})

    def test_tag_push_runs_mutants_and_no_model_check(self):
        got = ci_changes.select_for_tag()
        self.assertEqual(got, {"tla": False, "veil": False, "mutation": True, "quint": {"include": []}})

    def test_workflow_makefile_and_selector_select_everything(self):
        for path in ci_changes.EVERYTHING:
            with self.subTest(path=path):
                self.assertEqual(ci_changes.select(["README.md", path]), ci_changes.select(None))

    def test_full_matrix_runs_every_check_and_backend_once(self):
        checks = quint.parse_manifest(json.loads((REPO / "specs" / "checks.json").read_text()))
        self.assertEqual({c.spec for c in checks}, set(ci_changes.QUINT_SHARDS))
        self.assertEqual({p.name for p in (REPO / "specs").glob("*.qnt")}, set(ci_changes.QUINT_SHARDS))
        runs = []
        for entry in ALL["include"]:
            selected = [c for c in checks if c.spec == entry["spec"]]
            part = selected[shard_slice(entry["shard"])] if "shard" in entry else selected
            self.assertTrue(part)
            runs.extend((c, b) for c in part for b in c.backends)
        self.assertCountEqual(runs, [(c, b) for c in checks for b in c.backends])

    def test_go_change_runs_mutants_and_no_model_check(self):
        got = ci_changes.select(["internal/archive/pipeline.go", "internal/archive/pipeline_test.go"])
        self.assertEqual(got, {"tla": False, "veil": False, "mutation": True, "quint": {"include": []}})

    def test_documentation_change_runs_none(self):
        got = ci_changes.select(["docs/verification.md", "README.md", "spec/README.md", "specs/README.md"])
        self.assertEqual(got, {"tla": False, "veil": False, "mutation": False, "quint": {"include": []}})

    def test_one_model_selects_its_own_shards(self):
        got = ci_changes.select(["specs/coldread.qnt"])
        self.assertEqual(got["quint"], {"include": [{"spec": "coldread.qnt", "shard": f"{i}/3"} for i in (1, 2, 3)]})
        self.assertFalse(got["tla"] or got["veil"] or got["mutation"])
        self.assertEqual(ci_changes.select(["specs/admission.qnt"])["quint"], {"include": [{"spec": "admission.qnt"}]})

    def test_runner_manifest_and_pinned_quint_select_every_model(self):
        for path in ci_changes.QUINT_ALL:
            with self.subTest(path=path):
                self.assertEqual(ci_changes.select([path])["quint"], ALL)

    def test_model_outside_the_matrix_selects_every_model(self):
        self.assertEqual(ci_changes.select(["specs/new.qnt"])["quint"], ALL)

    def test_kept_traces_select_the_lifecycle_model(self):
        got = ci_changes.select(["internal/archive/testdata/lifecycle/witness.json"])
        self.assertEqual(specs_of(got), {"lifecycle.qnt"})
        self.assertTrue(got["mutation"])
        self.assertEqual(set(ci_changes.QUINT_KEPT_TRACES.values()), set(quint.KEPT_TRACES))
        for prefix, spec in ci_changes.QUINT_KEPT_TRACES.items():
            self.assertEqual(REPO / prefix, quint.KEPT_TRACES[spec])

    def test_tla_inputs(self):
        for path in ("spec/VmtierPublication.tla", "spec/VmtierPublication_Collect.cfg", "scripts/tlc.py"):
            with self.subTest(path=path):
                self.assertTrue(ci_changes.select([path])["tla"])
        for path in ("spec/specular/VmtierPublicationImpl.tla", "spec/veil/VmtierLifecycle.lean", "spec/lean/VmtierTiming.lean"):
            with self.subTest(path=path):
                self.assertFalse(ci_changes.select([path])["tla"])

    def test_veil_inputs(self):
        self.assertTrue(ci_changes.select(["spec/veil/check.sh"])["veil"])
        self.assertFalse(ci_changes.select(["spec/lean/VmtierTiming.lean"])["veil"])

    def test_mutation_inputs(self):
        for path in ("specs/mutants.json", "specs/properties.json", "scripts/mutate.py", "scripts/with_postgres.py",
                     "go.mod", "cmd/vmtier/main.go", "scripts/bootstrap.sh"):
            with self.subTest(path=path):
                self.assertTrue(ci_changes.select([path])["mutation"])
        for path in ("spec/VmtierPublication.tla", "specs/lifecycle.qnt", "specs/checks.json", "docs/adr/0001.md"):
            with self.subTest(path=path):
                self.assertFalse(ci_changes.select([path])["mutation"])


class RenderTest(unittest.TestCase):
    def test_render(self):
        text = ci_changes.render(ci_changes.select(["specs/admission.qnt", "main.go"]))
        self.assertEqual(text, 'tla=false\nveil=false\nmutation=true\n'
                               'quint={"include":[{"spec":"admission.qnt"}]}\nquint_run=true\n')
        self.assertIn("quint_run=false\n", ci_changes.render(ci_changes.select(["main.go"])))


class WorkflowTest(unittest.TestCase):
    """The jobs of ci.yml take their condition from this script."""

    def setUp(self):
        self.text = (REPO / ".github" / "workflows" / "ci.yml").read_text()

    def job(self, name):
        match = re.search(rf"^  {name}:\n(.*?)(?=^  [a-z0-9-]+:\n|\Z)", self.text, re.M | re.S)
        self.assertIsNotNone(match, name)
        return match.group(1)

    def test_selected_jobs_need_the_selection(self):
        for name, output in (("tla", "tla"), ("veil", "veil"), ("mutation", "mutation"), ("quint", "quint_run")):
            with self.subTest(job=name):
                body = self.job(name)
                self.assertIn("    needs: changes\n", body)
                self.assertIn(f"needs.changes.outputs.{output} == 'true'", body)
        self.assertIn("matrix: ${{ fromJSON(needs.changes.outputs.quint) }}", self.job("quint"))

    def test_other_jobs_always_run(self):
        for name in ("lint", "fuzz", "verify", "lean", "go-tests", "e2e-build", "release-check"):
            with self.subTest(job=name):
                self.assertNotIn("needs.changes", self.job(name))


if __name__ == "__main__":
    unittest.main()
