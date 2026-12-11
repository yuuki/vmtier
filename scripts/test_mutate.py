import json
import pathlib
import tempfile
import unittest

import mutate

REPO = pathlib.Path(__file__).resolve().parent.parent
REPORT = """--- FAIL: TestLifecycleSimulation/7 (0.01s)
        lifecycle_dst_test.go:1:
            === VERIFICATION FAILURE (deterministic simulation) ===
            property:  S-OBJ-1 PublishedObjectsDurable
            detail:    window [1,2): index missing
FAIL
"""


class MutateTest(unittest.TestCase):
    def test_an_edit_must_match_exactly_once(self):
        mutant = {"id": "m", "file": "f.go", "edits": [{"find": "a == b", "replace": "true"}]}
        self.assertEqual(mutate.mutate("if a == b {", mutant), "if true {")
        with self.assertRaises(mutate.MutationError):
            mutate.mutate("if a != b {", mutant)
        with self.assertRaises(mutate.MutationError):
            mutate.mutate("a == b; a == b", mutant)

    def test_only_a_named_property_is_a_detection(self):
        self.assertEqual(mutate.classify(1, REPORT, "S-OBJ-1"), ("detected", "S-OBJ-1"))
        self.assertEqual(mutate.classify(1, REPORT, "S-COV-1"), ("unexpected", "S-OBJ-1"))
        self.assertEqual(mutate.classify(1, REPORT, None), ("unexpected", "S-OBJ-1"))
        self.assertEqual(mutate.classify(0, "ok", "S-OBJ-1"), ("survived", ""))

    def test_a_broken_run_is_never_a_detection(self):
        self.assertEqual(mutate.classify(None, REPORT, "S-OBJ-1")[0], "invalid")
        self.assertEqual(mutate.classify(2, "FAIL pkg [build failed]", "S-OBJ-1")[0], "invalid")
        self.assertEqual(mutate.classify(2, "panic: runtime error\n" + REPORT, "S-OBJ-1")[0], "invalid")
        self.assertEqual(mutate.classify(1, "panic: test timed out after 10m0s", "S-OBJ-1")[0], "invalid")
        self.assertEqual(mutate.classify(1, "--- FAIL: TestOther\nFAIL", "S-OBJ-1")[0], "invalid")

    def test_the_manifest_applies_to_the_code(self):
        data = mutate.load(REPO / "specs" / "mutants.json")
        self.assertGreaterEqual(len(data["mutants"]), 10)
        for mutant in data["mutants"]:
            source = (REPO / mutant["file"]).read_text()
            self.assertNotEqual(mutate.mutate(source, mutant), source, mutant["id"])

    def test_the_manifest_is_checked(self):
        bad = {"suites": {"dst": {}}, "mutants": [{"id": "x", "expect": {"mbt": "S-OBJ-1"}}]}
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "mutants.json"
            path.write_text(json.dumps(bad))
            with self.assertRaises(mutate.MutationError):
                mutate.load(path)


if __name__ == "__main__":
    unittest.main()
