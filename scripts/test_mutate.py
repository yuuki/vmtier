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

    def test_a_suite_for_the_mutants_that_expect_it(self):
        # A suite that runs only where a detection is expected of it must be
        # expected by a mutant, and the word for it must be a known one.
        def load(when, expect):
            data = {"suites": {"mbt": {}, "s3": {"when": when}}, "mutants": [{"id": "x", "expect": expect}]}
            with tempfile.TemporaryDirectory() as tmp:
                path = pathlib.Path(tmp) / "mutants.json"
                path.write_text(json.dumps(data))
                return mutate.load(path)
        self.assertEqual(load("expected", {"s3": "S-OBJ-5"})["suites"]["s3"]["when"], "expected")
        for when, expect in (("expected", {"mbt": "R-LIFE-1"}), ("sometimes", {"s3": "S-OBJ-5"})):
            with self.assertRaises(mutate.MutationError):
                load(when, expect)
        manifest = mutate.load(REPO / "specs" / "mutants.json")
        self.assertEqual([name for name, suite in manifest["suites"].items() if suite.get("when") == "expected"], ["s3", "pg", "groups", "shards", "workers", "names", "reads", "ahead", "budget"])


if __name__ == "__main__":
    unittest.main()
