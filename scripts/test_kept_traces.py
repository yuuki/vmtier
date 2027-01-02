"""What the Go tests need of the kept traces, beyond what the model can require.

`make test-lifecycle` checks that each of them is a run of the Lean model and
reaches the situation that its name says.
"""

import json
import pathlib
import unittest

REPO = pathlib.Path(__file__).resolve().parent.parent
KEPT = REPO / "internal" / "archive" / "testdata" / "lifecycle"
SPEC = "spec/lean/Lifecycle"


class KeptTracesTest(unittest.TestCase):
    def test_a_kept_trace_retries_a_lost_acquisition(self):
        """AcquireLease must return the live lease of its owner as it is. The
        replay sees that only in a trace with a lost reply and the retry, and
        no state of the model can require one (the check of NeverReleased)."""
        def retries(steps):
            lost = None
            for step in steps:
                if step["name"] == "leaseAcquire" and step["outcome"] == "lost":
                    lost = step["who"]
                elif step["name"] == "leaseExpire":
                    lost = None
                elif step["name"] == "leaseAcquire" and step["outcome"] == "ok" and step["who"] == lost:
                    return True
            return False
        kept = KEPT.glob("witness-lifecycle_lease-*.json")
        self.assertTrue(any(retries(json.loads(path.read_text())["steps"]) for path in kept))

    def test_every_witness_of_the_model_has_a_kept_trace(self):
        checks = json.loads((REPO / "specs" / "checks.json").read_text())["checks"]
        wanted = {f"witness-{c['main']}-{c['property']}.json": c["main"] for c in checks
                  if c["spec"] == SPEC and c["expect"] == "reachable"}
        self.assertGreaterEqual(len(wanted), 10)
        self.assertEqual({p.name for p in KEPT.glob("witness-*.json")}, set(wanted))
        for path in KEPT.glob("*.json"):
            trace = json.loads(path.read_text())
            self.assertEqual(trace["spec"], SPEC, path)
            self.assertEqual(trace["main"], wanted.get(path.name, trace["main"]), path)


if __name__ == "__main__":
    unittest.main()
