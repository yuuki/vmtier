"""Keep the Quint runner from accepting a run that did not end as expected."""

import json
import pathlib
import re
import unittest

from quint import Check, outcome_matches, parse_manifest

SPECS = pathlib.Path(__file__).resolve().parent.parent / "specs"

TLC_PASSED = ("Model checking completed. No error has been found.\n"
              "10 states generated, 5 distinct states found, 0 states left on queue.\n"
              "[ok] No violation found (601ms).\n")
TLC_VIOLATED = ("Error: Invariant q_inv is violated.\nError: The behavior up to this point is:\n"
                "[violation] Found an issue (599ms).\nerror: found a counterexample\n")
TLC_PARSE_ERROR = "Error [QNT404]: Name 'Safety' not found\nerror: parsing failed\n"
APALACHE_PASSED = "The outcome is: NoError\n[ok] No violation found (6904ms).\n"
APALACHE_VIOLATED = ("State 3: state invariant 0 violated.\nFound 1 error(s)\n"
                     "[violation] Found an issue (4564ms).\nerror: found a counterexample\n")
APALACHE_DEADLOCK = "[violation] Found an issue (5435ms).\nerror: reached a deadlock\n"
SIMULATED = "[ok] No violation found (4640ms at 431 traces/second).\n"


def check(**kw):
    item = {"spec": "m.qnt", "main": "m_impl", "property": "Safety", "expect": "pass"}
    item.update(kw)
    return {"checks": [item]}


class ParseManifestTest(unittest.TestCase):
    def test_defaults(self):
        got = parse_manifest(check())[0]
        self.assertEqual(got, Check("m.qnt", "m_impl", ("Safety",), "pass", ("tlc",), 10, "", 40))

    def test_rejects_malformed_checks(self):
        for bad in (check(expect="maybe"), check(property=[]), check(property="not a name"),
                    check(expect="violation", property=["A", "B"]), check(backends=["nusmv"]),
                    check(backends=[]), check(expect="violation", backends=["simulate"]),
                    check(spec="m.tla"), check(steps=0), check(simulateSteps=0), {"checks": []}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_manifest(bad)


class OutcomeTest(unittest.TestCase):
    def test_pass_needs_success_message_and_status(self):
        self.assertTrue(outcome_matches("tlc", "pass", 0, TLC_PASSED))
        self.assertTrue(outcome_matches("apalache", "pass", 0, APALACHE_PASSED))
        self.assertTrue(outcome_matches("simulate", "pass", 0, SIMULATED))
        self.assertFalse(outcome_matches("tlc", "pass", 1, TLC_VIOLATED))
        self.assertFalse(outcome_matches("tlc", "pass", 0, "[ok] No violation found"))
        self.assertFalse(outcome_matches("apalache", "pass", 1, APALACHE_VIOLATED))

    def test_violation_needs_a_counterexample(self):
        for expect in ("violation", "reachable"):
            self.assertTrue(outcome_matches("tlc", expect, 1, TLC_VIOLATED))
            self.assertTrue(outcome_matches("apalache", expect, 1, APALACHE_VIOLATED))
            self.assertFalse(outcome_matches("tlc", expect, 0, TLC_PASSED))
            self.assertFalse(outcome_matches("apalache", expect, 0, APALACHE_PASSED))

    def test_other_failures_are_not_the_expected_violation(self):
        self.assertFalse(outcome_matches("apalache", "violation", 1, APALACHE_DEADLOCK))
        self.assertFalse(outcome_matches("tlc", "violation", 1, TLC_PARSE_ERROR))
        self.assertFalse(outcome_matches("simulate", "violation", 1, TLC_VIOLATED))


class ManifestTest(unittest.TestCase):
    """The committed manifest names modules and properties that exist."""

    @classmethod
    def setUpClass(cls):
        cls.checks = parse_manifest(json.loads((SPECS / "checks.json").read_text()))

    def test_checks_name_existing_modules_and_properties(self):
        for c in self.checks:
            text = (SPECS / c.spec).read_text()
            with self.subTest(check=c.label):
                self.assertRegex(text, rf"(?m)^module {re.escape(c.main)} \{{")
                for prop in c.properties:
                    self.assertRegex(text, rf"(?m)^  val {re.escape(prop)} =")

    def test_every_model_has_passing_failing_and_reachability_checks(self):
        specs = sorted(SPECS.glob("*.qnt"))
        self.assertTrue(specs)
        for spec in specs:
            with self.subTest(spec=spec.name):
                outcomes = {c.expect for c in self.checks if c.spec == spec.name}
                self.assertEqual(outcomes, {"pass", "violation", "reachable"})

    def test_every_instance_module_is_checked(self):
        for spec in sorted(SPECS.glob("*.qnt")):
            modules = re.findall(r"(?m)^module (\w+) \{", spec.read_text())
            checked = {c.main for c in self.checks if c.spec == spec.name}
            with self.subTest(spec=spec.name):
                # The first module defines the model; the others instantiate it.
                self.assertEqual(set(modules[1:]), checked)


if __name__ == "__main__":
    unittest.main()
