"""Keep the Quint runner from accepting a run that did not end as expected."""

import json
import pathlib
import re
import unittest

from quint import MODULE_RE, Check, command, failure_output, isolated, made_progress, outcome_matches, parse_manifest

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
SIMULATED = ("[ok] No violation found (4640ms at 431 traces/second).\n"
             "Trace length statistics: max=41, min=41, average=41.00\n")
TLC_INITIAL = ("Error: Invariant q_inv is violated by the initial state:\n"
               "[violation] Found an issue (599ms).\nerror: found a counterexample\n")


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
                    check(spec="m.tla"), check(steps=0), check(simulateSteps=0), {"checks": []},
                    # A kept trace shows that a situation is reachable, nothing else,
                    # and only for a model that has kept traces.
                    check(backends=["trace"]), check(expect="reachable", backends=["trace"]),
                    check(spec="lifecycle.qnt", expect="violation", backends=["trace"])):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_manifest(bad)


    def test_a_witness_may_be_checked_by_its_kept_trace(self):
        got = parse_manifest(check(spec="lifecycle.qnt", expect="reachable", property="NeverStray", backends=["trace"]))[0]
        self.assertEqual(got.backends, ("trace",))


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

    def test_initial_state_violation_is_a_violation(self):
        self.assertTrue(outcome_matches("tlc", "violation", 1, TLC_INITIAL))
        self.assertFalse(outcome_matches("tlc", "pass", 1, TLC_INITIAL))

    def test_other_failures_are_not_the_expected_violation(self):
        self.assertFalse(outcome_matches("apalache", "violation", 1, APALACHE_DEADLOCK))
        self.assertFalse(outcome_matches("tlc", "violation", 1, TLC_PARSE_ERROR))
        self.assertFalse(outcome_matches("simulate", "violation", 1, TLC_VIOLATED))


class ProgressTest(unittest.TestCase):
    """A pass must come from a model that takes steps."""

    def test_simulation_needs_traces_longer_than_the_initial_state(self):
        self.assertTrue(made_progress("simulate", SIMULATED))
        stuck = SIMULATED.replace("max=41, min=41", "max=1, min=1")
        self.assertFalse(made_progress("simulate", stuck))
        self.assertFalse(made_progress("simulate", "[ok] No violation found\n"))

    def test_tlc_needs_more_than_one_state(self):
        self.assertTrue(made_progress("tlc", TLC_PASSED))
        self.assertFalse(made_progress("tlc", TLC_PASSED.replace("5 distinct states", "1 distinct states")))
        self.assertFalse(made_progress("tlc", "Model checking completed. No error has been found.\n"))


class CommandTest(unittest.TestCase):
    def test_both_verify_backends_use_a_private_apalache_server(self):
        c = parse_manifest(check(backends=["apalache", "tlc"]))[0]
        for backend in ("apalache", "tlc"):
            cmd = command(pathlib.Path("quint"), backend, c, "0x1", 10, 4242, "0.62.4")
            with self.subTest(backend=backend):
                self.assertIn("--server-endpoint", cmd)
                self.assertEqual(cmd[cmd.index("--server-endpoint") + 1], "127.0.0.1:4242")
                self.assertEqual(cmd[cmd.index("--apalache-version") + 1], "0.62.4")


class ManifestTest(unittest.TestCase):
    """The committed manifest names modules and properties that exist."""

    @classmethod
    def setUpClass(cls):
        cls.checks = parse_manifest(json.loads((SPECS / "checks.json").read_text()))

    def test_a_check_runs_on_the_modules_of_its_instance_only(self):
        text = "// header\nmodule base {\n  val x = 1\n}\n\nmodule helper {\n  val y = 2\n}\n\n" \
               "module one {\n  import base(N = 1).*\n  import helper.*\n}\n\nmodule two {\n  import base(N = 2).*\n}\n"
        kept = isolated(text, "one")
        self.assertEqual(MODULE_RE.findall(kept), ["base", "helper", "one"])
        self.assertTrue(kept.startswith("// header\n"))
        self.assertEqual(MODULE_RE.findall(isolated(text, "two")), ["base", "two"])
        with self.assertRaises(ValueError):
            isolated(text, "three")
        # The real model: an instance needs the model and itself.
        model = (SPECS / "lifecycle.qnt").read_text()
        self.assertEqual(MODULE_RE.findall(isolated(model, "lifecycle_impl")), ["lifecycle", "lifecycle_impl"])

    def test_checks_name_existing_modules_and_properties(self):
        for c in self.checks:
            text = (SPECS / c.spec).read_text()
            with self.subTest(check=c.label):
                self.assertRegex(text, rf"(?m)^module {re.escape(c.main)} \{{")
                for prop in c.properties:
                    self.assertRegex(text, rf"(?m)^  val {re.escape(prop)} =")

    def test_every_model_has_passing_failing_and_reachability_checks(self):
        specs = sorted(p for p in SPECS.glob("*.qnt") if not p.name.startswith("."))
        self.assertTrue(specs)
        for spec in specs:
            with self.subTest(spec=spec.name):
                outcomes = {c.expect for c in self.checks if c.spec == spec.name}
                self.assertEqual(outcomes, {"pass", "violation", "reachable"})

    def test_direct_checks_and_both_retirement_orders_run_in_tlc(self):
        cases = {(c.main, c.properties, c.expect) for c in self.checks if "tlc" in c.backends}
        for main, prop, expect in [
            ("s3budget_release_on_return", "OpenBodiesHoldPermits", "violation"),
            ("coldread_no_finish_deadline", "SuccessBeforeDeadline", "violation"),
            ("coldread_impl", "NeverSuccessAfterRetirement", "reachable"),
            ("coldread_retire_only_after_success", "NeverSuccessAfterRetirement", "pass"),
            ("coldread_retire_only_after_success", "NeverRetiredInCompletedPlan", "reachable"),
        ]:
            with self.subTest(main=main, prop=prop):
                self.assertIn((main, (prop,), expect), cases)

    def test_every_instance_module_is_checked(self):
        for spec in sorted(p for p in SPECS.glob("*.qnt") if not p.name.startswith(".")):
            modules = re.findall(r"(?m)^module (\w+) \{", spec.read_text())
            checked = {c.main for c in self.checks if c.spec == spec.name}
            with self.subTest(spec=spec.name):
                # The first module defines the model; the others instantiate it.
                self.assertEqual(set(modules[1:]), checked)

    def test_failure_output_keeps_the_first_error(self):
        lines = ["start"] + [f"noise {i}" for i in range(40)] + ["Configuration error: no directory"] + [f"trace {i}" for i in range(300)]
        shown = failure_output("\n".join(lines)).splitlines()
        self.assertIn("Configuration error: no directory", shown)
        self.assertEqual(shown[-1], "trace 299")
        self.assertLess(len(shown), 120)
        self.assertEqual(failure_output("a\nb"), "a\nb")


if __name__ == "__main__":
    unittest.main()
