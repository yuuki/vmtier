import json
import pathlib
import tempfile
import unittest
from unittest.mock import patch

import specular
import specular_trace

REPO = pathlib.Path(__file__).resolve().parent.parent
KEPT = REPO / "internal" / "archive" / "testdata" / "lifecycle"


def state(**changes):
    base = {"generation": 0, "coverage": 0, "start": 0, "windows": [], "objects": {}, "ledger": {}, "order": [],
            "arch": {"1": "AIdle"}, "gc": {"pc": "GIdle"}, "comp": {"pc": "RIdle"}, "bf": {"pc": "RIdle"}, "late": []}
    base.update(changes)
    return base


def trace(steps):
    return {"spec": "spec/lean/Lifecycle", "main": "lifecycle", "source": "test", "seed": "1",
            "params": {"NUM_WINDOWS": 2, "BATCH": 4, "TARGET": 2}, "steps": steps}


RECORDED = state(ledger={"3": "Pending", "4": "Pending"}, arch={"1": "ARecorded"})
PUBLISHED = state(generation=1, coverage=1, windows=[{"lo": 0, "hi": 1, "att": 2, "fill": []}],
                  objects={"3": "Good", "4": "Good"})


class ProjectionTest(unittest.TestCase):
    def test_attempts_are_numbered_in_the_order_of_their_record(self):
        # Attempt 1 failed its record call: attempt 2 is key 1 of the model.
        projected = specular_trace.project(trace([
            {"name": "archRecord", "who": 1, "outcome": "fail", "state": state()},
            {"name": "archRecord", "who": 1, "outcome": "ok", "state": RECORDED},
            {"name": "archPublish", "who": 1, "outcome": "ok", "state": PUBLISHED}]))
        self.assertEqual(projected["config"]["attempts"],
                         [{"key": 1, "attempt": 2, "step": 2, "starter": 1, "replaces": False}])
        last = projected["events"][-1]["state"]
        self.assertEqual((last["gen"], last["cov"], last["windows"]), (1, 1, [[0, 1, 1]]))
        self.assertEqual((last["ledger"], last["obj"], last["active"]), (["none"], ["good"], [0, 0, 0]))
        self.assertEqual(projected["events"][1]["state"]["active"], [1, 0, 0])

    def test_a_pair_that_is_not_whole_is_deleting(self):
        for ledger, want in (({"3": "Pending", "4": "Pending"}, "pending"), ({"3": "Deleting", "4": "Pending"}, "deleting"),
                             ({"4": "Pending"}, "deleting"), ({"3": "Retired", "4": "Retired"}, "retired"), ({}, "none")):
            self.assertEqual(specular_trace.observe(state(ledger=ledger), {2: 1}, False)["ledger"], [want], ledger)

    def test_forget_requires_all_remaining_rows_of_each_pair(self):
        # Seed 3, call 45. The first payload failed deletion, while the
        # second pair was deleted and its index was uploaded again.
        for remaining, want in (([3, 4, 7, 8], [2]), ([3, 7, 8], [1, 2])):
            run = trace([
                {"name": "archRecord", "who": 1, "state": RECORDED},
                {"name": "archRecord", "who": 1,
                 "state": state(ledger={str(k): "Pending" for k in (3, 4, 7, 8)})},
                {"name": "gcDelete", "outcome": "ok", "state": state(
                    ledger={str(k): "Deleting" for k in remaining}, objects={"7": "Good"},
                    gc={"pc": "GForget", "deleted": [3, 7, 8]})}])
            projected = specular_trace.project(run)["events"][-1]["state"]
            self.assertEqual(projected["gcdel"], want)
            self.assertEqual(projected["obj"][1], "present")

    def test_the_index_object_stands_for_the_pair(self):
        for objects, ledger, want in (({"4": "Good"}, {"3": "Pending", "4": "Pending"}, "absent"),
                                      ({"3": "Good", "4": "Good"}, {"3": "Pending", "4": "Pending"}, "good"),
                                      ({"3": "Good", "4": "Bad"}, {"3": "Pending", "4": "Pending"}, "corrupt"),
                                      ({"3": "Good"}, {"3": "Deleting"}, "present")):
            got = specular_trace.observe(state(objects=objects, ledger=ledger), {2: 1}, False)["obj"]
            self.assertEqual(got, [want], objects)

    def test_a_run_that_the_model_cannot_express_is_refused(self):
        with self.assertRaisesRegex(specular_trace.TraceError, "never in the ledger"):
            specular_trace.project(trace([{"name": "archPutData", "who": 1, "outcome": "ok",
                                           "state": state(objects={"2": "Good"})}]))
        with self.assertRaisesRegex(specular_trace.TraceError, "never had a key"):
            specular_trace.project(trace([{"name": "archPutData", "who": 1, "outcome": "ok",
                                           "state": state(arch={"1": "APutData"})}]))
        with self.assertRaisesRegex(specular_trace.TraceError, "no observed state"):
            specular_trace.project(trace([{"name": "archLoad", "who": 1, "outcome": "ok"}]))

    def test_calls_failed_by_one_timeout_share_the_next_state(self):
        projected = specular_trace.project(trace([
            {"name": "archRecord", "who": 1, "outcome": "fail"},
            {"name": "archRecord", "who": 1, "outcome": "ok", "state": RECORDED}]))
        self.assertEqual(projected["events"][0]["state"], projected["events"][1]["state"])

    def test_event_lines_round_trip(self):
        projected = specular_trace.load(KEPT / "witness-lifecycle_lease-NeverLeaseHeld.json")
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "run.ndjson"
            specular_trace.write_ndjson(path, projected)
            lines = [json.loads(line) for line in path.read_text().splitlines()]
            self.assertEqual(lines[0]["tag"], "config")
            self.assertTrue(all(line["tag"] == "trace" for line in lines[1:]))
            self.assertEqual(specular_trace.load(path), projected)


class TlcInputTest(unittest.TestCase):
    def setUp(self):
        self.lease = specular_trace.load(KEPT / "witness-lifecycle_lease-NeverPublicationFenced.json")
        self.plain = specular_trace.load(KEPT / "witness-lifecycle_impl-NeverStray.json")

    def test_the_first_observation_is_the_empty_state(self):
        obs, first = specular_trace.observations(self.plain)
        self.assertEqual((obs[0]["gen"], obs[0]["windows"], set(obs[0]["ledger"]), first[0]), (0, [], {"none"}, 0))
        self.assertTrue(all(a != b for a, b in zip(obs, obs[1:])))

    def test_the_lease_properties_are_checked_only_with_the_lease(self):
        with_lease, without = specular_trace.trace_config(self.lease), specular_trace.trace_config(self.plain)
        for name in ("MonotoneFencing", "PublicationAuthorized", "ReplayMatchesDigest"):
            self.assertIn(name, with_lease)
            self.assertNotIn(name, without)
        self.assertIn("FencePublication = TRUE", with_lease)
        self.assertIn("FencePublication = FALSE", without)
        for name in specular_trace.INVARIANTS + specular_trace.PROPERTIES:
            self.assertIn(name, with_lease)
            self.assertIn(name, without)

    def test_trace_search_filters_claims_before_enumerating_batches(self):
        for run in (self.lease, self.plain):
            self.assertIn("    Claimable <- TraceClaimable", specular_trace.trace_config(run).splitlines())

    def test_collection_follows_the_projected_ledger(self):
        self.assertIn("Collect = FALSE", specular_trace.trace_config(self.lease))
        self.assertIn("Collect = TRUE", specular_trace.trace_config(self.plain))
        # A single claimed record of a pair is enough, even if the input
        # does not label the call as a claim.
        broken = specular_trace.project(trace([
            {"name": "archRecord", "who": 1, "state": RECORDED},
            {"name": "gcForget", "state": state(ledger={"4": "Pending"})}]))
        self.assertIn("Collect = TRUE", specular_trace.trace_config(broken))

    def test_the_data_module_states_the_switches(self):
        text = specular_trace.data_module(self.plain)
        self.assertNotIn("Derived ==", text)
        self.assertIn("HasLease == FALSE", text)
        self.assertIn("Locate == FALSE", text)

    def test_rejection_only_retries_to_locate_the_call(self):
        rejected = "Model checking completed. No error has been found."
        with tempfile.TemporaryDirectory() as tmp:
            work = pathlib.Path(tmp)
            modes = []

            def run(*args):
                data = (work / "VmtierTraceData.tla").read_text()
                modes.append("Locate == TRUE" in data)
                self.assertNotIn("Derived ==", data)
                return 0, rejected + '\n<<"reached", 2>>', 0.1

            with patch.object(specular_trace, "run_tlc", side_effect=run):
                result = specular_trace.check(self.plain, work, "java", work / "tools.jar")
            self.assertEqual(modes, [False, True])
            _, first = specular_trace.observations(self.plain)
            self.assertEqual((result["outcome"], result["model"], result["step"]),
                             ("rejected", "canonical", first[2]))

    def test_outcomes(self):
        accepted = "Error: Invariant TraceUnfinished is violated."
        self.assertEqual(specular_trace.outcome_of(12, accepted), ("accepted", ""))
        self.assertEqual(specular_trace.outcome_of(12, "Error: Invariant CoverageContiguous is violated."),
                         ("violation", "CoverageContiguous"))
        self.assertEqual(specular_trace.outcome_of(12, "Error: Action property WindowsAppendOnly is violated."),
                         ("violation", "WindowsAppendOnly"))
        self.assertEqual(specular_trace.outcome_of(0, "Model checking completed. No error has been found."), ("rejected", ""))
        self.assertEqual(specular_trace.outcome_of(1, "Parse error")[0], "error")
        # A run that TLC did not finish is never "rejected".
        self.assertEqual(specular_trace.outcome_of(0, "")[0], "error")

    def test_every_control_has_a_kept_run(self):
        runs = [specular_trace.load(path) for path in sorted(KEPT.glob("*.json"))]
        for name in specular_trace.TAMPERS:
            changed = [specular_trace.tampered(run, name) for run in runs]
            self.assertTrue(any(c is not None for c in changed), name)
        # A control changes a copy, never the run.
        self.assertEqual(runs[0], specular_trace.load(sorted(KEPT.glob("*.json"))[0]))


class AuditTest(unittest.TestCase):
    def audit(self, name, change):
        original = (specular.SPEC / name) if (specular.SPEC / name).exists() else specular.DERIVED / name
        with tempfile.TemporaryDirectory() as tmp:
            copy = pathlib.Path(tmp) / name
            copy.write_text(change(original.read_text()))
            return specular.audit_dir(pathlib.Path(tmp))

    def test_an_unchanged_copy_is_not_reported(self):
        self.assertEqual(self.audit("VmtierPublication.tla", lambda text: text), ([], []))

    def test_a_removed_invariant_is_weaker(self):
        changed, weaker = self.audit("VmtierPublication_Collect.cfg", lambda t: t.replace("    StoredObjectsAccounted\n", ""))
        self.assertEqual(changed, ["VmtierPublication_Collect.cfg"])
        self.assertEqual(weaker, ["VmtierPublication_Collect.cfg: INVARIANTS no longer has StoredObjectsAccounted"])

    def test_a_changed_expectation_or_bound_is_weaker(self):
        _, weaker = self.audit("VmtierPublication_NoReadBack.cfg", lambda t: t.replace("expect: violation", "expect: pass   \\* was violation"))
        self.assertIn("VmtierPublication_NoReadBack.cfg: the expected outcome changed", weaker)
        _, weaker = self.audit("VmtierPublication_Collect.cfg", lambda t: t.replace("MaxAttempts = 2", "MaxAttempts = 1"))
        self.assertEqual(weaker, ["VmtierPublication_Collect.cfg: the constant MaxAttempts changed from 2 to 1"])

    def test_removing_the_second_collector_is_weaker(self):
        name = "VmtierPublication_TwoCollectors.cfg"
        _, weaker = self.audit(name, lambda t: t.replace("    Collectors <- TwoCollectors\n", ""))
        self.assertEqual(weaker, [f"{name}: the constant Collectors changed from TwoCollectors to None"])

    def test_a_removed_step_or_an_added_assumption_is_weaker(self):
        _, weaker = self.audit("VmtierPublication.tla", lambda t: t.replace(" \\/ GcAbandon(c)", ""))
        self.assertEqual(weaker, ["VmtierPublication.tla: Next no longer has the step GcAbandon"])
        _, weaker = self.audit("VmtierPublication.tla", lambda t: t.replace("Indexes == ", "ASSUME ~Collect\nIndexes == "))
        self.assertEqual(weaker, ["VmtierPublication.tla: an ASSUME was added"])
        _, weaker = self.audit("VmtierPublication.tla", lambda t: t.replace("TokensUnique ==", "TokensUniqueOld =="))
        self.assertEqual(weaker, ["VmtierPublication.tla: the definition TokensUnique is gone"])

    def test_an_added_check_is_not_weaker(self):
        changed, weaker = self.audit("VmtierPublication_Collect.cfg", lambda t: t.replace("    TypeOK\n", "    TypeOK\n    Extra\n"))
        self.assertEqual((changed, weaker), (["VmtierPublication_Collect.cfg"], []))


class CommandTest(unittest.TestCase):
    def test_a_command_with_agents_needs_the_flag(self):
        for command in specular.AI_COMMANDS:
            with tempfile.TemporaryDirectory() as tmp:
                self.assertEqual(specular.main(["--home", tmp, "--state", tmp, command]), 1, command)

    def test_the_derived_configurations_state_their_outcome(self):
        configs = sorted(specular.DERIVED.glob("VmtierPublicationImpl_*.cfg"))
        self.assertGreaterEqual(len(configs), 9)
        for config in configs:
            specular.tlc_runner.parse_expectation(config.read_text())
            self.assertIn("SPECIFICATION ImplSpec", config.read_text(), config.name)

    def test_every_canonical_property_is_checked_on_the_derived_module(self):
        for name in ("Collect", "RetainCollect", "Multipart", "CompactReplay"):
            canonical = specular.config_checks((specular.SPEC / f"VmtierPublication_{name}.cfg").read_text())
            derived = specular.config_checks((specular.DERIVED / f"VmtierPublicationImpl_{name}.cfg").read_text())
            for section in canonical:
                self.assertLessEqual(canonical[section], derived[section], name)

    def test_the_mutant_verdicts_name_every_mutant(self):
        verdicts = json.loads((specular.DERIVED / "mutants.json").read_text())["verdicts"]
        mutants = json.loads((REPO / "specs" / "mutants.json").read_text())["mutants"]
        self.assertEqual(sorted(verdicts), sorted(m["id"] for m in mutants))


if __name__ == "__main__":
    unittest.main()
