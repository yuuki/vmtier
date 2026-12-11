import json
import pathlib
import re
import unittest

import spectrace

REPO = pathlib.Path(__file__).resolve().parent.parent


def big(n):
    return {"#bigint": str(n)}


def tag(name):
    return {"tag": name, "value": {"#tup": []}}


def itf_state(last, **overrides):
    """An ITF state of the life-cycle model with two keys."""
    s = {
        "generation": big(0), "coverage": big(0), "start": big(0), "windows": {"#set": []},
        "objects": {"#map": [[big(1), tag("Absent")], [big(2), tag("Absent")]]},
        "ledger": {"#map": [[big(1), tag("NoRec")], [big(2), tag("NoRec")]]},
        "at": {"#map": [[big(1), big(0)], [big(2), big(0)]]},
        "arch": {"#map": [[big(1), {"pc": tag("AIdle"), "att": big(0), "idx": big(0), "gen": big(0)}]]},
        "gc": {"pc": tag("GIdle"), "todo": {"#set": []}, "rank": {"#map": [[big(1), big(0)], [big(2), big(0)]]},
               "deleted": {"#set": []}, "failed": {"#set": []}},
    }
    s.update(overrides)
    return {"#meta": {"index": 0}, "m::lifecycle::s": s,
            "m::lifecycle::last": {"name": last[0], "who": big(last[1]), "outcome": last[2], "t": big(last[3])}}


class ITFTest(unittest.TestCase):
    def test_plain_values(self):
        value = {"a": big(3), "b": {"#set": [big(1), big(2)]}, "c": {"#map": [[big(1), tag("Good")]]}, "d": tag("AIdle")}
        self.assertEqual(spectrace.plain(value), {"a": 3, "b": [1, 2], "c": {1: "Good"}, "d": "AIdle"})

    def test_steps_carry_the_action_and_the_observable_state(self):
        recorded = {
            "ledger": {"#map": [[big(1), tag("Pending")], [big(2), tag("Pending")]]},
            "at": {"#map": [[big(1), big(1)], [big(2), big(1)]]},
            "arch": {"#map": [[big(1), {"pc": tag("ARecorded"), "att": big(1), "idx": big(0), "gen": big(0)}]]},
        }
        claimed = dict(recorded, ledger={"#map": [[big(1), tag("Deleting")], [big(2), tag("Deleting")]]},
                       gc={"pc": tag("GDeleting"), "todo": {"#set": [big(1), big(2)]},
                           "rank": {"#map": [[big(1), big(1)], [big(2), big(2)]]},
                           "deleted": {"#set": []}, "failed": {"#set": []}})
        states = [itf_state(("init", 0, "ok", 0)), itf_state(("archRecord", 1, "ok", 0), **recorded),
                  itf_state(("gcClaim", 0, "ok", 1), **claimed), itf_state(("gcCrash", 0, "ok", 0), **claimed)]
        steps = spectrace.lifecycle_steps(states)
        self.assertEqual([s["name"] for s in steps], ["archRecord", "gcClaim", "gcCrash"])
        self.assertEqual(steps[0]["who"], 1)
        self.assertEqual(steps[0]["state"]["ledger"], {"1": "Pending", "2": "Pending"})
        self.assertEqual(steps[0]["state"]["order"], [[1, 2]])
        # The claim's threshold is named by the oldest key recorded at it.
        self.assertEqual(steps[1]["upto"], 1)
        self.assertEqual(steps[1]["state"]["gc"], {"pc": "GDeleting", "next": 1})
        # A crash has neither an outcome nor an archiver here.
        self.assertNotIn("outcome", steps[2])
        self.assertNotIn("who", steps[2])

    def test_instance_params_come_from_the_model_file(self):
        params = spectrace.instance_params(REPO / "specs" / "lifecycle.qnt", "lifecycle_batch_one")
        self.assertEqual((params["NUM_WINDOWS"], params["BATCH"]), (1, 1))
        with self.assertRaises(spectrace.TraceError):
            spectrace.instance_params(REPO / "specs" / "lifecycle.qnt", "no_such_module")


class ValidationTest(unittest.TestCase):
    def trace(self):
        state = {"generation": 0, "coverage": 0, "start": 0, "windows": {}, "objects": {"2": "Good"},
                 "ledger": {"1": "Pending", "2": "Pending"}, "order": [[1, 2]], "arch": {"1": "APutData"},
                 "gc": {"pc": "GIdle"}}
        return {"spec": "lifecycle.qnt", "params": {"NUM_WINDOWS": 2, "BATCH": 4}, "steps": [
            {"name": "archLoad", "who": 1, "outcome": "ok"},
            {"name": "archRecord", "who": 1, "outcome": "ok"},
            {"name": "archPutData", "who": 1, "outcome": "ok", "state": state},
            {"name": "gcClaim", "outcome": "lost", "upto": 1},
            {"name": "archCrash", "who": 1},
            {"name": "retire"},
        ]}

    def test_actions(self):
        steps = self.trace()["steps"]
        self.assertEqual([spectrace.lifecycle_action(s) for s in steps],
                         ['archLoad(1, "ok")', 'archRecord(1, "ok")', 'archPutData(1, "ok")',
                          'gcClaim(s.at.get(1), "lost")', "archCrash(1)", "retire"])
        self.assertEqual(spectrace.lifecycle_action({"name": "gcClaim", "outcome": "ok"}), 'gcClaim(0, "ok")')
        with self.assertRaises(spectrace.TraceError):
            spectrace.lifecycle_action({"name": "formatDisk"})

    def test_module_bounds_follow_the_trace(self):
        text = spectrace.lifecycle_module(self.trace(), "trace_x")
        self.assertIn("module trace_x {", text)
        for const in ("NUM_WINDOWS = 2", "BATCH = 4", "MAX_ATTEMPTS = 1", "MAX_FAULTS = 1", "MAX_CRASHES = 1",
                      "MAX_CLAIMS = 1", "REQUIRE_PENDING = true", "READ_BACK = true"):
            self.assertIn(const, text)
        self.assertEqual(text.count(".then("), 6)
        self.assertEqual(text.count(".expect("), 1)
        self.assertIn("s.objects.get(k) == (if (k == 2) Good else Absent)", text)
        self.assertIn("s.at.get(1) == s.at.get(2)", text)

    def test_every_switch_of_the_model_is_set(self):
        model = (REPO / "specs" / "lifecycle.qnt").read_text()
        impl = model[model.index("module lifecycle_impl"):]
        for switch in spectrace.LIFECYCLE_SWITCHES:
            self.assertIn(f"const {switch}: bool", model)
            self.assertIn(f"{switch} = true", impl[:impl.index("}")])
        # A switch added to the model must be added here, or a recorded
        # trace would be checked against a model without it.
        self.assertEqual(len(re.findall(r"^  const \w+: bool$", model, re.M)), len(spectrace.LIFECYCLE_SWITCHES))

    def test_rejection_names_the_step(self):
        trace = self.trace()
        # Quint prints a frame for the initial state and for each step that
        # it tried, the failed one included: four frames are step 3.
        self.assertIn("step 3 of 6: after", spectrace.rejection(trace, "Error [QNT508]: Expect condition", 4))
        self.assertIn("step 3 of 6: the model cannot take", spectrace.rejection(trace, "Error [QNT511]", 4))
        with self.assertRaises(spectrace.TraceError):
            spectrace.rejection(trace, "some crash", 1)

    def test_a_trace_that_cannot_be_compared_is_refused(self):
        state = self.trace()["steps"][2]["state"]
        base = {"spec": "lifecycle.qnt", "params": {"NUM_WINDOWS": 2, "BATCH": 4}}
        path = pathlib.Path("t.json")
        good = dict(base, steps=[{"name": "archLoad", "who": 1, "outcome": "ok", "state": state}])
        spectrace.check_recorded(path, good)
        without_order = dict(state, order=[])
        without_arch = {k: v for k, v in state.items() if k != "arch"}
        deleting = dict(state, gc={"pc": "GDeleting"})
        for bad in (dict(base, steps=[]),
                    {"spec": "lifecycle.qnt", "steps": good["steps"]},
                    dict(base, steps=[{"name": "archLoad", "who": 1, "outcome": "ok"}]),
                    dict(base, steps=[{"name": "archLoad", "who": 1, "outcome": "ok", "state": without_order}]),
                    dict(base, steps=[{"name": "archLoad", "who": 1, "outcome": "ok", "state": without_arch}]),
                    dict(base, steps=[{"name": "gcClaim", "outcome": "ok", "state": deleting}])):
            with self.assertRaises(spectrace.TraceError):
                spectrace.check_recorded(path, bad)
        # Calls that one timeout failed share the state after the last.
        spectrace.check_recorded(path, dict(base, steps=[{"name": "archRecord", "who": 1, "outcome": "fail"}] + good["steps"]))

    def test_every_witness_of_the_model_has_a_kept_trace(self):
        kept = REPO / "internal" / "archive" / "testdata" / "lifecycle"
        checks = spectrace.witness_checks("lifecycle.qnt")
        self.assertGreaterEqual(len(checks), 10)
        for main, definition in checks:
            path = kept / (spectrace.witness_name(main, definition) + ".json")
            self.assertTrue(path.exists(), f"{path.name} is missing; run `make lifecycle-witnesses`")
            self.assertEqual(json.loads(path.read_text())["main"], main)

    def test_kept_traces_are_traces_of_the_model(self):
        files = sorted((REPO / "internal" / "archive" / "testdata" / "lifecycle").glob("*.json"))
        self.assertTrue(files)
        for path in files:
            trace = json.loads(path.read_text())
            self.assertEqual(trace["spec"], "lifecycle.qnt", path)
            for step in trace["steps"]:
                spectrace.lifecycle_action(step)


if __name__ == "__main__":
    unittest.main()
