import argparse
import contextlib
import io
import json
import pathlib
import re
import subprocess
import tempfile
import unittest
from unittest import mock

import spectrace

REPO = pathlib.Path(__file__).resolve().parent.parent


def big(n):
    return {"#bigint": str(n)}


def tag(name):
    return {"tag": name, "value": {"#tup": []}}


def idle_rep(**fields):
    """A compactor or a backfiller of the model, idle unless fields say otherwise."""
    rep = {"pc": tag("RIdle"), "cov": big(0), "st": big(0), "lo": big(0), "hi": big(0), "src": {"#set": []},
           "n": big(0), "att": big(0), "adds": {"#set": []}}
    rep.update(fields)
    return rep


def itf_state(last, lo=0, hi=0, **overrides):
    """An ITF state of the life-cycle model with two keys."""
    s = {
        "generation": big(0), "coverage": big(0), "start": big(0), "windows": {"#set": []},
        "comp": idle_rep(), "bf": idle_rep(), "late": {"#set": []},
        "objects": {"#map": [[big(1), tag("Absent")], [big(2), tag("Absent")]]},
        "ledger": {"#map": [[big(1), tag("NoRec")], [big(2), tag("NoRec")]]},
        "at": {"#map": [[big(1), big(0)], [big(2), big(0)]]},
        "arch": {"#map": [[big(1), {"pc": tag("AIdle"), "att": big(0), "idx": big(0), "gen": big(0)}]]},
        "gc": {"pc": tag("GIdle"), "todo": {"#set": []}, "rank": {"#map": [[big(1), big(0)], [big(2), big(0)]]},
               "deleted": {"#set": []}, "failed": {"#set": []}},
    }
    s.update(overrides)
    return {"#meta": {"index": 0}, "m::lifecycle::s": s,
            "m::lifecycle::last": {"name": last[0], "who": big(last[1]), "outcome": last[2], "t": big(last[3]),
                                   "lo": big(lo), "hi": big(hi)}}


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

    def test_steps_of_replacements(self):
        def window(lo, hi, att, fill=()):
            return {"lo": big(lo), "hi": big(hi), "att": big(att), "fill": {"#set": [big(i) for i in fill]}}
        two = {"#set": [window(1, 2, 2), window(0, 1, 1)]}
        reading = idle_rep(pc=tag("RSelected"), src=two, n=big(3), hi=big(2))
        states = [itf_state(("init", 0, "ok", 0)),
                  itf_state(("lateWrite", 0, "ok", 0), lo=1, hi=2, windows=two, late={"#set": [big(1)]}),
                  itf_state(("bfLoad", 0, "ok", 0), lo=1, hi=2, windows=two, bf=idle_rep(pc=tag("RLoaded"), lo=big(1), hi=big(2))),
                  itf_state(("compGet", 0, "ok", 0), windows=two, comp=reading),
                  itf_state(("compCommit", 0, "lost", 0), windows={"#set": [window(0, 2, 3, fill=(1,))]})]
        steps = spectrace.lifecycle_steps(states)
        self.assertEqual({k: v for k, v in steps[0].items() if k != "state"}, {"name": "lateWrite", "lo": 1, "hi": 2})
        self.assertEqual(steps[0]["state"]["late"], [1])
        # The windows are listed oldest first.
        self.assertEqual(steps[0]["state"]["windows"], [{"lo": 0, "hi": 1, "att": 1, "fill": []}, {"lo": 1, "hi": 2, "att": 2, "fill": []}])
        self.assertEqual((steps[1]["lo"], steps[1]["hi"], steps[1]["outcome"]), (1, 2, "ok"))
        self.assertEqual(steps[1]["state"]["bf"], {"pc": "RLoaded"})
        # The fourth source object is the payload of the second window: key 4.
        self.assertEqual(steps[2]["state"]["comp"], {"pc": "RSelected", "next": 4})
        self.assertEqual(steps[3]["state"]["windows"], [{"lo": 0, "hi": 2, "att": 3, "fill": [1]}])
        self.assertEqual([spectrace.lifecycle_action(s) for s in steps],
                         ["lateWrite(1)", 'bfLoad(1, 2, "ok")', 'compGet("ok")', 'compCommit("lost")'])
        expectation = spectrace.lifecycle_expectation(steps[2]["state"])
        self.assertIn("sourceKey(s.comp) == Set(4)", expectation)
        self.assertIn("{ lo: 1, hi: 2, att: 2, fill: Set() }", expectation)

    def test_attempts_of_a_recorded_trace(self):
        staged = {"comp": {"pc": "RStaged"}, "bf": {"pc": "RIdle"}}
        reading = {"comp": {"pc": "RSelected"}, "bf": {"pc": "RIdle"}}
        steps = [{"name": "archLoad", "who": 1, "outcome": "ok"}, {"name": "archLoad", "who": 1, "outcome": "fail"},
                 {"name": "compGet", "outcome": "ok", "state": reading}, {"name": "compGet", "outcome": "ok", "state": staged},
                 {"name": "bfGet", "outcome": "fail"}]
        self.assertEqual(spectrace.attempts_taken(steps), 2)

    def test_instance_params_come_from_the_model_file(self):
        params = spectrace.instance_params(REPO / "specs" / "lifecycle.qnt", "lifecycle_batch_one")
        self.assertEqual((params["NUM_WINDOWS"], params["BATCH"]), (1, 1))
        with self.assertRaises(spectrace.TraceError):
            spectrace.instance_params(REPO / "specs" / "lifecycle.qnt", "no_such_module")


class GenerateTest(unittest.TestCase):
    """How `generate` reads the end of a Quint run."""

    def run_generate(self, returncode, stdout=""):
        done = subprocess.CompletedProcess([], returncode, stdout, "")
        with tempfile.TemporaryDirectory() as out:
            args = argparse.Namespace(spec="lifecycle.qnt", main="lifecycle_replace", seed="357", steps=60,
                                      step="sampleStep", witness=None, samples=10, traces=10, invariant="Safety",
                                      name=None, out=pathlib.Path(out), npm="npm")
            err = io.StringIO()
            with mock.patch.object(spectrace, "quint_env", return_value=(pathlib.Path("quint"), {})), \
                    mock.patch.object(spectrace.subprocess, "run", return_value=done), \
                    contextlib.redirect_stderr(err):
                status = spectrace.generate(args)
        return status, err.getvalue()

    def test_a_crash_of_quint_is_not_a_violation_of_the_model(self):
        # The weekly verify run of 2026-12-17: Node.js ran out of heap and
        # was stopped by SIGABRT, and the report said the model violates Safety.
        status, err = self.run_generate(-6, "FATAL ERROR: ... JavaScript heap out of memory")
        self.assertEqual(status, 1)
        self.assertIn("lifecycle_replace: quint was stopped by signal 6 and reported no violation", err)
        self.assertNotIn("violates", err)
        status, err = self.run_generate(1)
        self.assertEqual(status, 1)
        self.assertIn("quint failed with exit status 1 and reported no violation", err)

    def test_a_violation_is_reported_as_one(self):
        status, err = self.run_generate(1, "[violation] Found an issue")
        self.assertEqual(status, 1)
        self.assertIn("lifecycle_replace: the model violates Safety", err)


class ValidationTest(unittest.TestCase):
    def trace(self):
        state = {"generation": 0, "coverage": 0, "start": 0, "windows": [], "objects": {"2": "Good"},
                 "ledger": {"1": "Pending", "2": "Pending"}, "order": [[1, 2]], "arch": {"1": "APutData"},
                 "gc": {"pc": "GIdle"}, "comp": {"pc": "RIdle"}, "bf": {"pc": "RIdle"}, "late": []}
        return {"spec": "lifecycle.qnt", "params": {"NUM_WINDOWS": 2, "BATCH": 4, "TARGET": 2}, "steps": [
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
        # The observed state after step 3 is a condition of step 4.
        self.assertEqual(text.count(".expect("), 0)
        self.assertIn("action step4 = all { and { s.generation == 0", text)
        self.assertIn(', gcClaim(s.at.get(1), "lost") }', text)
        self.assertIn("action step6 = retire\n", text)
        self.assertIn("s.comp.pc == RIdle", text)
        # Every compared state must also keep the model's invariants.
        self.assertIn("s.late == Set(), Safety }", text)
        # The check of a kept witness trace: the bounds of the instance, and
        # a final state that refutes the witness.
        constants = spectrace.instance_constants(REPO / "specs" / "lifecycle.qnt", "lifecycle_batch_one")
        self.assertIn("MAX_CLAIMS = 3", constants)
        self.assertNotIn("\n", constants)
        kept = dict(self.trace(), steps=self.trace()["steps"][:3])
        witness = spectrace.lifecycle_module(kept, "w", constants=constants, reaches="NeverStray")
        self.assertIn("import lifecycle(" + constants + ').* from "./lifecycle"', witness)
        self.assertIn("s.late == Set(), Safety }, not(NeverStray), s' = s, last' = last }", witness)
        with self.assertRaises(spectrace.TraceError):
            spectrace.instance_constants(REPO / "specs" / "lifecycle.qnt", "no_such_instance")
        # The diagnosis of a failure at step 4: the first three steps, then
        # the state after them as an expectation.
        short = spectrace.lifecycle_module(self.trace(), "trace_x", upto=3)
        self.assertEqual((short.count(".then("), short.count(".expect(")), (3, 1))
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
        for switch in spectrace.PROCESS_SWITCHES + spectrace.STORE_SWITCHES:
            self.assertIn(f"const {switch}: bool", model)
        self.assertEqual(len(re.findall(r"^  const \w+: bool$", model, re.M)),
                         len(spectrace.LIFECYCLE_SWITCHES) + len(spectrace.PROCESS_SWITCHES) + len(spectrace.STORE_SWITCHES))

    def test_the_archiver_lease(self):
        # The lease row and the held tokens are part of the state of an
        # instance with the lease, and of no other.
        leased = {
            "arch": {"#map": [[big(1), {"pc": tag("AIdle"), "att": big(0), "idx": big(0), "gen": big(0)}]]},
            "lease": {"owner": big(2), "token": big(3), "live": True},
            "held": {"#map": [[big(1), big(0)], [big(2), big(3)]]},
        }
        states = [itf_state(("init", 0, "ok", 0)), itf_state(("leaseAcquire", 2, "ok", 0), **leased)]
        step = spectrace.lifecycle_steps(states, True)[0]
        self.assertEqual((step["name"], step["who"]), ("leaseAcquire", 2))
        self.assertEqual((step["state"]["lease"], step["state"]["held"]), ({"owner": 2, "token": 3, "live": True}, {"1": 0, "2": 3}))
        self.assertNotIn("lease", spectrace.lifecycle_steps(states)[0]["state"])
        expectation = spectrace.lifecycle_expectation(step["state"])
        self.assertIn("s.lease == { owner: 2, token: 3, live: true }", expectation)
        self.assertIn("s.held.get(2) == 3", expectation)
        self.assertEqual([spectrace.lifecycle_action(s) for s in (
            {"name": "leaseAcquire", "who": 2, "outcome": "lost"}, {"name": "leaseExpire"},
            {"name": "compLoad", "who": 1, "outcome": "ok"}, {"name": "compLoad", "outcome": "ok"})],
            ['leaseAcquire(2, "lost")', "leaseExpire", 'compLoad(1, "ok")', 'compLoad(0, "ok")'])
        # The run says whether its catalog had a lease, and every acquisition
        # may take a token.
        trace = dict(self.trace(), params=dict(self.trace()["params"], LEASE=1))
        trace["steps"] = [{"name": "leaseAcquire", "who": 1, "outcome": "ok"}] + trace["steps"]
        module = spectrace.lifecycle_module(trace, "t")
        self.assertIn("LEASE = true", module)
        self.assertIn("MAX_TOKENS = 1", module)
        self.assertIn("LEASE = false", spectrace.lifecycle_module(self.trace(), "t"))
        self.assertEqual(spectrace.instance_params(REPO / "specs" / "lifecycle.qnt", "lifecycle_lease").get("LEASE"), 1)
        # A recorded run with the lease must observe the lease.
        recorded = {"params": dict(self.trace()["params"], LEASE=1), "steps": [dict(self.trace()["steps"][2])]}
        with self.assertRaises(spectrace.TraceError):
            spectrace.check_recorded(pathlib.Path("x.json"), recorded)
        # ... the token of every process, and no step that the model does
        # not have together with the lease.
        step = recorded["steps"][0]
        state = dict(step["state"], order=[], lease={"owner": 1, "token": 1, "live": True}, held={a: 1 for a in step["state"]["arch"]})
        complete = dict(recorded, steps=[dict(step, state=state)])
        spectrace.check_recorded(pathlib.Path("x.json"), complete)
        for broken in (dict(step, state=dict(state, held={})),
                       dict(step, state=dict(state, held=dict(state["held"], **{"9": 1}))),
                       dict(step, name="gcClaim", state=state), dict(step, name="bfLoad", state=state),
                       dict(step, name="retire", state=state)):
            with self.assertRaises(spectrace.TraceError):
                spectrace.check_recorded(pathlib.Path("x.json"), dict(recorded, steps=[broken]))
        # A witness that only the model checker reaches has no kept trace.
        self.assertNotIn(("lifecycle_lease", "NeverFencedAfterSuccessor"), spectrace.witness_checks("lifecycle.qnt"))
        self.assertIn(("lifecycle_lease", "NeverTakenOver"), spectrace.witness_checks("lifecycle.qnt"))

    def test_multipart_uploads(self):
        # The state of an upload follows the program counter, and the open
        # uploads and the recorded upload IDs are part of the state.
        uploading = {
            "ledger": {"#map": [[big(1), tag("Pending")], [big(2), tag("Pending")]]},
            "at": {"#map": [[big(1), big(1)], [big(2), big(1)]]},
            "arch": {"#map": [[big(1), {"pc": tag("APutData"), "mp": tag("MPart1"), "att": big(1), "idx": big(0), "gen": big(0)}]]},
            "mpu": {"#map": [[big(1), big(1)], [big(2), big(-1)]]},
            "uploads": {"#set": [big(1)]},
        }
        steps = spectrace.lifecycle_steps([itf_state(("init", 0, "ok", 0)), itf_state(("archMpPart", 1, "ok", 0), **uploading)])
        state = steps[0]["state"]
        self.assertEqual((steps[0]["name"], steps[0]["who"]), ("archMpPart", 1))
        self.assertEqual((state["arch"], state["mpu"], state["uploads"]), ({"1": "APutData/MPart1"}, {"1": 1}, [1]))
        expectation = spectrace.lifecycle_expectation(state)
        self.assertIn("s.arch.get(1).pc == APutData and s.arch.get(1).mp == MPart1", expectation)
        self.assertIn("KEYS.forall(k => s.mpu.get(k) == (if (k == 1) 1 else -1))", expectation)
        self.assertIn("s.uploads == Set(1)", expectation)
        # A state of a run without multipart uploads names none, and the
        # model must then have none.
        plain = spectrace.lifecycle_expectation(self.trace()["steps"][2]["state"])
        self.assertIn("s.arch.get(1).pc == APutData and s.arch.get(1).mp == MNo", plain)
        self.assertIn("KEYS.forall(k => s.mpu.get(k) == (-1)), s.uploads == Set()", plain)
        self.assertEqual([spectrace.lifecycle_action({"name": name, "who": 2, "outcome": "lost"})
                          for name in ("archMpCreate", "compMpPart", "bfMpAbort", "gcAbort")],
                         ['archMpCreate(2, "lost")', 'compMpPart("lost")', 'bfMpAbort("lost")', 'gcAbort("lost")'])
        # The run says which store it had.
        self.assertIn("MULTIPART = false", spectrace.lifecycle_module(self.trace(), "t"))
        multipart = dict(self.trace(), params=dict(self.trace()["params"], MULTIPART=1))
        self.assertIn("MULTIPART = true", spectrace.lifecycle_module(multipart, "t"))
        params = spectrace.instance_params(REPO / "specs" / "lifecycle.qnt", "lifecycle_multipart")
        self.assertEqual(params.get("MULTIPART"), 1)
        self.assertNotIn("MULTIPART", spectrace.instance_params(REPO / "specs" / "lifecycle.qnt", "lifecycle_impl"))

    def test_search_positions(self):
        # A position at the start is left out, and the model must have it then.
        resumed = {"resume": {"#map": [[big(0), big(2)], [big(1), big(0)]]}}
        steps = spectrace.lifecycle_steps([itf_state(("init", 0, "ok", 0)), itf_state(("compSelect", 0, "slow", 0), **resumed)])
        state = steps[0]["state"]
        self.assertEqual(state["resume"], {"0": 2})
        self.assertIn("s.resume.keys().forall(a => s.resume.get(a) == (if (a == 0) 2 else 0))",
                      spectrace.lifecycle_expectation(state))
        plain = self.trace()["steps"][2]["state"]
        self.assertNotIn("resume", plain)
        self.assertIn("s.resume.keys().forall(a => s.resume.get(a) == (0))", spectrace.lifecycle_expectation(plain))
        self.assertEqual(spectrace.lifecycle_action(steps[0]), 'compSelect("slow")')
        base = {"spec": "lifecycle.qnt", "params": {"NUM_WINDOWS": 4, "BATCH": 4, "TARGET": 2}}
        step = {"name": "archLoad", "who": 1, "outcome": "ok"}
        spectrace.check_recorded(pathlib.Path("x.json"), dict(base, steps=[dict(step, state=dict(plain, resume={"0": 2}))]))
        # A value that is no base window, and a process that the model of a
        # run without the lease does not have.
        for bad in ({"0": "s.start"}, {"0": 0}, {"1": 2}, [2]):
            with self.assertRaises(spectrace.TraceError):
                spectrace.check_recorded(pathlib.Path("x.json"), dict(base, steps=[dict(step, state=dict(plain, resume=bad))]))
        # A check can ask for longer samples than the others and name a seed.
        self.assertEqual(spectrace.witness_sampling("lifecycle.qnt", "lifecycle_compact_resume", "NeverCompactionWrapped", 60, "0x1"),
                         (80, "0x27b3232"))
        self.assertEqual(spectrace.witness_sampling("lifecycle.qnt", "lifecycle_compact", "NeverCompacted", 60, "0x1"), (60, "0x1"))

    def test_rejection_names_the_step(self):
        trace = self.trace()
        # Quint prints a frame for the initial state and for each step that
        # it tried, the failed one included: five frames are step 4.
        self.assertEqual(spectrace.failed_step(trace, 5), 4)
        # The replay stops at step 4 when the state after step 3 differs, or
        # when the model cannot take step 4.
        self.assertIn("step 3 of 6: after", spectrace.rejection(trace, 4, True))
        self.assertIn("step 4 of 6: the model cannot take", spectrace.rejection(trace, 4, False))
        with self.assertRaises(spectrace.TraceError):
            spectrace.failed_step(trace, 1)

    def test_a_trace_that_cannot_be_compared_is_refused(self):
        state = self.trace()["steps"][2]["state"]
        base = {"spec": "lifecycle.qnt", "params": {"NUM_WINDOWS": 2, "BATCH": 4, "TARGET": 2}}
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
        for bad_state in (dict(state, generation="s.generation"), dict(state, arch={}), dict(state, comp={"pc": "RSelected"})):
            with self.assertRaises(spectrace.TraceError):
                spectrace.check_recorded(path, dict(base, steps=[{"name": "archLoad", "who": 1, "outcome": "ok", "state": bad_state}]))
        # A step without an outcome cannot be one that a timeout failed.
        with self.assertRaises(spectrace.TraceError):
            spectrace.check_recorded(path, dict(base, steps=[{"name": "retire", "outcome": "fail"}] + good["steps"]))
        # Calls that one timeout failed share the state after the last.
        spectrace.check_recorded(path, dict(base, steps=[{"name": "archRecord", "who": 1, "outcome": "fail"}] + good["steps"]))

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
        kept = (spectrace.REPO / "internal/archive/testdata/lifecycle").glob("witness-lifecycle_lease-*.json")
        self.assertTrue(any(retries(json.loads(path.read_text())["steps"]) for path in kept))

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
