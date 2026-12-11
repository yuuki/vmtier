package archive

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"testing"
	"testing/synctest"

	"github.com/yuuki/vmtier/internal/simtest"
)

// Deterministic simulation of the object life cycle.
//
// A seed decides everything that the code does not: which process takes the
// next step, whether a call fails, loses its reply or stores a damaged
// object, when a process crashes, when the object store is unavailable for a
// while, when the deadline of an attempt passes, how old a key must be for
// the collector, and when Cold retention retires a window. The processes are the real
// Archiver and Collector, and in the second run of every seed also the real
// Compactor and Backfiller with an administrator who writes late samples to
// the source, on a real SQLite catalog and a real directory
// store; the clock is virtual (testing/synctest) and the source is served in
// process. After every step the test checks the safety properties on the
// catalog, the ledger and the store.
//
// The same seed gives the same run: TestLifecycleSimulationIsDeterministic
// checks it. internal/simtest states what the simulation does not control.
//
// Every seed gives two runs. The first has no compaction and no backfill: it
// is the run that the seed had before those processes were added. The second
// ("<seed>-replace") has both, on two to four windows.
//
// Environment:
//
//	VMTIER_DST_SEED    run this one seed
//	VMTIER_DST_MODE    "base" or "replace": only that run of every seed
//	VMTIER_DST_SEEDS   the number of seeds to run (default 40)
//	VMTIER_DST_BASE    the first seed (default 1)
//	VMTIER_DST_STEPS   the steps of one run (default 60)
//	VMTIER_DST_TRACES  write each run as a trace to this directory, for
//	                   scripts/spectrace.py validate
//	VMTIER_VERIFY_ARTIFACTS  keep the trace of a failed run in this directory

func envInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 0 {
		t.Fatalf("%s=%q is not a nonnegative integer", name, value)
	}
	return n
}

func TestLifecycleSimulation(t *testing.T) {
	steps := envInt(t, "VMTIER_DST_STEPS", 60)
	base, count := envInt(t, "VMTIER_DST_BASE", 1), envInt(t, "VMTIER_DST_SEEDS", 40)
	if one := os.Getenv("VMTIER_DST_SEED"); one != "" {
		base, count = envInt(t, "VMTIER_DST_SEED", 0), 1
	}
	if count < 1 {
		t.Fatal("no seed to run")
	}
	seeds := make([]int, 0, count+len(lifecycleRegressionSeeds))
	for seed := base; seed < base+count; seed++ {
		seeds = append(seeds, seed)
	}
	if os.Getenv("VMTIER_DST_SEED") == "" {
		seeds = append(seeds, lifecycleRegressionSeeds...)
	}
	mode := os.Getenv("VMTIER_DST_MODE")
	if mode != "" && mode != "base" && mode != "replace" {
		t.Fatalf("VMTIER_DST_MODE=%q is neither base nor replace", mode)
	}
	// The replacements that the runs with compaction and backfill committed
	// before their recovery, while faults and crashes were possible.
	underFaults, replaceRuns := 0, 0
	for _, seed := range seeds {
		for _, replacements := range []bool{false, true} {
			name := strconv.Itoa(seed)
			if replacements {
				name += "-replace"
			}
			if (mode == "base" && replacements) || (mode == "replace" && !replacements) {
				continue
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					run := runLifecycleSimulation(t, uint64(seed), steps, replacements)
					if replacements {
						replaceRuns++
						underFaults += run.replacedUnderFaults
					}
					if dir := os.Getenv("VMTIER_DST_TRACES"); dir != "" {
						if err := simtest.WriteTrace(filepath.Join(dir, "dst-"+name+".json"), run.trace); err != nil {
							t.Fatal(err)
						}
					}
				})
			})
		}
	}
	// The runs with compaction and backfill must not leave all replacements
	// to the recovery, which has no fault: the steps of a compaction would
	// then never meet a fault, a crash or another process.
	if replaceRuns >= 20 && underFaults == 0 && !t.Failed() {
		t.Fatalf("%d runs with compaction and backfill committed no replacement before their recovery", replaceRuns)
	}
	if replaceRuns > 0 {
		t.Logf("%d runs with compaction and backfill committed %d replacements before their recovery", replaceRuns, underFaults)
	}
}

// lifecycleRegressionSeeds are seeds of runs that once failed. They run with
// every TestLifecycleSimulation, after the seeds that the environment asks
// for. Add the seed of a failure here, with what it showed; never remove one.
var lifecycleRegressionSeeds = []int{}

// The same seed must give the same calls, with the same keys, uploaded
// bytes, times and results, and the same states. Seeds 1 and 33 include
// timeouts, 14 crashes. Each seed is checked without and with compaction and
// backfill.
func TestLifecycleSimulationIsDeterministic(t *testing.T) {
	for _, seed := range []uint64{1, 3, 14, 17, 33, 4242, 4, 16, 40} {
		for _, replacements := range []bool{false, true} {
			var digests [2]string
			for i := range digests {
				synctest.Test(t, func(t *testing.T) { digests[i] = runLifecycleSimulation(t, seed, 80, replacements).digest })
			}
			if digests[0] != digests[1] {
				t.Fatalf("seed %d (replacements: %t) gave two different runs: %s and %s", seed, replacements, digests[0], digests[1])
			}
		}
	}
}

type simulationRun struct {
	trace  *simtest.Trace
	digest string
	// replacedUnderFaults counts the compactions and backfills that were
	// published before the recovery.
	replacedUnderFaults int
}

// lifecycleOutcomes lists, for each step, the outcomes other than ok that
// the model allows.
var lifecycleOutcomes = map[string][]simtest.Outcome{
	"archLoad":     {simtest.Fail},
	"archRecord":   {simtest.Fail, simtest.Lost},
	"archPutData":  {simtest.Fail, simtest.Lost, simtest.Torn, simtest.Partial},
	"archPutIndex": {simtest.Fail, simtest.Lost, simtest.Torn, simtest.Partial},
	"archGetData":  {simtest.Fail},
	"archGetIndex": {simtest.Fail},
	"archPublish":  {simtest.Fail, simtest.Lost},
	"gcClaim":      {simtest.Fail, simtest.Lost},
	"gcDelete":     {simtest.Fail, simtest.Lost},
	"gcForget":     {simtest.Fail, simtest.Lost},
	"gcDefer":      {simtest.Fail, simtest.Lost},
}

func init() {
	// A compactor and a backfiller stage a pack as an archiver does.
	for _, prefix := range replacerPrefix {
		for suffix, others := range map[string][]simtest.Outcome{
			"Load": {simtest.Fail}, "Select": {simtest.Fail}, "Get": {simtest.Fail},
			"Record": lifecycleOutcomes["archRecord"], "PutData": lifecycleOutcomes["archPutData"], "PutIndex": lifecycleOutcomes["archPutIndex"],
			"GetData": {simtest.Fail}, "GetIndex": {simtest.Fail}, "Commit": {simtest.Fail, simtest.Lost},
		} {
			lifecycleOutcomes[prefix+suffix] = others
		}
		for _, suffix := range []string{"Get", "PutData", "PutIndex", "GetData", "GetIndex"} {
			storeSteps[prefix+suffix] = true
		}
	}
}

// storeSteps are the steps that call the object store.
var storeSteps = map[string]bool{"archPutData": true, "archPutIndex": true, "archGetData": true, "archGetIndex": true, "gcDelete": true}

const (
	maxSimulatedAttempts = 12
	// maxSimulatedLate bounds the late samples of one run.
	maxSimulatedLate = 2
)

func runLifecycleSimulation(t *testing.T, seed uint64, steps int, replacements bool) simulationRun {
	stream := uint64(0x766d74696572)
	if replacements {
		// Another schedule than the run without replacements.
		stream++
	}
	rng := rand.New(rand.NewPCG(seed, stream))
	windows := 1 + rng.IntN(3)
	batch := []int{1, 2, 4, 8}[rng.IntN(4)]
	archivers := 1
	if rng.IntN(4) == 0 {
		archivers = 2
	}
	// How often a call is failed and a process crashed, in percent.
	faultRate, crashRate := []int{0, 10, 25}[rng.IntN(3)], []int{0, 4, 10}[rng.IntN(3)]
	// An outage of the object store: for these steps every call on it fails.
	outageFrom, outageSteps := rng.IntN(steps+1), []int{0, 0, 5, 15}[rng.IntN(4)]
	// How often the deadline of the attempts in flight passes, in percent.
	timeoutRate := []int{0, 0, 3}[rng.IntN(3)]
	// With the compactor, the backfiller and the late writes there is at
	// least one bucket of two windows, and twice the steps: a compaction
	// needs two published windows and twelve calls of its own.
	if replacements {
		windows++
		steps *= 2
	}

	w := newLifecycleWorld(t, windows, batch)
	defer w.close()
	w.archiverCount = archivers
	trace := &simtest.Trace{Spec: lifecycleSpec, Main: "lifecycle", Source: "TestLifecycleSimulation", Seed: strconv.FormatUint(seed, 10),
		Params: map[string]int{"NUM_WINDOWS": windows, "BATCH": batch, "TARGET": lifecycleTarget}}
	digest := sha256.New()
	mode := "base"
	if replacements {
		mode = "replace"
	}
	reproduce := fmt.Sprintf("VMTIER_DST_SEED=%d VMTIER_DST_MODE="+mode+" VMTIER_DST_STEPS=%d go test -mod=vendor ./internal/archive -run 'TestLifecycleSimulation$' -count=1", seed, steps)
	fail := func(step simtest.TraceStep, v *violation) {
		t.Helper()
		// The step is among the steps taken unless the code refused it.
		var refused *simtest.TraceStep
		number := len(w.steps)
		if number == 0 || w.steps[number-1].String() != step.String() {
			refused, number = &step, number+1
		}
		kept := w.saveFailure("dst", strconv.FormatUint(seed, 10)+"-"+mode, "lifecycle", v.property, refused)
		t.Fatal(w.report(failureReport{
			Kind: "deterministic simulation", Property: v.property, Detail: v.detail,
			Seed: fmt.Sprintf("%d (windows=%d batch=%d archivers=%d replacements=%t faults=%d%% crashes=%d%% timeouts=%d%% store outage: %d steps from step %d)",
				seed, windows, batch, archivers, replacements, faultRate, crashRate, timeoutRate, outageSteps, outageFrom),
			Trace: kept, Step: number, StepText: step.String(), Observed: w.observe(), Reproduce: reproduce,
		}))
	}

	record := func(step simtest.TraceStep) {
		t.Helper()
		if v := w.checkInvariants(); v != nil {
			fail(step, v)
		}
		observed, err := json.Marshal(w.observe())
		if err != nil {
			t.Fatal(err)
		}
		step.State = observed
		w.steps[len(w.steps)-1].State = observed
		trace.Steps = append(trace.Steps, step)
		fmt.Fprintf(digest, "%s %s\n", step, observed)
	}
	for i := range steps {
		state := w.observe()
		if rng.IntN(100) < timeoutRate {
			timedOut, v := w.timeOut()
			if v != nil {
				fail(simtest.TraceStep{Name: "timeout"}, v)
			}
			// Each failed call is one step; only the last has the state
			// that the code shows now.
			for j, step := range timedOut {
				if j == len(timedOut)-1 {
					record(step)
				} else {
					trace.Steps = append(trace.Steps, step)
				}
			}
			continue
		}
		// With compaction, a retirement is offered at one step in four: a
		// retirement at every step takes the first window before the second
		// is published, and no bucket is ever complete.
		retire := !replacements || rng.IntN(4) == 0
		choices := w.enabledSteps(state, archivers, rng.IntN(100) < crashRate, replacements, retire)
		if len(choices) == 0 {
			break
		}
		step := choices[rng.IntN(len(choices))]
		if others := lifecycleOutcomes[step.Name]; len(others) > 0 {
			step.Outcome = string(simtest.OK)
			if rng.IntN(100) < faultRate {
				step.Outcome = string(others[rng.IntN(len(others))])
			}
			if storeSteps[step.Name] && i >= outageFrom && i < outageFrom+outageSteps {
				step.Outcome = string(simtest.Fail)
			}
		}
		calls := len(w.sim.Log())
		w.sim.FlipDamage = rng.IntN(2) == 0
		if v := w.apply(step); v != nil {
			fail(step, v)
		}
		// A reply can be lost only when the call took effect; the call that
		// failed on its own ended as a call without an injected outcome.
		if log := w.sim.Log(); step.Outcome == string(simtest.Lost) && len(log) > calls && !errors.Is(log[calls].Err, simtest.ErrLostReply) {
			step.Outcome = string(simtest.OK)
			w.steps[len(w.steps)-1].Outcome = step.Outcome
		}
		record(step)
	}
	replacedUnderFaults := len(w.replaced)
	// Recovery: with no more faults, the processes must finish the work.
	for _, step := range w.recoverySteps(archivers, replacements) {
		if v := w.apply(step); v != nil {
			fail(step, v)
		}
		record(step)
	}
	if v := w.checkRecovered(replacements); v != nil {
		fail(simtest.TraceStep{Name: "recovery"}, v)
	}
	var faults, crashes, timeouts int
	for _, op := range w.sim.Log() {
		fmt.Fprintf(digest, "%s %s %d", w.describe(op), op.Keys, op.At)
		if data, ok := op.Arg.([]byte); ok {
			fmt.Fprintf(digest, " %x", sha256.Sum256(data))
		}
		fmt.Fprintln(digest)
		switch {
		case op.Name == "Crash":
			crashes++
		case op.Outcome == "timeout":
			timeouts++
		case op.Outcome != simtest.OK:
			faults++
		}
	}
	status, _ := w.plan()
	t.Logf("seed %d: %d steps, %d calls, %d failed or lost, %d timed out, %d crashes; generation %d of %d windows; %d replacements, %d of them before the recovery",
		seed, len(trace.Steps), len(w.sim.Log()), faults, timeouts, crashes, status.Generation, windows, len(w.replaced), replacedUnderFaults)
	if len(trace.Steps) == 0 {
		t.Fatalf("seed %d took no step", seed)
	}
	return simulationRun{trace: trace, digest: hex.EncodeToString(digest.Sum(nil)), replacedUnderFaults: replacedUnderFaults}
}

// enabledSteps lists the steps that the processes can take now, in a fixed
// order. Outcomes are chosen afterwards.
func (w *lifecycleWorld) enabledSteps(state lifecycleState, archivers int, crash, replacements, retire bool) []simtest.TraceStep {
	var out []simtest.TraceStep
	for a := 1; a <= archivers; a++ {
		pending := w.sim.Pending(archiverTask(a))
		switch {
		case pending != nil && crash:
			out = append(out, simtest.TraceStep{Name: "archCrash", Who: a})
		case pending != nil:
			// A running process is the likeliest to move.
			for range 3 {
				out = append(out, simtest.TraceStep{Name: w.stepNameOf(pending), Who: a})
			}
		case state.Coverage < w.windows && w.attempts < maxSimulatedAttempts:
			out = append(out, simtest.TraceStep{Name: "archLoad", Who: a})
		}
	}
	pending := w.sim.Pending(collectorTask)
	switch {
	case pending != nil && crash:
		out = append(out, simtest.TraceStep{Name: "gcCrash"})
	case pending != nil:
		for range 3 {
			out = append(out, simtest.TraceStep{Name: w.stepNameOf(pending)})
		}
	default:
		// A claim that takes no pending or retired key, and one for each
		// record time that such a key has.
		out = append(out, simtest.TraceStep{Name: "gcClaim"})
		keys := make([]int, 0, len(state.Ledger))
		for key, rec := range state.Ledger {
			if rec != "Deleting" {
				k, _ := strconv.Atoi(key)
				keys = append(keys, k)
			}
		}
		sort.Ints(keys)
		for _, k := range keys {
			if k%2 == 1 {
				out = append(out, simtest.TraceStep{Name: "gcClaim", Upto: k})
			}
		}
	}
	if state.Start < state.Coverage && retire {
		out = append(out, simtest.TraceStep{Name: "retire"})
	}
	if !replacements {
		return out
	}
	for _, task := range []string{compactorTask, backfillerTask} {
		pending := w.sim.Pending(task)
		switch {
		case pending != nil && crash:
			out = append(out, simtest.TraceStep{Name: replacerPrefix[task] + "Crash"})
		case pending != nil:
			for range 3 {
				out = append(out, simtest.TraceStep{Name: w.stepNameOf(pending)})
			}
		case task == compactorTask:
			// A pass at any time: most find nothing to merge. A pass that
			// has a bucket to merge is as likely as a step of a process
			// that runs, so that compactions happen under faults and next
			// to the other processes, not only in the recovery.
			out = append(out, simtest.TraceStep{Name: "compLoad"})
			if w.compactable(state) {
				out = append(out, simtest.TraceStep{Name: "compLoad"}, simtest.TraceStep{Name: "compLoad"})
			}
		default:
			// A run for each stored window that has a late sample in the
			// source, whether Cold holds the sample already or not.
			for _, window := range state.Windows {
				for _, i := range state.Late {
					if window.Lo <= i && i < window.Hi {
						out = append(out, simtest.TraceStep{Name: "bfLoad", Lo: window.Lo, Hi: window.Hi})
						break
					}
				}
			}
		}
	}
	// A late sample for a published window that has none.
	for i := state.Start; i < state.Coverage && len(state.Late) < maxSimulatedLate; i++ {
		if !w.late[i] && !w.attempted(i) {
			out = append(out, simtest.TraceStep{Name: "lateWrite", Lo: i, Hi: i + 1})
		}
	}
	return out
}

// compactable reports whether a compaction pass would find a bucket to merge:
// a bucket that the coverage completes and that holds two stored windows
// (specs/lifecycle.qnt, compSelect).
func (w *lifecycleWorld) compactable(state lifecycleState) bool {
	inBucket := map[int]int{}
	for _, window := range state.Windows {
		b := window.Lo / w.target
		if window.Hi <= (b+1)*w.target && (b+1)*w.target <= state.Coverage/w.target*w.target {
			inBucket[b]++
		}
	}
	for _, n := range inBucket {
		if n >= 2 {
			return true
		}
	}
	return false
}

// lacking returns a stored window that lacks a late sample of the source.
func lacking(state lifecycleState) (lifecycleWindow, bool) {
	for _, window := range state.Windows {
		for _, i := range state.Late {
			if window.Lo <= i && i < window.Hi && !slices.Contains(window.Fill, i) {
				return window, true
			}
		}
	}
	return lifecycleWindow{}, false
}

// recoverySteps is not a list: the next step depends on the state. It
// returns an iterator over the steps that finish the work without a fault:
// every pass in flight ends, every window is archived, every bucket is
// compacted and every late sample is backfilled when the run has those
// processes, and the collector claims every record until the ledger is empty.
func (w *lifecycleWorld) recoverySteps(archivers int, replacements bool) func(func(int, simtest.TraceStep) bool) {
	ok := string(simtest.OK)
	return func(yield func(int, simtest.TraceStep) bool) {
		n := 0
		emit := func(step simtest.TraceStep) bool { n++; return yield(n, step) }
		// Bounded: a process that makes no progress fails checkRecovered.
		for round := 0; round < 120; round++ {
			progressed := false
			for a := 1; a <= archivers; a++ {
				for pending := w.sim.Pending(archiverTask(a)); pending != nil; pending = w.sim.Pending(archiverTask(a)) {
					if !emit(simtest.TraceStep{Name: w.stepNameOf(pending), Who: a, Outcome: ok}) {
						return
					}
					progressed = true
				}
			}
			for _, task := range []string{collectorTask, compactorTask, backfillerTask} {
				for pending := w.sim.Pending(task); pending != nil; pending = w.sim.Pending(task) {
					if !emit(simtest.TraceStep{Name: w.stepNameOf(pending), Outcome: ok}) {
						return
					}
					progressed = true
				}
			}
			state := w.observe()
			window, lacks := lacking(state)
			// The first retained base window without a late sample.
			unwritten := -1
			for i := state.Coverage - 1; replacements && i >= state.Start; i-- {
				if !w.late[i] {
					unwritten = i
				}
			}
			switch {
			case state.Coverage < w.windows:
				if !emit(simtest.TraceStep{Name: "archLoad", Who: 1, Outcome: ok}) {
					return
				}
				progressed = true
			case unwritten >= 0:
				// A late sample for every retained base window, so that the
				// backfills of the recovery add to each base window of a
				// span.
				if !emit(simtest.TraceStep{Name: "lateWrite", Lo: unwritten, Hi: unwritten + 1}) {
					return
				}
				progressed = true
			case replacements && w.compactable(state):
				if !emit(simtest.TraceStep{Name: "compLoad", Outcome: ok}) {
					return
				}
				progressed = true
			case replacements && lacks:
				if !emit(simtest.TraceStep{Name: "bfLoad", Lo: window.Lo, Hi: window.Hi, Outcome: ok}) {
					return
				}
				progressed = true
			case len(state.Ledger) > 0:
				// The newest pending or retired record: the claim takes
				// every key, up to its batch.
				upto := 0
				for _, group := range state.Order {
					for _, k := range group {
						if state.Ledger[strconv.Itoa(k)] != "Deleting" {
							upto = k
						}
					}
				}
				if !emit(simtest.TraceStep{Name: "gcClaim", Upto: upto, Outcome: ok}) {
					return
				}
				progressed = true
			}
			if !progressed {
				return
			}
		}
	}
}

// checkRecovered checks, after the recovery, that every window is published
// (L-ARCH-1), that no bucket is left to compact and no late sample left to
// backfill when the run has those processes (L-REPL-1), and that the ledger
// is empty and nothing is stored but published objects and strays (L-GC-1).
// It is a test of these runs; no tool checks the properties in general.
func (w *lifecycleWorld) checkRecovered(replacements bool) *violation {
	state := w.observe()
	if state.Coverage != w.windows {
		return violates(propWindowsArePublished, "after the recovery %d of %d windows are published", state.Coverage, w.windows)
	}
	if replacements && w.compactable(state) {
		return violates(propReplacementsComplete, "after the recovery a complete bucket still holds several windows: %s", mustJSON(state.Windows))
	}
	if window, lacks := lacking(state); replacements && lacks {
		return violates(propReplacementsComplete, "after the recovery the window [%d,%d) still lacks a late sample of the source (late: %v, held: %v)", window.Lo, window.Hi, state.Late, window.Fill)
	}
	if len(state.Ledger) != 0 {
		return violates(propOrphansAreCollected, "after the recovery the ledger still holds %v", state.Ledger)
	}
	published := w.publishedKeys()
	for _, key := range storedObjects(w.t, w.blobDir) {
		if !published[key] && !w.strays[key] {
			return violates(propOrphansAreCollected, "after the recovery the unpublished object %s (key %d) is still stored", key, w.modelKey[key])
		}
	}
	return nil
}
