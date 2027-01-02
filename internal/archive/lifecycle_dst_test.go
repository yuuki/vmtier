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

	"github.com/yuuki/vmtier/internal/catalog"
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
// TestLifecycleSimulationMultipart gives a third run ("<seed>-multipart"):
// the second run's processes on an S3 endpoint in memory, each with a real
// S3 client (objectstore.S3) whose every HTTP request is a step, and with an
// index large enough for a multipart upload. A multipart run uploads about
// 6 MB for every attempt and takes 4 s (40 s under the race detector), so
// that test runs one seed for every lifecycleMultipartShare seeds that
// VMTIER_DST_SEEDS asks for.
//
// TestLifecycleSimulationLease gives a fourth run ("<seed>-lease"): two
// archiver processes and the compactor on a real PostgreSQL catalog, with
// the archiver lease. The seed also decides the lease calls and the moment
// at which the lease expires; these runs have no collector, no retention, no
// backfill, no crash and no attempt deadline. The test runs one seed for
// every lifecycleLeaseShare seeds and needs VMTIER_TEST_POSTGRES_DSN.
//
// Environment:
//
//	VMTIER_DST_SEED    run this one seed
//	VMTIER_DST_MODE    "base" or "replace": only that run of every seed
//	                   (TestLifecycleSimulation only)
//	VMTIER_DST_SEEDS   the number of seeds to run (default 40)
//	VMTIER_DST_BASE    the first seed (default 1)
//	VMTIER_DST_STEPS   the steps of one run (default 60)
//	VMTIER_DST_TRACES  write each run as a trace to this directory, for
//	                   "lifecycle replay" (spec/lean)
//	VMTIER_VERIFY_ARTIFACTS  keep the trace of a failed run in this directory
//	VMTIER_TEST_POSTGRES_DSN  a disposable PostgreSQL database for the runs
//	                   with the lease; without it they are skipped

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
	only := os.Getenv("VMTIER_DST_MODE")
	if only != "" && only != modeBase && only != modeReplace {
		t.Fatalf("VMTIER_DST_MODE=%q is neither base nor replace", only)
	}
	// The replacements that the runs with compaction and backfill committed
	// before their recovery, while faults and crashes were possible.
	underFaults, replaceRuns := 0, 0
	for _, seed := range seeds {
		for _, mode := range []string{modeBase, modeReplace} {
			name := strconv.Itoa(seed)
			if mode != modeBase {
				name += "-" + mode
			}
			if only != "" && only != mode {
				continue
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					run := runLifecycleSimulation(t, uint64(seed), steps, mode)
					if mode == modeReplace {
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

// TestLifecycleSimulationMultipart is the simulation on an S3 endpoint with
// multipart uploads of the index (see the comment above). It runs
// VMTIER_DST_SEEDS/lifecycleMultipartShare seeds from VMTIER_DST_BASE, at
// least one (two by default, one under the race detector), or the one seed
// of VMTIER_DST_SEED, and then the regression seeds.
func TestLifecycleSimulationMultipart(t *testing.T) {
	steps := envInt(t, "VMTIER_DST_STEPS", 60)
	base, count := envInt(t, "VMTIER_DST_BASE", 1), max(envInt(t, "VMTIER_DST_SEEDS", 40)/lifecycleMultipartShare, 1)
	// Under the race detector a run takes 40 s, and the tests of a package
	// must end within ten minutes: one seed, unless the environment asks.
	if raceDetector && os.Getenv("VMTIER_DST_SEEDS") == "" {
		count = 1
	}
	if one := os.Getenv("VMTIER_DST_SEED"); one != "" {
		base, count = envInt(t, "VMTIER_DST_SEED", 0), 1
	}
	seeds := make([]int, 0, count+len(lifecycleMultipartRegressionSeeds))
	for seed := base; seed < base+count; seed++ {
		seeds = append(seeds, seed)
	}
	if os.Getenv("VMTIER_DST_SEED") == "" {
		seeds = append(seeds, lifecycleMultipartRegressionSeeds...)
	}
	// What the uploads of the runs met before the recoveries.
	var met multipartStats
	for _, seed := range seeds {
		name := strconv.Itoa(seed) + "-" + modeMultipart
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := runLifecycleSimulation(t, uint64(seed), steps, modeMultipart)
				met.add(run.multipart)
				if dir := os.Getenv("VMTIER_DST_TRACES"); dir != "" {
					if err := simtest.WriteTrace(filepath.Join(dir, "dst-"+name+".json"), run.trace); err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
	// The runs must meet what the multipart steps are for: an upload that
	// completes, one that its client aborts, and one that the collector
	// aborts while it holds parts.
	if len(seeds) >= 20 && !t.Failed() && (met.completed == 0 || met.clientAborts == 0 || met.collectorAbortsOfParts == 0) {
		t.Fatalf("%d multipart runs: %+v; completed, clientAborts and collectorAbortsOfParts must be positive", len(seeds), met)
	}
	t.Logf("%d multipart runs: %+v", len(seeds), met)
}

// TestLifecycleSimulationLease is the simulation on a PostgreSQL catalog:
// two archiver processes acquire, renew, release and lose the lease while
// they archive, and the compactor runs under the lease of one of them. The
// lease expires when a step says so (the test moves its expiry into the past
// of the database's clock). There is no collector and no Cold retention:
// their record times come from the database's clock, which the test does
// not control. The test is skipped without VMTIER_TEST_POSTGRES_DSN; `make
// test-dst` starts a temporary server. It runs
// VMTIER_DST_SEEDS/lifecycleLeaseShare seeds from VMTIER_DST_BASE, at least one, or the one seed of VMTIER_DST_SEED, and then the
// regression seeds.
func TestLifecycleSimulationLease(t *testing.T) {
	if os.Getenv(lifecyclePostgresDSN) == "" {
		t.Skip("set " + lifecyclePostgresDSN + " to a disposable PostgreSQL database (make test-dst starts one)")
	}
	steps := envInt(t, "VMTIER_DST_STEPS", 60)
	base, count := envInt(t, "VMTIER_DST_BASE", 1), max(envInt(t, "VMTIER_DST_SEEDS", 40)/lifecycleLeaseShare, 1)
	if one := os.Getenv("VMTIER_DST_SEED"); one != "" {
		base, count = envInt(t, "VMTIER_DST_SEED", 0), 1
	}
	seeds := make([]int, 0, count+len(lifecycleLeaseRegressionSeeds))
	for seed := base; seed < base+count; seed++ {
		seeds = append(seeds, seed)
	}
	if os.Getenv("VMTIER_DST_SEED") == "" {
		seeds = append(seeds, lifecycleLeaseRegressionSeeds...)
	}
	// What the runs met before their recoveries.
	var met leaseStats
	for _, seed := range seeds {
		name := strconv.Itoa(seed) + "-" + modeLease
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := runLifecycleSimulation(t, uint64(seed), steps, modeLease)
				met.add(run.lease)
				if dir := os.Getenv("VMTIER_DST_TRACES"); dir != "" {
					if err := simtest.WriteTrace(filepath.Join(dir, "dst-"+name+".json"), run.trace); err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
	// The runs must meet what the lease is for: a lease that changes hands,
	// and a commit that the catalog refuses for the lease alone.
	if len(seeds) >= 20 && !t.Failed() && (met.takeovers == 0 || met.fenced == 0 || met.commits == 0 || met.drained == 0) {
		t.Fatalf("%d runs with the lease: %+v; takeovers, fenced, commits and drained must be positive", len(seeds), met)
	}
	t.Logf("%d runs with the lease: %+v", len(seeds), met)
}

// lifecycleLeaseRegressionSeeds are seeds of runs with the lease that once
// failed. Add the seed of a failure here, with what it showed; never remove
// one.
var lifecycleLeaseRegressionSeeds = []int{}

// leaseStats counts what the lease of a run met before the recovery.
type leaseStats struct {
	// takeovers: tokens above 1 that an acquisition returned. The same
	// process may be the one that acquired again.
	takeovers int
	// fenced: publications and compactions that the catalog refused with
	// ErrLeaseLost.
	fenced int
	// commits: publications and compactions that committed.
	commits int
	// held: acquisitions refused because another process held the lease.
	held int
	// drained: releases of a live lease by a process whose renewal failed.
	drained int
}

func (m *leaseStats) add(o leaseStats) {
	m.takeovers += o.takeovers
	m.fenced += o.fenced
	m.commits += o.commits
	m.held += o.held
	m.drained += o.drained
}

// leaseStats counts what the lease met so far, from the log of the calls.
func (w *lifecycleWorld) leaseStats() leaseStats {
	var m leaseStats
	for _, op := range w.sim.Log() {
		switch op.Name {
		case "AcquireLease":
			if errors.Is(op.Err, catalog.ErrLeaseHeld) {
				m.held++
			}
		case "PublishWindow", "CompactWindows":
			if errors.Is(op.Err, catalog.ErrLeaseLost) {
				m.fenced++
			}
			if op.Err == nil {
				m.commits++
			}
		}
	}
	m.drained = w.drainedReleases
	for token := range w.tokenOwner {
		if token > 1 {
			m.takeovers++
		}
	}
	return m
}

// lifecycleMultipartRegressionSeeds are seeds of multipart runs that once
// failed. Add the seed of a failure here, with what it showed; never remove
// one.
var lifecycleMultipartRegressionSeeds = []int{}

// The runs of one seed.
const (
	modeBase      = "base"
	modeReplace   = "replace"
	modeMultipart = "multipart"
	// modeLease: two archiver processes that compete for the lease of a
	// PostgreSQL catalog, and the compactor under the lease of one of them.
	modeLease = "lease"
	// lifecycleMultipartShare: TestLifecycleSimulationMultipart runs one
	// seed for this many seeds of TestLifecycleSimulation.
	lifecycleMultipartShare = 20
	// lifecycleLeaseShare: the same for TestLifecycleSimulationLease.
	lifecycleLeaseShare = 4
)

var lifecycleModes = []string{modeBase, modeReplace, modeMultipart, modeLease}

// worldOf is the store and the catalog of each run.
var worldOf = map[string]string{modeBase: worldDirectory, modeReplace: worldDirectory, modeMultipart: worldS3, modeLease: worldPostgres}

// multipartStats counts what the multipart uploads of a run met before the
// recovery.
type multipartStats struct {
	// completed: completions that the endpoint accepted.
	completed int
	// clientAborts: aborts by the uploading process that the endpoint accepted.
	clientAborts int
	// collectorAborts: aborts by the collector that the endpoint accepted,
	// and those among them of an upload that held parts.
	collectorAborts, collectorAbortsOfParts int
	// collectorAbortFailures: aborts by the collector that failed or lost
	// their reply while the upload held parts. tornCompletions: completions
	// that stored a damaged object.
	collectorAbortFailures, tornCompletions int
	// refused: requests of an upload that the endpoint refused because the
	// upload was gone, and records of an upload ID that the catalog refused.
	refused int
	// replacements: compactions and backfills whose index was a multipart
	// upload, published before the recovery.
	replacements int
}

func (m *multipartStats) add(o multipartStats) {
	m.completed += o.completed
	m.clientAborts += o.clientAborts
	m.collectorAborts += o.collectorAborts
	m.collectorAbortsOfParts += o.collectorAbortsOfParts
	m.collectorAbortFailures += o.collectorAbortFailures
	m.tornCompletions += o.tornCompletions
	m.refused += o.refused
	m.replacements += o.replacements
}

// lifecycleRegressionSeeds are seeds of runs that once failed. They run with
// every TestLifecycleSimulation, after the seeds that the environment asks
// for. Add the seed of a failure here, with what it showed; never remove one.
var lifecycleRegressionSeeds = []int{}

// The same seed must give the same calls, with the same keys, uploaded
// bytes, times and results, and the same states. Seeds 1 and 33 include
// timeouts, 14 crashes. Each seed is checked without and with compaction and
// backfill, and seed 16 also on the S3 endpoint, with 20 steps asked instead
// of 80 and not under the race detector. With a PostgreSQL database every
// seed is also checked with the lease.
func TestLifecycleSimulationIsDeterministic(t *testing.T) {
	for _, seed := range []uint64{1, 3, 14, 17, 33, 4242, 4, 16, 40} {
		for _, mode := range lifecycleModes {
			// The multipart run of one seed, with fewer steps, and not
			// under the race detector: it is ten times slower there.
			steps := 80
			// The run with the lease needs a PostgreSQL database.
			if mode == modeLease && os.Getenv(lifecyclePostgresDSN) == "" {
				if seed == 1 {
					t.Log("the runs with the lease are left out: " + lifecyclePostgresDSN + " is not set")
				}
				continue
			}
			if mode == modeMultipart {
				if seed != 16 || raceDetector {
					continue
				}
				steps = 20
			}
			var digests [2]string
			for i := range digests {
				synctest.Test(t, func(t *testing.T) { digests[i] = runLifecycleSimulation(t, seed, steps, mode).digest })
			}
			if digests[0] != digests[1] {
				t.Fatalf("seed %d (%s) gave two different runs: %s and %s", seed, mode, digests[0], digests[1])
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
	multipart           multipartStats
	lease               leaseStats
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
	"gcAbort":      {simtest.Fail, simtest.Lost},
	"leaseAcquire": {simtest.Fail, simtest.Lost},
	"leaseRenew":   {simtest.Fail, simtest.Lost},
	"leaseRelease": {simtest.Fail, simtest.Lost},
}

// multipartOutcomes are the outcomes of the steps of a multipart upload,
// by the suffix of the step.
var multipartOutcomes = map[string][]simtest.Outcome{
	"MpCreate": {simtest.Fail, simtest.Lost}, "MpRecord": {simtest.Fail, simtest.Lost}, "MpPart": {simtest.Fail, simtest.Lost},
	"MpComplete": {simtest.Fail, simtest.Lost, simtest.Torn}, "MpAbort": {simtest.Fail, simtest.Lost},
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
	// The requests of a multipart upload call the store; the record of the
	// upload ID calls the catalog.
	for _, prefix := range []string{"arch", "comp", "bf"} {
		for suffix, others := range multipartOutcomes {
			lifecycleOutcomes[prefix+suffix] = others
			storeSteps[prefix+suffix] = suffix != "MpRecord"
		}
	}
}

// storeSteps are the steps that call the object store.
var storeSteps = map[string]bool{"archPutData": true, "archPutIndex": true, "archGetData": true, "archGetIndex": true, "gcDelete": true, "gcAbort": true}

const (
	maxSimulatedAttempts = 12
	// maxSimulatedLate bounds the late samples of one run.
	maxSimulatedLate = 2
)

func runLifecycleSimulation(t *testing.T, seed uint64, steps int, mode string) simulationRun {
	replacements := mode != modeBase
	// Another schedule for each run of the seed.
	stream := uint64(0x766d74696572) + uint64(slices.Index(lifecycleModes, mode))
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
	asked := steps
	if replacements {
		windows++
		steps *= 2
	}
	// A multipart upload has five requests where the other store has one
	// PUT, so an attempt, a compaction and a backfill need more steps to
	// finish before the recovery.
	if mode == modeMultipart {
		steps *= 2
	}
	// The lease: two processes compete for it, and the model has no process
	// that stops and no deadline with it.
	if mode == modeLease {
		archivers, crashRate, timeoutRate = 2, 0, 0
	}

	w := newLifecycleWorld(t, windows, batch, worldOf[mode])
	defer w.close()
	w.archiverCount = archivers
	source := "TestLifecycleSimulation"
	if mode == modeMultipart {
		source = "TestLifecycleSimulationMultipart"
	}
	trace := &simtest.Trace{Spec: lifecycleSpec, Main: "lifecycle", Source: source, Seed: strconv.FormatUint(seed, 10),
		Params: map[string]int{"NUM_WINDOWS": windows, "BATCH": batch, "TARGET": lifecycleTarget}}
	if mode == modeMultipart {
		trace.Params["MULTIPART"] = 1
	}
	if mode == modeLease {
		trace.Params["LEASE"] = 1
		source = "TestLifecycleSimulationLease"
		trace.Source = source
	}
	digest := sha256.New()
	reproduce := fmt.Sprintf("VMTIER_DST_SEED=%d VMTIER_DST_MODE="+mode+" VMTIER_DST_STEPS=%d go test -mod=vendor ./internal/archive -run 'TestLifecycleSimulation$' -count=1", seed, asked)
	if mode == modeLease {
		reproduce = fmt.Sprintf("VMTIER_DST_SEED=%d VMTIER_DST_STEPS=%d go test -mod=vendor ./internal/archive -run 'TestLifecycleSimulationLease$' -count=1 (with "+lifecyclePostgresDSN+")", seed, asked)
	}
	if mode == modeMultipart {
		reproduce = fmt.Sprintf("VMTIER_DST_SEED=%d VMTIER_DST_STEPS=%d go test -mod=vendor ./internal/archive -run 'TestLifecycleSimulationMultipart$' -count=1", seed, asked)
	}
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
			Seed: fmt.Sprintf("%d (windows=%d batch=%d archivers=%d run=%s faults=%d%% crashes=%d%% timeouts=%d%% store outage: %d steps from step %d)",
				seed, windows, batch, archivers, mode, faultRate, crashRate, timeoutRate, outageSteps, outageFrom),
			Trace: kept, Step: number, StepText: step.String(), Observed: w.observe(), Reproduce: reproduce,
		}))
	}

	record := func(step simtest.TraceStep) lifecycleState {
		t.Helper()
		snapshot := w.snapshot()
		if v := w.checkSnapshot(snapshot); v != nil {
			fail(step, v)
		}
		state := w.observeSnapshot(snapshot)
		observed, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		step.State = observed
		w.steps[len(w.steps)-1].State = observed
		trace.Steps = append(trace.Steps, step)
		fmt.Fprintf(digest, "%s %s\n", step, observed)
		return state
	}
	// Between recording a step and choosing the next one only the database
	// clock can change the observed state (by expiring a PostgreSQL lease).
	var state lifecycleState
	for i := range steps {
		if i == 0 || w.pg != nil {
			state = w.observe()
		}
		if rng.IntN(100) < timeoutRate {
			timedOut, v := w.timeOut()
			if v != nil {
				fail(simtest.TraceStep{Name: "timeout"}, v)
			}
			if len(timedOut) == 0 {
				// Time advanced without a step to record.
				state = w.observe()
			}
			// Each failed call is one step; only the last has the state
			// that the code shows now.
			for j, step := range timedOut {
				if j == len(timedOut)-1 {
					state = record(step)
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
		// A Select that failed after the failed ones of its search had taken
		// the compactor's time limit ends the search: another outcome in the
		// model. A simulated timeout while the call waited makes one.
		if step.Name == "compSelect" && step.Outcome == string(simtest.Fail) && w.selectFailed >= lifecycleSpanTimeout {
			step.Outcome = outcomeSlow
			w.steps[len(w.steps)-1].Outcome = step.Outcome
		}
		// The same for a completion that was to store a damaged object: the
		// endpoint refused it, because the upload was gone.
		if log := w.sim.Log(); step.Outcome == string(simtest.Torn) && len(log) > calls && log[calls].Name == "CompleteMultipartUpload" && log[calls].Err != nil {
			step.Outcome = string(simtest.OK)
			w.steps[len(w.steps)-1].Outcome = step.Outcome
		}
		state = record(step)
	}
	replacedUnderFaults := len(w.replaced)
	underFaults := w.multipartStats()
	leaseUnderFaults := w.leaseStats()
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
		if part, ok := op.Arg.(simtest.S3Part); ok {
			fmt.Fprintf(digest, " %d %x", part.Number, sha256.Sum256(part.Data))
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
	return simulationRun{trace: trace, digest: hex.EncodeToString(digest.Sum(nil)), replacedUnderFaults: replacedUnderFaults, multipart: underFaults, lease: leaseUnderFaults}
}

// multipartStats counts what the multipart uploads met so far, from the log
// of the calls.
func (w *lifecycleWorld) multipartStats() multipartStats {
	var m multipartStats
	if w.s3 == nil {
		return m
	}
	// The parts that each key's upload holds, as the accepted requests left it.
	parts := map[string]int{}
	for _, op := range w.sim.Log() {
		accepted := op.Outcome != simtest.Fail && op.Outcome != "timeout" && (op.Err == nil || errors.Is(op.Err, simtest.ErrLostReply))
		refused := op.Outcome == simtest.OK && op.Err != nil
		switch op.Name {
		case "UploadPart":
			if accepted {
				parts[op.Keys[0]]++
			}
		case "CompleteMultipartUpload":
			if accepted && op.Outcome == simtest.Torn {
				m.tornCompletions++
			}
			if accepted {
				m.completed++
				delete(parts, op.Keys[0])
			}
		case "AbortMultipartUpload":
			if accepted && op.Task == collectorTask {
				m.collectorAborts++
				if parts[op.Keys[0]] > 0 {
					m.collectorAbortsOfParts++
				}
			}
			if accepted && op.Task != collectorTask {
				m.clientAborts++
			}
			if op.Task == collectorTask && parts[op.Keys[0]] > 0 && (op.Outcome == simtest.Fail || op.Outcome == simtest.Lost) {
				m.collectorAbortFailures++
			}
			if accepted {
				delete(parts, op.Keys[0])
			}
		}
		if refused && (op.Name == "UploadPart" || op.Name == "CompleteMultipartUpload" || op.Name == "RecordMultipartUpload") {
			m.refused++
		}
	}
	m.replacements = len(w.replaced)
	return m
}

// enabledSteps lists the steps that the processes can take now, in a fixed
// order. Outcomes are chosen afterwards.
func (w *lifecycleWorld) enabledSteps(state lifecycleState, archivers int, crash, replacements, retire bool) []simtest.TraceStep {
	var out []simtest.TraceStep
	if w.pg != nil {
		return w.enabledLeaseSteps(state, archivers)
	}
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
			// The process can stop between two passes too, and it loses its
			// search position.
			if crash && len(state.Resume) > 0 {
				out = append(out, simtest.TraceStep{Name: "compCrash"})
			}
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

// enabledLeaseSteps lists the steps of a run with the lease: the lease calls
// of the two archiver processes, their passes, the expiry of the lease, and
// the compactor under the lease of a process that holds one.
func (w *lifecycleWorld) enabledLeaseSteps(state lifecycleState, archivers int) []simtest.TraceStep {
	var out []simtest.TraceStep
	compacting := w.sim.Pending(compactorTask)
	for a := 1; a <= archivers; a++ {
		pending := w.sim.Pending(archiverTask(a))
		_, held := w.leases[a]
		switch {
		case pending != nil:
			for range 3 {
				out = append(out, simtest.TraceStep{Name: w.stepNameOf(pending), Who: a})
			}
		case !held:
			if w.drained(a) {
				out = append(out, simtest.TraceStep{Name: "leaseAcquire", Who: a})
			}
		default:
			if state.Coverage < w.windows && w.attempts < maxSimulatedAttempts && !w.draining[a] {
				out = append(out, simtest.TraceStep{Name: "archLoad", Who: a}, simtest.TraceStep{Name: "archLoad", Who: a})
			}
			// A renewal and a release at one step in four: a lease that
			// changes hands at every step lets no pass finish.
			if len(w.steps)%4 == a%4 && !w.draining[a] {
				out = append(out, simtest.TraceStep{Name: "leaseRenew", Who: a})
			}
			// A release when no pass under the lease is in flight.
			// A process that drains releases as soon as it can.
			if (len(w.steps)%4 == (a+2)%4 || w.draining[a]) && w.drained(a) {
				out = append(out, simtest.TraceStep{Name: "leaseRelease", Who: a})
			}
			if compacting == nil && w.compactable(state) && !w.draining[a] {
				out = append(out, simtest.TraceStep{Name: "compLoad", Who: a}, simtest.TraceStep{Name: "compLoad", Who: a})
			}
		}
	}
	if compacting != nil {
		for range 3 {
			out = append(out, simtest.TraceStep{Name: w.stepNameOf(compacting)})
		}
	}
	// The expiry at one step in three.
	if state.Lease != nil && state.Lease.Live && len(w.steps)%3 == 0 {
		out = append(out, simtest.TraceStep{Name: "leaseExpire"})
	}
	return out
}

// compactable reports whether a compaction pass would find a bucket to merge:
// a bucket that the coverage completes and that holds two stored windows
// (spec/lean/Lifecycle, compSelect).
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
			// With the lease, archiver 1 must hold a live lease for the
			// work that is left: it gives a lost one up, the lease of the
			// other process expires, and it acquires a new one.
			_, holds := w.leases[1]
			work := state.Coverage < w.windows || (replacements && w.compactable(state))
			valid := holds && !w.draining[1] && state.Lease != nil && state.Lease.Live && state.Lease.Owner == 1 && state.Lease.Token == state.Held["1"]
			switch {
			case w.pg != nil && work && !valid:
				next := simtest.TraceStep{Name: "leaseAcquire", Who: 1, Outcome: ok}
				if holds {
					next.Name = "leaseRelease"
				} else if state.Lease.Live && state.Lease.Owner != 1 {
					next = simtest.TraceStep{Name: "leaseExpire"}
				}
				if !emit(next) {
					return
				}
				progressed = true
			case state.Coverage < w.windows:
				if !emit(simtest.TraceStep{Name: "archLoad", Who: 1, Outcome: ok}) {
					return
				}
				progressed = true
			case w.pg == nil && unwritten >= 0:
				// A late sample for every retained base window, so that the
				// backfills of the recovery add to each base window of a
				// span.
				if !emit(simtest.TraceStep{Name: "lateWrite", Lo: unwritten, Hi: unwritten + 1}) {
					return
				}
				progressed = true
			case w.pg != nil && w.compactable(state):
				if !emit(simtest.TraceStep{Name: "compLoad", Who: 1, Outcome: ok}) {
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
			case w.pg == nil && len(state.Ledger) > 0:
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
	// A run with the lease has no collector: the keys of its failed attempts
	// stay recorded.
	if w.pg != nil {
		return nil
	}
	if len(state.Ledger) != 0 {
		return violates(propOrphansAreCollected, "after the recovery the ledger still holds %v", state.Ledger)
	}
	published := w.publishedKeys()
	for _, key := range w.storedKeys() {
		if !published[key] && !w.strays[key] {
			return violates(propOrphansAreCollected, "after the recovery the unpublished object %s (key %d) is still stored", key, w.modelKey[key])
		}
	}
	// No multipart upload holds parts. An upload without a part can stay:
	// one whose creation lost its reply, or whose record and abort failed
	// (the witness NeverEmptyUploadLeft of spec/lean/Lifecycle).
	if w.s3 != nil {
		for _, upload := range w.s3.Uploads() {
			if upload.Parts > 0 {
				return violates(propOrphansAreCollected, "after the recovery the multipart upload %s of %s (key %d) still holds %d parts", upload.ID, upload.Key, w.modelKey[upload.Key], upload.Parts)
			}
		}
	}
	return nil
}
