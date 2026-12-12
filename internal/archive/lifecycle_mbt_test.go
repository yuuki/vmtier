package archive

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/yuuki/vmtier/internal/simtest"
)

// TestLifecycleTraces replays traces of specs/lifecycle.qnt against the
// code: model-based testing. For every step of a trace it makes the code
// take the same step (the same call, with the same outcome), then compares
// the state it observes with the state of the model, and checks the safety
// properties on the code's own state.
//
// The traces in testdata/lifecycle are kept regressions: executions that
// reach each situation the model's witnesses name, and failures found
// earlier. VMTIER_MBT_TRACES names a directory of further traces, which
// `make test-mbt` fills from fresh samples of the model.
func TestLifecycleTraces(t *testing.T) {
	dirs := []string{filepath.Join("testdata", "lifecycle")}
	if extra := os.Getenv("VMTIER_MBT_TRACES"); extra != "" {
		dirs = append(dirs, extra)
	}
	replayed := 0
	for _, dir := range dirs {
		files, err := simtest.TraceFiles(dir)
		if err != nil {
			t.Fatal(err)
		}
		// A directory that was asked for and holds nothing must not pass.
		if len(files) == 0 {
			t.Fatalf("no trace file in %s", dir)
		}
		for _, file := range files {
			trace, err := simtest.ReadTrace(file)
			if err != nil {
				t.Fatal(err)
			}
			if trace.Spec != lifecycleSpec {
				t.Fatalf("%s is a trace of %s, not of %s", file, trace.Spec, lifecycleSpec)
			}
			if trace.Params["NUM_WINDOWS"] < 1 || trace.Params["BATCH"] < 1 || trace.Params["TARGET"] < 2 {
				t.Fatalf("%s does not give NUM_WINDOWS, BATCH and TARGET", file)
			}
			replayed++
			t.Run(filepath.Base(file), func(t *testing.T) {
				// The skip of a trace with the lease must be the subtest's:
				// a skip inside the bubble reports the subtest as passed.
				if trace.Params["LEASE"] == 1 && os.Getenv(lifecyclePostgresDSN) == "" {
					t.Skip("set " + lifecyclePostgresDSN + " to a disposable PostgreSQL database (make verify starts one)")
				}
				synctest.Test(t, func(t *testing.T) { replayLifecycleTrace(t, file, trace) })
			})
		}
	}
	if replayed == 0 {
		t.Fatal("no trace of specs/lifecycle.qnt to replay")
	}
}

// replayLifecycleTrace fails the test with a report at the first step whose
// outcome in the code differs from the trace.
func replayLifecycleTrace(t *testing.T, file string, trace *simtest.Trace) {
	// A trace of an instance with multipart uploads runs on the S3 store.
	kind := worldDirectory
	switch {
	case trace.Params["MULTIPART"] == 1:
		kind = worldS3
	case trace.Params["LEASE"] == 1:
		// A trace of an instance with the lease runs on a PostgreSQL catalog.
		kind = worldPostgres
	}
	w := newLifecycleWorld(t, trace.Params["NUM_WINDOWS"], trace.Params["BATCH"], kind)
	if kind == worldPostgres {
		// The two processes that compete for the lease.
		w.archiverCount = 2
	}
	w.target = trace.Params["TARGET"]
	defer w.close()
	abs, err := filepath.Abs(file)
	if err != nil {
		abs = file
	}
	reproduce := fmt.Sprintf("VMTIER_MBT_TRACES=%s go test -mod=vendor ./internal/archive -run 'TestLifecycleTraces/%s$' -count=1", filepath.Dir(abs), filepath.Base(file))
	fail := func(i int, step simtest.TraceStep, v *violation, expected any) {
		t.Helper()
		// A step that the code refused is not among the steps taken.
		var refused *simtest.TraceStep
		if len(w.steps) == i {
			refused = &step
		}
		kept := w.saveFailure("mbt", strings.TrimSuffix(filepath.Base(file), ".json"), trace.Main, v.property, refused)
		t.Fatal(w.report(failureReport{
			Kind: "model-based test", Property: v.property, Detail: v.detail,
			Seed:  fmt.Sprintf("%s (trace from %s, model instance %s)", trace.Seed, trace.Source, trace.Main),
			Trace: abs + "; steps taken kept in " + kept, Step: i + 1, StepText: step.String(),
			Expected: expected, Observed: w.observe(), Reproduce: reproduce,
		}))
	}
	for i, step := range trace.Steps {
		// Every other step damages an upload without changing its length.
		w.sim.FlipDamage = i%2 == 1
		var model lifecycleState
		if len(step.State) > 0 {
			if err := json.Unmarshal(step.State, &model); err != nil {
				t.Fatalf("%s step %d: %v", file, i+1, err)
			}
		}
		if v := w.apply(step); v != nil {
			fail(i, step, v, model)
		}
		// The safety properties first, on the code alone: a failure then
		// names the property and not only a difference from the model.
		if v := w.checkInvariants(); v != nil {
			fail(i, step, v, model)
		}
		if len(step.State) == 0 {
			continue
		}
		if diff := diffStates(model, w.observe()); diff != "" {
			fail(i, step, violates(propLifecycleRefinement, "after the step, %s", diff), model)
		}
	}
}
