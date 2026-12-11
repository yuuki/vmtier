package archive

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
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
		for _, file := range files {
			trace, err := simtest.ReadTrace(file)
			if err != nil {
				t.Fatal(err)
			}
			if trace.Spec != lifecycleSpec {
				continue
			}
			replayed++
			t.Run(filepath.Base(file), func(t *testing.T) {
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
	w := newLifecycleWorld(t, trace.Params["NUM_WINDOWS"], trace.Params["BATCH"])
	defer w.close()
	abs, err := filepath.Abs(file)
	if err != nil {
		abs = file
	}
	reproduce := fmt.Sprintf("VMTIER_MBT_TRACES=%s go test -mod=vendor ./internal/archive -run 'TestLifecycleTraces/%s$' -count=1", filepath.Dir(abs), filepath.Base(file))
	fail := func(i int, step simtest.TraceStep, v *violation, expected any) {
		t.Helper()
		kept := w.saveFailure("mbt", filepath.Base(file)+"-"+trace.Seed, trace.Main, v.property)
		t.Fatal(w.report(failureReport{
			Kind: "model-based test", Property: v.property, Detail: v.detail,
			Seed:  fmt.Sprintf("%s (quint run --main %s --seed %s)", trace.Seed, trace.Main, trace.Seed),
			Trace: abs + "; steps taken kept in " + kept, Step: i + 1, StepText: step.String(),
			Expected: expected, Observed: w.observe(), Reproduce: reproduce,
		}))
	}
	for i, step := range trace.Steps {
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
