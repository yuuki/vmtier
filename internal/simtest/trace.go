package simtest

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Trace is a sequence of steps of the model in spec/lean/Lifecycle, with the
// abstract state after each step. "lifecycle generate" samples one from the
// model, for a test to replay against the code; a simulation test writes one
// from the calls that the code made, for "lifecycle replay" to check against
// the model.
type Trace struct {
	// Spec and Main name the model and the instance of the steps.
	Spec string `json:"spec"`
	Main string `json:"main"`
	// Source is "model", the test that recorded the trace, or "quint" for a
	// kept trace that an earlier version of the model gave.
	Source string `json:"source"`
	// Seed reproduces the trace from its source.
	Seed string `json:"seed,omitempty"`
	// Note says why a committed trace is kept.
	Note string `json:"note,omitempty"`
	// Params are the model constants that the code's configuration follows.
	Params map[string]int `json:"params"`
	Steps  []TraceStep    `json:"steps"`
}

// TraceStep is one step: the action of the model, its arguments, and the
// abstract state that follows.
type TraceStep struct {
	Name    string `json:"name"`
	Who     int    `json:"who,omitempty"`
	Outcome string `json:"outcome,omitempty"`
	// Upto, for a claim, is a key whose ledger record time is the newest
	// that the claim takes; 0 takes no pending or retired key.
	Upto int `json:"upto,omitempty"`
	// Lo and Hi are the base windows [Lo, Hi) of the range that a backfill
	// is asked for, or the one base window that gains a late sample.
	Lo    int             `json:"lo,omitempty"`
	Hi    int             `json:"hi,omitempty"`
	State json.RawMessage `json:"state,omitempty"`
}

func (s TraceStep) String() string {
	out := s.Name
	if s.Who != 0 {
		out += fmt.Sprintf(" who=%d", s.Who)
	}
	if s.Outcome != "" {
		out += " outcome=" + s.Outcome
	}
	if s.Upto != 0 {
		out += fmt.Sprintf(" upto=%d", s.Upto)
	}
	if s.Hi != 0 {
		out += fmt.Sprintf(" windows=[%d,%d)", s.Lo, s.Hi)
	}
	return out
}

// ReadTrace reads one trace file.
func ReadTrace(path string) (*Trace, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var t Trace
	if err := json.Unmarshal(data, &t); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if t.Spec == "" || len(t.Steps) == 0 {
		return nil, fmt.Errorf("%s: not a trace of a model in specs/", path)
	}
	return &t, nil
}

// TraceFiles returns the trace files of a directory, sorted by name.
func TraceFiles(dir string) ([]string, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	out := files[:0]
	for _, f := range files {
		if !strings.HasPrefix(filepath.Base(f), ".") {
			out = append(out, f)
		}
	}
	return out, nil
}

// WriteTrace writes a trace file, creating its directory.
func WriteTrace(path string, t *Trace) error {
	data, err := json.MarshalIndent(t, "", " ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}
