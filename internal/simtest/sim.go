// Package simtest runs production code under a schedule that a test controls.
//
// A test gives each simulated process (a task) wrappers of the real catalog
// and the real object store. Every call a task makes on a wrapper stops
// before it takes effect, until the test grants it an outcome: success, an
// error without effect, an effect whose reply is lost, or a damaged upload. A
// test can also stop a task for good at any call, which is a crash: the
// task's later calls have no effect, and only what the catalog and the store
// hold survives.
//
// The package must run inside a testing/synctest bubble. The bubble provides
// a virtual clock, which Advance moves, and synctest.Wait tells the scheduler
// that every task is blocked at its next call or has returned. Exactly one
// task runs at a time, so an execution is a sequence of calls that the test
// chose, and the same choices give the same sequence.
//
// For the archiver lease the catalog is a PostgreSQL catalog, and Leases is a
// task's view of its lease. For multipart uploads the store is S3: an S3 endpoint in memory that real
// S3 clients (objectstore.S3) reach, with one call for each HTTP request.
//
// Limits. The schedule points are the calls on the wrappers: code between two
// calls of one task runs without interruption, so a data race inside one
// process is not explored (the Go race detector covers those). The catalog
// and the store behind the wrappers are real, with real file and SQLite I/O:
// a crash here discards a process's memory, but never tears a file write or
// loses an fsync, and the order of two calls is the order the test grants,
// never the order of a real network. The Go runtime's own choices (map
// iteration order, goroutines inside one call) are not controlled; a run is
// reproducible only as far as the code under test does not let them change
// the order or the arguments of its calls.
package simtest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing/synctest"
	"time"
)

// Outcome is how a granted call ends.
type Outcome string

const (
	// OK performs the call and returns its result.
	OK Outcome = "ok"
	// Fail returns ErrInjected without performing the call.
	Fail Outcome = "fail"
	// Lost performs the call and, if it succeeded, returns ErrLostReply.
	Lost Outcome = "lost"
	// Torn stores damaged bytes for a PUT and returns success.
	Torn Outcome = "torn"
	// Partial stores damaged bytes for a PUT and returns ErrInjected.
	Partial Outcome = "partial"
)

var (
	// ErrInjected is the error of a call that the test failed.
	ErrInjected = errors.New("simtest: injected failure")
	// ErrLostReply is the error of a call that took effect and whose reply
	// the test dropped.
	ErrLostReply = errors.New("simtest: the call took effect and its reply was lost")
	// ErrCrashed is the error of every call of a task that the test stopped.
	ErrCrashed = errors.New("simtest: the process has crashed")
)

// Op is one call of a task on a wrapper.
type Op struct {
	Task string `json:"task"`
	// Name is the method called: "Status", "Put", "PublishWindow", and so on.
	Name string `json:"name"`
	// Keys are the object keys that the call names, in the caller's order.
	Keys []string `json:"keys,omitempty"`
	// Outcome is the outcome that the test granted.
	Outcome Outcome `json:"outcome,omitempty"`
	// Error is the error text that the caller received, or "".
	Error string `json:"error,omitempty"`
	// Returned are the object keys that the call returned (a claim).
	Returned []string `json:"returned,omitempty"`
	// At is the virtual time of the call in Unix milliseconds.
	At int64 `json:"at_ms"`
	// Arg holds call arguments that a test may want to inspect.
	Arg any `json:"-"`
	// Err is the error that the caller received.
	Err error `json:"-"`
}

func (o Op) String() string {
	s := fmt.Sprintf("%s %s", o.Task, o.Name)
	if len(o.Keys) > 0 {
		s += fmt.Sprintf(" %v", o.Keys)
	}
	if o.Outcome != "" {
		s += " -> " + string(o.Outcome)
	}
	if o.Error != "" {
		s += " (" + o.Error + ")"
	}
	return s
}

type task struct {
	name    string
	pending *Op
	grant   chan Outcome
	started bool
	done    bool
	dead    bool
	err     error
}

// Sim schedules tasks. Its methods are for the test's goroutine, inside the
// synctest bubble that also started every task.
type Sim struct {
	// FlipDamage makes the next damaged uploads keep their length and
	// change one byte, instead of storing the first half.
	FlipDamage bool

	mu    sync.Mutex
	tasks map[string]*task
	log   []Op
}

func New() *Sim { return &Sim{tasks: map[string]*task{}} }

func (s *Sim) task(name string) *task {
	t := s.tasks[name]
	if t == nil {
		t = &task{name: name}
		s.tasks[name] = t
	}
	return t
}

// Go starts fn as the task name and returns when it waits at its first call
// or has returned. A task of that name must not be running.
func (s *Sim) Go(name string, fn func() error) {
	s.mu.Lock()
	t := s.task(name)
	if t.started && !t.done {
		s.mu.Unlock()
		panic("simtest: task " + name + " is already running")
	}
	*t = task{name: name, grant: make(chan Outcome), started: true}
	s.mu.Unlock()
	go func() {
		err := fn()
		s.mu.Lock()
		t.done, t.err, t.pending = true, err, nil
		s.mu.Unlock()
	}()
	synctest.Wait()
}

// Pending returns the call that the task waits to make, or nil when the task
// is not running.
func (s *Sim) Pending(name string) *Op {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tasks[name]
	if t == nil || t.done || t.pending == nil {
		return nil
	}
	op := *t.pending
	return &op
}

// Running reports whether the task was started and has not returned.
func (s *Sim) Running(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tasks[name]
	return t != nil && t.started && !t.done
}

// Result returns the error that the task's function returned. ok is false
// while the task runs or when it never started.
func (s *Sim) Result(name string) (err error, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tasks[name]
	if t == nil || !t.done {
		return nil, false
	}
	return t.err, true
}

// Step lets the task make its pending call with the given outcome and
// returns the call as it ended. When Step returns, the task waits at its
// next call or has returned.
func (s *Sim) Step(name string, outcome Outcome) Op {
	s.mu.Lock()
	t := s.tasks[name]
	if t == nil || t.done || t.pending == nil {
		s.mu.Unlock()
		panic("simtest: task " + name + " has no pending call")
	}
	before := len(s.log)
	s.mu.Unlock()
	t.grant <- outcome
	synctest.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.log) <= before {
		panic("simtest: task " + name + " did not finish its call")
	}
	return s.log[before]
}

// Crash stops the task for good: its pending call and every later call
// return ErrCrashed without effect. Crash returns when the task's function
// has returned. Crashing a task that is not running does nothing.
func (s *Sim) Crash(name string) {
	s.mu.Lock()
	t := s.tasks[name]
	if t == nil || t.done || !t.started {
		s.mu.Unlock()
		return
	}
	t.dead = true
	pending := t.pending != nil
	s.log = append(s.log, Op{Task: name, Name: "Crash", At: time.Now().UnixMilli()})
	s.mu.Unlock()
	if pending {
		t.grant <- OK
	}
	synctest.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !t.done {
		panic("simtest: crashed task " + name + " did not return")
	}
}

// Advance moves the virtual clock forward by d. Tasks whose deadlines pass
// run until they wait at a call again or return.
func (s *Sim) Advance(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// Log returns the calls made so far, in the order they took place, with the
// crashes among them.
func (s *Sim) Log() []Op {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Op(nil), s.log...)
}

// enter blocks the calling task until the test grants its call. It returns
// false when the call must not take effect: the task has crashed, or ctx
// ended while the call waited (a call that timed out before it was sent).
func (s *Sim) enter(ctx context.Context, name string, op *Op) (Outcome, error) {
	s.mu.Lock()
	t := s.tasks[name]
	if t == nil || !t.started || t.done {
		s.mu.Unlock()
		panic("simtest: call " + op.Name + " outside a running task " + name)
	}
	if t.dead {
		s.mu.Unlock()
		return "", ErrCrashed
	}
	if t.pending != nil {
		s.mu.Unlock()
		panic("simtest: task " + name + " makes two calls at once: " + t.pending.Name + " and " + op.Name)
	}
	op.Task = name
	t.pending = op
	s.mu.Unlock()
	var outcome Outcome
	var err error
	select {
	case outcome = <-t.grant:
	case <-ctx.Done():
		err = ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t.pending = nil
	if t.dead {
		return "", ErrCrashed
	}
	if err != nil {
		op.Outcome, op.Err, op.Error, op.At = "timeout", err, err.Error(), time.Now().UnixMilli()
		s.log = append(s.log, *op)
		return "", err
	}
	op.Outcome = outcome
	return outcome, nil
}

// exit records a granted call as it ended.
func (s *Sim) exit(op *Op, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	op.Err = err
	if err != nil {
		op.Error = err.Error()
	}
	op.At = time.Now().UnixMilli()
	s.log = append(s.log, *op)
}

// call runs one wrapped call that returns a value.
func call[T any](s *Sim, ctx context.Context, task string, op *Op, real func() (T, error)) (T, error) {
	var zero T
	outcome, err := s.enter(ctx, task, op)
	if err != nil {
		return zero, err
	}
	var v T
	switch outcome {
	case OK:
		v, err = real()
	case Lost:
		if v, err = real(); err == nil {
			v, err = zero, ErrLostReply
		}
	case Fail:
		err = ErrInjected
	default:
		panic(fmt.Sprintf("simtest: outcome %q does not apply to %s", outcome, op.Name))
	}
	if keys, ok := any(v).([]string); ok {
		op.Returned = append([]string(nil), keys...)
	}
	s.exit(op, err)
	return v, err
}

// do runs one wrapped call that returns only an error.
func do(s *Sim, ctx context.Context, task string, op *Op, real func() error) error {
	_, err := call(s, ctx, task, op, func() (struct{}, error) { return struct{}{}, real() })
	return err
}
