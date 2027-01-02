import Lifecycle.Check.Trace

/-!
# Replay of a recorded run

`replay` takes the steps of a trace with the model's own `step` and compares
the observation after each. It never repairs the model's state: a step that
the model cannot take, a state that differs and a broken property each end it.
Acceptance means that this one run is a run of the model as far as `observe`
sees it. It says nothing about runs that were not recorded.
-/

namespace Lifecycle.Check

/-- The implementation, as the run of a trace configures it. The steps that
the model does not have together with the lease are refused by `excluded`. -/
def Trace.config (t : Trace) : Config :=
  { target := t.target, batch := t.batch, compact := true, backfill := true, retain := true
    multipart := t.multipart, lease := t.lease }

/-- Steps that a run with the lease cannot have: the Go tests do not control
the clock of its database, and a backfill has no lease check here. -/
def excluded (name : String) : Bool :=
  ["retire", "lateWrite", "archCrash", "compCrash"].contains name || name.startsWith "bf" || name.startsWith "gc"

/-- What a step of a trace must hold so that it is compared at all.
`recorded`: the trace comes from the code, not from the model. -/
def checkStep (t : Trace) (recorded : Bool) (i : Nat) (s : Step) (procs : List Nat) : Parse Unit := do
  if t.lease && excluded s.name then throw s!"{s.name} is not modeled together with the lease"
  match s.state with
  | none =>
    -- Several calls that one timeout failed share the state after the last.
    if ¬(i < t.steps.length ∧ s.outcome = some "fail") then throw "no observed state"
  | some o =>
    if o.arch.isEmpty then throw "the state names no archiver, so none would be compared"
    if o.arch.map (·.1) ≠ procs then throw "the states name different archivers"
    if t.lease ∧ (o.lease.isNone ∨ o.held.map (·.1) ≠ procs) then
      throw "a run with the lease must observe the lease row and the token of every process"
    if ¬t.lease ∧ (o.lease.isSome ∨ ¬o.held.isEmpty) then throw "the state has a lease, and the run has none"
    if t.lease ∧ recorded ∧ ¬o.order.isEmpty then throw "a run with the lease observes no order of the record times"

/-- A run that the model followed to its end. -/
structure Replayed where
  steps : Nat
  last : Edge
  /-- The properties were evaluated on this many steps. -/
  compared : Nat

/-- Replays a trace. `limits` bounds the run by an instance (a kept witness
must be a run of its instance); without it only the number of windows
counts. -/
def replay (t : Trace) (limits : Option Instance := none) : Parse Replayed := do
  let procs := ((t.steps.filterMap (·.state)).head?.map fun o => o.arch.map (·.1)).getD []
  let n := t.steps.length
  let inst : Instance := limits.getD
    { name := "recorded run", cfg := t.config
      bounds := { archivers := procs, windows := t.windows, attempts := n, claims := n, faults := n, crashes := n
                  tokens := n, late := n } }
  let mut s := init
  let mut used : Used := {}
  let mut last : Option Edge := none
  let mut compared := 0
  let mut i := 0
  for x in t.steps do
    i := i + 1
    let fail {α : Type} (why : String) : Parse α := throw s!"step {i} of {n}, {x.name} {x.outcome.getD ""}: {why}"
    match checkStep t limits.isNone i x procs with | .error e => fail e | .ok () => pure ()
    let a ← match x.action s with | .ok a => pure a | .error e => fail e
    let before := s
    match step inst.cfg s a with
    | none => fail "the model cannot take this step here"
    | some s' =>
      used := used.add a
      if !(inst.bounds.allow used s a s' && admitted inst s a) then fail "the step is outside the bounds of the run"
      s := s'
    if let some code := x.state then
      let ds := differences (observe inst.cfg t.windows procs s) code
      if !ds.isEmpty then
        fail s!"the model is not in the state that the code observed; different: {", ".intercalate ds}; the model has {(observe inst.cfg t.windows procs s).toJson.compress}"
      compared := compared + 1
    let e : Edge := { inst, before, action := a, used, after := s }
    if let some name := firstBroken properties e then fail s!"the step breaks {name}"
    last := some e
  match last with
  | none => throw "the trace has no step"
  | some e => return { steps := n, last := e, compared }

end Lifecycle.Check
