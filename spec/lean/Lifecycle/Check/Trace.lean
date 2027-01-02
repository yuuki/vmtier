import Lean.Data.Json
import Lifecycle.Check.Instance

/-!
# Traces: recorded runs of the code and sampled runs of the model

One file format in both directions (`internal/simtest/trace.go`): the steps
by their names, and after each step the state that the Go tests observe.
`observe` is the abstraction from the model's state to that observation. This
file decides which parts of the state a comparison sees.
-/

namespace Lifecycle.Check
open Lean (Json JsonNumber)

/-! ## The observed state -/

structure ObsWindow where
  lo : Nat
  hi : Nat
  att : Nat
  fill : List Nat
  deriving DecidableEq, Repr

/-- What the Go tests see of a compactor or a backfiller: where it is, and
the next source key while it reads. -/
structure ObsRep where
  pc : String
  next : Option Nat
  deriving DecidableEq, Repr

structure ObsLease where
  owner : Nat
  token : Nat
  live : Bool
  deriving DecidableEq, Repr

/-- The abstract state of `lifecycleWorld.observe` in
`internal/archive/lifecycle_world_test.go`. -/
structure Obs where
  generation : Nat
  coverage : Nat
  start : Nat
  windows : List ObsWindow
  objects : List (Nat × String)
  ledger : List (Nat × String)
  /-- The recorded keys in groups of equal record time, the oldest first. -/
  order : List (List Nat)
  arch : List (Nat × String)
  gcPc : String
  gcNext : Option Nat
  gcDeleted : List Nat
  gcFailed : List Nat
  comp : ObsRep
  bf : ObsRep
  late : List Nat
  resume : List (Nat × Nat)
  mpu : List (Nat × Nat)
  uploads : List Nat
  lease : Option ObsLease
  held : List (Nat × Nat)
  deriving DecidableEq, Repr

def stagePc (letter : String) (idle loaded : String) (u : Upload) : String :=
  let pc := letter ++ match u.stage with
    | .idle => idle
    | .loaded => loaded
    | .recorded => "Recorded" | .putData => "PutData" | .putIndex => "PutIndex"
    | .gotData => "GotData" | .gotIndex => "GotIndex"
  match u.mp with
  | .none => pc
  | .created => pc ++ "/MCreated" | .recorded => pc ++ "/MRecorded" | .part1 => pc ++ "/MPart1"
  | .parts => pc ++ "/MParts" | .failed => pc ++ "/MFailed"

def observeRep (x : Rep) (u : Upload) : ObsRep :=
  match x.phase with
  | .idle => ⟨"RIdle", none⟩
  | .loaded => ⟨"RLoaded", none⟩
  | .selected => ⟨"RSelected", sourceKey x⟩
  | .staging => ⟨stagePc "R" "Idle" "Staged" u, none⟩

/-- The observation of a state. `procs`: the archivers that the run has.
`windows`: the base windows of the run, which bound its search positions. -/
def observe (cfg : Config) (windows : Nat) (procs : List Nat) (s : State) : Obs :=
  let keys := allKeys s
  let recorded := keys.filter fun k => s.ledger k ≠ .none
  let times := recorded.foldl (fun acc k => if acc.contains (s.time k) then acc else insertBy natLe (s.time k) acc) []
  { generation := s.generation, coverage := s.coverage, start := s.start
    windows := (normWindows s.windows).map fun w => ⟨w.lo, w.hi, w.att, w.fill⟩
    objects := keys.filterMap fun k => match s.objects k with
      | .absent => none | .good => some (k, "Good") | .bad => some (k, "Bad")
    ledger := keys.filterMap fun k => match s.ledger k with
      | .none => none | .pending => some (k, "Pending") | .retired => some (k, "Retired") | .deleting => some (k, "Deleting")
    order := times.map fun t => recorded.filter fun k => s.time k = t
    arch := procs.map fun a => (a, stagePc "A" "Idle" "Loaded" (s.up (.arch a)))
    gcPc := match s.gc.phase with
      | .idle => "GIdle" | .deleting => "GDeleting" | .forget => "GForget" | .defer => "GDefer"
    gcNext := if s.gc.phase = .deleting then s.gc.todo.head? else none
    gcDeleted := dedup s.gc.deleted, gcFailed := dedup s.gc.failed
    comp := observeRep s.comp (s.up .comp), bf := observeRep s.bf (s.up .bf)
    late := dedup s.late
    resume := ((if cfg.lease then procs else [0]).map fun a => (a, position cfg windows s (s.resume a))).filter (·.2 ≠ 0)
    mpu := keys.filterMap fun k => (s.mpu k).map ((k, ·))
    uploads := keys.filter s.uploads
    lease := if cfg.lease then some ⟨s.lease.owner, s.lease.token, s.lease.live⟩ else none
    held := if cfg.lease then procs.map fun a => (a, s.held a) else [] }

/-- The fields in which two observations differ. The code shows the
collector's two lists only in the calls that pass them, and a run with the
lease does not observe the order of the record times
(`docs/verification.md`, "The abstraction function"). -/
def differences (model code : Obs) : List String :=
  let on (name : String) (equal : Bool) : Option String := if equal then none else some name
  [ on "generation" (model.generation = code.generation), on "coverage" (model.coverage = code.coverage),
    on "start" (model.start = code.start), on "windows" (model.windows = code.windows),
    on "objects" (model.objects = code.objects), on "ledger" (model.ledger = code.ledger),
    on "order" (code.lease.isSome && code.order.isEmpty || model.order = code.order), on "arch" (model.arch = code.arch),
    on "gc.pc" (model.gcPc = code.gcPc), on "gc.next" (model.gcNext = code.gcNext),
    on "gc.deleted" (model.gcPc ≠ "GForget" || model.gcDeleted = code.gcDeleted),
    on "gc.failed" (model.gcPc ≠ "GDefer" || model.gcFailed = code.gcFailed),
    on "comp" (model.comp = code.comp), on "bf" (model.bf = code.bf), on "late" (model.late = code.late),
    on "resume" (model.resume = code.resume), on "mpu" (model.mpu = code.mpu), on "uploads" (model.uploads = code.uploads),
    on "lease" (model.lease = code.lease), on "held" (model.held = code.held) ].filterMap id

/-! ## JSON -/

abbrev Parse := Except String

def objFields (j : Json) : Parse (List (String × Json)) := do return (← j.getObj?).toList

/-- An object with exactly the required fields and any of the optional ones. -/
def fields (what : String) (j : Json) (required optional : List String) : Parse Unit := do
  let present := (← objFields j).map (·.1)
  for f in required do
    if !present.contains f then throw s!"{what} lacks {f}"
  for f in present do
    if !(required ++ optional).contains f then throw s!"{what} has the unknown field {f}"

def nat (what : String) (j : Json) : Parse Nat :=
  match j.getNat? with | .ok n => pure n | .error _ => throw s!"{what} is not a natural number: {j.compress}"

def natField (j : Json) (f : String) : Parse Nat := do nat f (← j.getObjVal? f)

def natFieldD (j : Json) (f : String) : Parse Nat :=
  match j.getObjVal? f with | .ok v => nat f v | .error _ => pure 0

def nats (what : String) (j : Json) : Parse (List Nat) := do (← j.getArr?).toList.mapM (nat what)

def natsD (j : Json) (f : String) : Parse (List Nat) :=
  match j.getObjVal? f with | .ok v => nats f v | .error _ => pure []

/-- An object whose fields are numbers, in the order of the numbers. -/
def natMap {α : Type} (what : String) (value : Json → Parse α) (j : Json) : Parse (List (Nat × α)) := do
  let kvs ← (← objFields j).mapM fun (k, v) => do
    let some n := k.toNat? | throw s!"{what}: {k} is not a number"
    return (n, ← value v)
  return sortBy (fun a b => natLe a.1 b.1) kvs

def natMapD {α : Type} (j : Json) (f : String) (value : Json → Parse α) : Parse (List (Nat × α)) :=
  match j.getObjVal? f with | .ok v => natMap f value v | .error _ => pure []

def parseRep (name : String) (j : Json) : Parse ObsRep := do
  let r ← j.getObjVal? name
  fields name r ["pc"] ["next"]
  let pc ← (← r.getObjVal? "pc").getStr?
  let next := match r.getObjVal? "next" with | .ok v => some v | .error _ => none
  if pc = "RSelected" ∧ next.isNone then throw s!"{name} names no next source key"
  return ⟨pc, ← next.mapM (nat "next")⟩

def parseObs (j : Json) : Parse Obs := do
  fields "the state" j
    ["generation", "coverage", "start", "windows", "objects", "ledger", "order", "arch", "gc", "comp", "bf", "late"]
    ["resume", "mpu", "uploads", "lease", "held"]
  let gc ← j.getObjVal? "gc"
  fields "gc" gc ["pc"] ["next", "deleted", "failed"]
  let windows ← (← (← j.getObjVal? "windows").getArr?).toList.mapM fun w => do
    fields "a window" w ["lo", "hi", "att", "fill"] []
    return (⟨← natField w "lo", ← natField w "hi", ← natField w "att", dedup (← nats "fill" (← w.getObjVal? "fill"))⟩ : ObsWindow)
  let str (v : Json) : Parse String := v.getStr?
  let lease ← match j.getObjVal? "lease" with
    | .error _ => pure none
    | .ok l => do
      fields "lease" l ["owner", "token", "live"] []
      pure (some ⟨← natField l "owner", ← natField l "token", ← (← l.getObjVal? "live").getBool?⟩)
  let pc ← str (← gc.getObjVal? "pc")
  let next ← natFieldD gc "next"
  if pc = "GDeleting" ∧ next = 0 then throw "the collector deletes, but the state names no next key"
  return {
    generation := ← natField j "generation", coverage := ← natField j "coverage", start := ← natField j "start"
    windows := sortBy (fun v w => natLe v.lo w.lo) windows
    objects := ← natMap "objects" str (← j.getObjVal? "objects"), ledger := ← natMap "ledger" str (← j.getObjVal? "ledger")
    order := ← (← (← j.getObjVal? "order").getArr?).toList.mapM fun g => return sortNat (← nats "order" g)
    arch := ← natMap "arch" str (← j.getObjVal? "arch")
    gcPc := pc, gcNext := if next = 0 then none else some next
    gcDeleted := dedup (← natsD gc "deleted"), gcFailed := dedup (← natsD gc "failed")
    comp := ← parseRep "comp" j, bf := ← parseRep "bf" j
    late := sortNat (← nats "late" (← j.getObjVal? "late"))
    resume := ← natMapD j "resume" (nat "resume"), mpu := ← natMapD j "mpu" (nat "mpu")
    uploads := sortNat (← natsD j "uploads"), lease, held := ← natMapD j "held" (nat "held") }

def obj (fs : List (String × Json)) : Json := Json.mkObj fs
def num (n : Nat) : Json := Json.num n
def arr {α : Type} (f : α → Json) (xs : List α) : Json := Json.arr (xs.map f).toArray
def mapJson {α : Type} (f : α → Json) (xs : List (Nat × α)) : Json := obj (xs.map fun (k, v) => (toString k, f v))

def Obs.toJson (o : Obs) : Json :=
  let some? (c : Bool) (f : String) (v : Json) : List (String × Json) := if c then [(f, v)] else []
  let rep (r : ObsRep) := obj ([("pc", .str r.pc)] ++ (r.next.map fun k => ("next", num k)).toList)
  obj <|
    [ ("generation", num o.generation), ("coverage", num o.coverage), ("start", num o.start),
      ("windows", arr (fun w => obj [("lo", num w.lo), ("hi", num w.hi), ("att", num w.att), ("fill", arr num w.fill)]) o.windows),
      ("objects", mapJson .str o.objects), ("ledger", mapJson .str o.ledger), ("order", arr (arr num) o.order),
      ("arch", mapJson .str o.arch),
      ("gc", obj ([("pc", .str o.gcPc)] ++ (o.gcNext.map fun k => ("next", num k)).toList
        ++ some? (!o.gcDeleted.isEmpty) "deleted" (arr num o.gcDeleted) ++ some? (!o.gcFailed.isEmpty) "failed" (arr num o.gcFailed))),
      ("comp", rep o.comp), ("bf", rep o.bf), ("late", arr num o.late) ]
    ++ some? (!o.resume.isEmpty) "resume" (mapJson num o.resume)
    ++ some? (!o.mpu.isEmpty) "mpu" (mapJson num o.mpu)
    ++ some? (!o.uploads.isEmpty) "uploads" (arr num o.uploads)
    ++ (match o.lease with
      | none => []
      | some l => [("lease", obj [("owner", num l.owner), ("token", num l.token), ("live", .bool l.live)]), ("held", mapJson num o.held)])

/-! ## Steps -/

structure Step where
  name : String
  who : Nat := 0
  outcome : Option String := none
  /-- A claim's threshold as a key: the oldest key recorded at that time. -/
  upto : Nat := 0
  lo : Nat := 0
  hi : Nat := 0
  state : Option Obs := none
  deriving Inhabited

structure Trace where
  /-- The instance that a sampled trace is a run of. -/
  main : String
  windows : Nat
  batch : Nat
  target : Nat
  multipart : Bool
  lease : Bool
  steps : List Step

def outcomeName : Outcome → String
  | .ok => "ok" | .fail => "fail" | .lost => "lost" | .torn => "torn" | .tornErr => "partial" | .slow => "slow"

def parseOutcome (o : String) : Parse Outcome :=
  match [Outcome.ok, .fail, .lost, .torn, .tornErr, .slow].find? (outcomeName · = o) with
  | some o => pure o
  | none => throw s!"unknown outcome {o}"

def procPrefix : Proc → String
  | .arch _ => "arch" | .comp => "comp" | .bf => "bf"

/-- The name of an action in a trace, and its process. -/
def actionName : Action → String × Nat
  | .archLoad a _ => ("archLoad", a)
  | .record p _ => at_ p "Record" | .putData p _ => at_ p "PutData" | .putIndex p _ => at_ p "PutIndex"
  | .mp p c _ => at_ p (match c with
    | .create => "MpCreate" | .record => "MpRecord" | .part => "MpPart" | .complete => "MpComplete" | .abort => "MpAbort")
  | .getData p _ => at_ p "GetData" | .getIndex p _ => at_ p "GetIndex"
  | .publish a _ => ("archPublish", a)
  | .crash p => at_ p "Crash"
  | .retire => ("retire", 0) | .gcClaim .. => ("gcClaim", 0) | .gcAbort _ => ("gcAbort", 0) | .gcDelete _ => ("gcDelete", 0)
  | .gcForget _ => ("gcForget", 0) | .gcDefer _ => ("gcDefer", 0) | .gcCrash => ("gcCrash", 0)
  | .compLoad a _ => ("compLoad", a) | .compSelect _ => ("compSelect", 0) | .srcGet p _ => at_ p "Get"
  | .compCommit _ => ("compCommit", 0) | .lateWrite _ => ("lateWrite", 0) | .bfLoad .. => ("bfLoad", 0)
  | .bfSelect _ => ("bfSelect", 0) | .bfCommit _ => ("bfCommit", 0)
  | .leaseAcquire a _ => ("leaseAcquire", a) | .leaseExpire => ("leaseExpire", 0)
  | .leaseRenew a _ => ("leaseRenew", a) | .leaseRelease a _ => ("leaseRelease", a)
where
  at_ (p : Proc) (suffix : String) : String × Nat :=
    (procPrefix p ++ suffix, match p with | .arch a => a | _ => 0)

/-- The steps without an outcome in a trace. -/
def noOutcome : List String :=
  ["archCrash", "gcCrash", "compCrash", "bfCrash", "retire", "lateWrite", "leaseExpire"]

/-- The action that a step names, taken in the state `s`. -/
def Step.action (t : Step) (s : State) : Parse Action := do
  let o ← match t.outcome with
    | some o => if noOutcome.contains t.name then throw s!"{t.name} has no outcome" else parseOutcome o
    | none => if noOutcome.contains t.name then pure .ok else throw s!"{t.name} needs an outcome"
  let upto := if t.upto = 0 then 0 else s.time t.upto
  let perProc (p : Proc) : List Action :=
    [.record p o, .putData p o, .putIndex p o, .mp p .create o, .mp p .record o, .mp p .part o, .mp p .complete o,
     .mp p .abort o, .getData p o, .getIndex p o, .crash p, .srcGet p o]
  let all : List Action :=
    [.archLoad t.who o, .publish t.who o, .retire, .gcClaim upto o, .gcAbort o, .gcDelete o, .gcForget o, .gcDefer o,
     .gcCrash, .compLoad t.who o, .compSelect o, .compCommit o, .lateWrite t.lo, .bfLoad t.lo t.hi o, .bfSelect o,
     .bfCommit o, .leaseAcquire t.who o, .leaseExpire, .leaseRenew t.who o, .leaseRelease t.who o]
    ++ perProc (.arch t.who) ++ perProc .comp ++ perProc .bf
  match all.find? (actionName · = (t.name, t.who)) with
  | some a => pure a
  | none => throw s!"step {t.name} with process {t.who} is no action of the model"

/-- The step of a trace for an action that the model took from `before`. -/
def stepOf (before : State) (a : Action) (after : Obs) : Step :=
  let (name, who) := actionName a
  { name, who, outcome := if noOutcome.contains name then none else some (outcomeName (Action.outcome a))
    upto := match a with
      | .gcClaim t _ => ((allKeys before).find? fun k =>
          (before.ledger k = .pending ∨ before.ledger k = .retired) ∧ before.time k = t).getD 0
      | _ => 0
    lo := match a with | .bfLoad lo _ _ => lo | .lateWrite i => i | _ => 0
    hi := match a with | .bfLoad _ hi _ => hi | .lateWrite i => i + 1 | _ => 0
    state := some after }

def Step.toJson (t : Step) : Json :=
  let some? (c : Bool) (f : String) (v : Json) : List (String × Json) := if c then [(f, v)] else []
  obj <| [("name", .str t.name)] ++ some? (t.who ≠ 0) "who" (num t.who)
    ++ (t.outcome.map fun o => ("outcome", Json.str o)).toList
    ++ some? (t.upto ≠ 0) "upto" (num t.upto) ++ some? (t.hi ≠ 0) "lo" (num t.lo) ++ some? (t.hi ≠ 0) "hi" (num t.hi)
    ++ (t.state.map fun s => ("state", s.toJson)).toList

def parseStep (j : Json) : Parse Step := do
  fields "a step" j ["name"] ["who", "outcome", "upto", "lo", "hi", "state"]
  let outcome ← match j.getObjVal? "outcome" with | .ok v => some <$> v.getStr? | .error _ => pure none
  let state ← match j.getObjVal? "state" with | .ok v => some <$> parseObs v | .error _ => pure none
  return { name := ← (← j.getObjVal? "name").getStr?, who := ← natFieldD j "who", outcome, upto := ← natFieldD j "upto"
           lo := ← natFieldD j "lo", hi := ← natFieldD j "hi", state }

/-- The name that a trace gives the model it belongs to. -/
def specName : String := "spec/lean/Lifecycle"

def parseTrace (j : Json) : Parse Trace := do
  fields "the trace" j ["spec", "main", "source", "params", "steps"] ["seed", "note"]
  let spec ← (← j.getObjVal? "spec").getStr?
  if spec ≠ specName then throw s!"a trace of {spec}, not of {specName}"
  let p ← j.getObjVal? "params"
  fields "params" p ["NUM_WINDOWS", "BATCH", "TARGET"] ["MULTIPART", "LEASE"]
  let mut steps := #[]
  let mut i := 1
  for s in ← (← j.getObjVal? "steps").getArr? do
    match parseStep s with
    | .ok s => steps := steps.push s
    | .error e => throw s!"step {i}: {e}"
    i := i + 1
  if steps.isEmpty then throw "the trace has no step"
  return { main := ← (← j.getObjVal? "main").getStr?
           windows := ← natField p "NUM_WINDOWS", batch := ← natField p "BATCH", target := ← natField p "TARGET"
           multipart := (← natFieldD p "MULTIPART") = 1, lease := (← natFieldD p "LEASE") = 1, steps := steps.toList }

end Lifecycle.Check
