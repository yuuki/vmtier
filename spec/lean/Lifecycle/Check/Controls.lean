import Lifecycle.Check.Replay

/-!
# The replay refuses wrong traces

`controls` damages a good trace in every step and in every field that a
comparison sees, and leaves out calls. Each damaged trace must be refused. An
accepted one means that the replay does not look at what it should.
-/

namespace Lifecycle.Check

/-- Replaces the value of the first key that the list has. -/
def damageFirst {α : Type} (f : α → α) : List (Nat × α) → Option (List (Nat × α))
  | [] => none
  | (k, v) :: rest => some ((k, f v) :: rest)

/-- One wrong observation for each field: `none` when the state has nothing
to damage there. -/
def damages : List (String × (Obs → Option Obs)) :=
  let other (good bad v : String) := if v = good then bad else good
  [ ("generation", fun o => some { o with generation := o.generation + 1 }),
    ("coverage", fun o => some { o with coverage := o.coverage + 1 }),
    ("start", fun o => some { o with start := o.start + 1 }),
    ("a window is missing", fun o => if o.windows.isEmpty then none else some { o with windows := o.windows.drop 1 }),
    ("a window of another attempt", fun o => match o.windows with
      | [] => none | w :: ws => some { o with windows := { w with att := w.att + 1 } :: ws }),
    ("the samples of a window", fun o => match o.windows with
      | [] => none | w :: ws => some { o with windows := { w with fill := w.fill ++ [w.hi] } :: ws }),
    ("an object is missing", fun o => if o.objects.isEmpty then none else some { o with objects := o.objects.drop 1 }),
    ("the bytes of an object", fun o => (damageFirst (other "Good" "Bad") o.objects).map fun x => { o with objects := x }),
    ("an object too many", fun o => some { o with objects := o.objects ++ [(99, "Good")] }),
    ("a ledger record is missing", fun o =>
      if o.ledger.isEmpty then none else some { o with ledger := o.ledger.drop 1 }),
    ("the state of a ledger record", fun o =>
      (damageFirst (other "Pending" "Deleting") o.ledger).map fun x => { o with ledger := x }),
    -- With one record time there is no other order; a run with the lease observes none.
    ("the order of the record times", fun o =>
      if o.order.length < 2 ∨ o.lease.isSome then none else some { o with order := o.order.reverse }),
    ("the state of an archiver", fun o => (damageFirst (other "AIdle" "ALoaded") o.arch).map fun x => { o with arch := x }),
    ("the state of the collector", fun o => some { o with gcPc := other "GIdle" "GForget" o.gcPc }),
    ("the next key of the collector", fun o => o.gcNext.map fun k => { o with gcNext := some (k + 1) }),
    ("the keys that the collector deleted", fun o =>
      if o.gcPc ≠ "GForget" then none else some { o with gcDeleted := o.gcDeleted ++ [99] }),
    ("the keys that the collector defers", fun o =>
      if o.gcPc ≠ "GDefer" then none else some { o with gcFailed := o.gcFailed ++ [99] }),
    ("the state of the compactor", fun o => some { o with comp := { o.comp with pc := other "RIdle" "RLoaded" o.comp.pc } }),
    ("the state of the backfiller", fun o => some { o with bf := { o.bf with pc := other "RIdle" "RLoaded" o.bf.pc } }),
    ("the next source", fun o => o.comp.next.map fun k => { o with comp := { o.comp with next := some (k + 1) } }),
    ("the late samples", fun o => some { o with late := o.late ++ [99] }),
    ("the search position", fun o => some { o with resume := if o.resume.isEmpty then [(0, 1)] else [] }),
    ("the parts of an upload", fun o => (damageFirst (· + 1) o.mpu).map fun x => { o with mpu := x }),
    ("a recorded upload", fun o => some { o with uploads := o.uploads ++ [99] }),
    ("the lease row", fun o => o.lease.map fun l => { o with lease := some { l with token := l.token + 1 } }),
    ("the token of a process", fun o => (damageFirst (· + 1) o.held).map fun x => { o with held := x }) ]

/-- The calls of an upload that succeeded: the process cannot make its next
one without them. -/
def needed (s : Step) : Bool :=
  s.outcome = some "ok" && ["Record", "PutData", "PutIndex", "GetData", "GetIndex", "MpCreate", "MpRecord", "MpComplete"].any
    fun suffix => s.name.endsWith suffix && !s.name.startsWith "gc"

structure Controls where
  tried : Nat
  /-- The damaged traces that the replay accepted. -/
  accepted : List String

/-- Every damaged version of a good trace, cut after the damaged step. -/
def controls (t : Trace) (limits : Option Instance) : Controls := Id.run do
  let mut tried := 0
  let mut accepted : List String := []
  let steps := t.steps.toArray
  for k in List.range steps.size do
    let s := steps[k]!
    if let some o := s.state then
      for (what, damage) in damages do
        if let some bad := damage o then
          tried := tried + 1
          let cut := { t with steps := ((steps.extract 0 k).push { s with state := some bad }).toList }
          if (replay cut limits).isOk then accepted := s!"step {k + 1}, {what}" :: accepted
    -- The same process goes on as if its call had been made. (Its next step is
    -- another one when the attempt ends here; then nothing is missing.)
    let same (j : Nat) := k < j && steps[j]!.who == s.who && steps[j]!.name.take 2 == s.name.take 2
    if needed s then
      if let some j := (List.range steps.size).find? same then
        if needed steps[j]! then
          tried := tried + 1
          let cut := { t with steps := ((steps.extract 0 k) ++ (steps.extract (k + 1) (j + 1))).toList }
          if (replay cut limits).isOk then accepted := s!"step {k + 1}, left out" :: accepted
  return { tried, accepted := accepted.reverse }

/-! ## Files that are no traces

A file that leaves something out must not pass with less compared. -/

def readTrace (text : String) : Parse Replayed := do replay (← parseTrace (← Lean.Json.parse text))

/-- A trace of one step, with the parameters and the fields of the state given. -/
def oneStep (params step state : String) : String :=
  "{\"spec\":\"" ++ specName ++ "\",\"main\":\"m\",\"source\":\"s\",\"params\":{" ++ params ++ "},\"steps\":[{" ++ step
    ++ ",\"state\":{" ++ state ++ "}}]}"

def plainParams : String := "\"NUM_WINDOWS\":2,\"BATCH\":4,\"TARGET\":2"
def loadStep : String := "\"name\":\"archLoad\",\"who\":1,\"outcome\":\"ok\""
def stateOf (arch rest : String) : String :=
  "\"generation\":0,\"coverage\":0,\"start\":0,\"windows\":[],\"objects\":{},\"ledger\":{},\"order\":[],\"arch\":{"
    ++ arch ++ "},\"late\":[]," ++ rest
def idle : String := "\"gc\":{\"pc\":\"GIdle\"},\"comp\":{\"pc\":\"RIdle\"},\"bf\":{\"pc\":\"RIdle\"}"

#guard (readTrace (oneStep plainParams loadStep (stateOf "\"1\":\"ALoaded\"" idle))).isOk
-- No archiver, or a part of the state left out or unknown.
#guard !(readTrace (oneStep plainParams loadStep (stateOf "" idle))).isOk
#guard !(readTrace (oneStep plainParams loadStep (stateOf "\"1\":\"ALoaded\"" "\"gc\":{\"pc\":\"GIdle\"}"))).isOk
#guard !(readTrace (oneStep plainParams loadStep (stateOf "\"1\":\"ALoaded\"" (idle ++ ",\"more\":1")))).isOk
-- A collector that deletes, or a compactor that reads, without its next key.
#guard !(readTrace (oneStep plainParams loadStep (stateOf "\"1\":\"ALoaded\"" (idle.replace "GIdle" "GDeleting")))).isOk
#guard !(readTrace (oneStep plainParams loadStep (stateOf "\"1\":\"ALoaded\"" (idle.replace "RIdle" "RSelected")))).isOk
-- A missing parameter, no step, a step that the model lacks, an outcome that the step lacks.
#guard !(readTrace (oneStep "\"NUM_WINDOWS\":2,\"BATCH\":4" loadStep (stateOf "\"1\":\"ALoaded\"" idle))).isOk
#guard !(readTrace ("{\"spec\":\"" ++ specName ++ "\",\"main\":\"m\",\"source\":\"s\",\"params\":{" ++ plainParams ++ "},\"steps\":[]}")).isOk
#guard !(readTrace (oneStep plainParams "\"name\":\"formatDisk\"" (stateOf "\"1\":\"AIdle\"" idle))).isOk
#guard !(readTrace (oneStep plainParams "\"name\":\"retire\",\"outcome\":\"ok\"" (stateOf "\"1\":\"AIdle\"" idle))).isOk
-- The lease: observed if and only if the run has one, and for every process.
def leaseParams : String := plainParams ++ ",\"LEASE\":1"
def leaseState (held : String) : String :=
  idle ++ ",\"lease\":{\"owner\":1,\"token\":1,\"live\":true},\"held\":{" ++ held ++ "}"
def acquire : String := "\"name\":\"leaseAcquire\",\"who\":1,\"outcome\":\"ok\""
#guard (readTrace (oneStep leaseParams acquire (stateOf "\"1\":\"AIdle\"" (leaseState "\"1\":1")))).isOk
#guard !(readTrace (oneStep leaseParams acquire (stateOf "\"1\":\"AIdle\"" (leaseState "")))).isOk
#guard !(readTrace (oneStep leaseParams acquire (stateOf "\"1\":\"AIdle\"" idle))).isOk
#guard !(readTrace (oneStep plainParams acquire (stateOf "\"1\":\"AIdle\"" (leaseState "\"1\":1")))).isOk
-- A process that has no compactor in a run without the lease.
#guard !(readTrace (oneStep plainParams loadStep (stateOf "\"1\":\"ALoaded\"" (idle ++ ",\"resume\":{\"1\":2}")))).isOk

end Lifecycle.Check
