import Lifecycle.Check.Trace

/-!
# Random runs of an instance

With equal weights for every possible step a run rarely gets far: a backfill
of a compacted span needs about thirty-five calls that succeed, with no
retirement in between. So seven steps out of eight are taken from the ones
that `useful` gives a weight: calls that succeed and lead on, and a few
chosen faults. Every run is a run of the model; nothing here decides what is
possible.
-/

namespace Lifecycle.Check

/-- Every base window of `[lo, hi)` whose late sample is missing. -/
def lacksSample (s : State) (lo hi : Nat) : Bool :=
  s.late.any fun i => decide (lo ≤ i ∧ i < hi) && !s.windows.any fun w => w.covers i && decide (i ∈ w.fill)

/-- The weight of a step in a run that gets far: 8 for one that leads on, 2
and 1 for one that is taken at one chance in four and in eight. -/
def useful (i : Instance) (s : State) (a : Action) : Nat :=
  let c := i.cfg
  let archivers := i.bounds.archivers.map fun a => (s.up (.arch a)).stage
  let compactable := s.comp.phase = .idle ∧ bucketEnd c s.start < bucketEnd c s.coverage ∧ 2 ≤ s.windows.length
  let manyBuckets := c.target < bucketEnd c i.bounds.windows
  let yes (b : Bool) := if b then 8 else 0
  match a with
  | .archLoad _ .ok | .record _ .ok | .putData _ .ok | .putIndex _ .ok | .getData _ .ok | .getIndex _ .ok
  | .publish _ .ok | .leaseAcquire _ .ok | .compSelect .ok | .srcGet _ .ok | .compCommit .ok | .compCommit .lost
  | .lateWrite _ | .bfSelect .ok | .bfCommit .ok | .bfCommit .lost | .gcAbort .ok | .gcDelete .ok | .gcForget .ok
  | .gcDefer .ok | .mp _ _ .ok => 8
  -- A part that fails, so that the client aborts its upload; a completion that
  -- damages the object or loses its reply; a creation that loses its reply,
  -- and an abort that fails: the upload stays.
  | .mp (.arch _) .part .fail | .mp (.arch _) .complete .torn | .mp (.arch _) .complete .lost
  | .mp (.arch _) .create .lost | .mp (.arch _) .abort .fail => 8
  | .leaseExpire | .leaseRenew _ .ok | .leaseRelease _ .ok | .leaseAcquire _ .lost | .gcAbort .fail => 2
  | .record .comp .fail | .putData .comp .torn => 8
  | .compLoad _ .ok => yes (compactable || (!c.lease && !s.ghost.lost.isEmpty))
  -- With several buckets: a source that cannot be read, so that a pass leaves
  -- its bucket behind the search position, and a Select that fails.
  | .srcGet .comp .fail => yes (manyBuckets && s.comp.n = 0)
  | .compSelect .fail | .compSelect .slow => yes (manyBuckets && decide (0 < s.comp.pos))
  | .bfLoad lo hi .ok => yes (lacksSample s lo hi || !s.ghost.lost.isEmpty)
  | .gcClaim _ .ok =>
    let keys := allKeys s
    if keys.any fun k => s.ledger k = .retired then 8
    else if c.multipart && (keys.any s.uploads && archivers.all (· = .idle)
        || keys.any fun k => s.ledger k = .deleting && s.uploads k) then 8
    else if c.multipart && archivers.any (· = .putData) then 2 else 0
  | .retire => if s.comp.phase = .selected ∧ s.comp.n = 0 then 1 else 0
  | _ => 0

/-- A step with the chance that its weight has among `xs`. -/
def pick {α : Type} (xs : List (Nat × α)) (r : Nat) : Option α :=
  let total := xs.foldl (fun n x => n + x.1) 0
  if total = 0 then none else go xs (r % total)
where
  go : List (Nat × α) → Nat → Option α
    | [], _ => none
    | (w, x) :: rest, r => if r < w then some x else go rest (r - w)

/-- One run of at most `n` steps. `guided`: with the weights of `useful`. -/
def sample (i : Instance) (guided : Bool) (n : Nat) (seed : Nat) : List Edge := Id.run do
  let mut g := mkStdGen seed
  let mut s := normalize i.cfg i.bounds init
  let mut used : Used := {}
  let mut run : Array Edge := #[]
  for _ in List.range n do
    let next := successors i s used
    let (r, g1) := stdNext g
    let (q, g2) := stdNext g1
    g := g2
    let weighted := if guided ∧ q % 8 ≠ 0 then next.map fun x => (useful i s x.1, x) else []
    match (pick weighted r).orElse fun _ => pick (next.map fun x => (1, x)) r with
    | none => break
    | some (a, u, s') =>
      run := run.push { inst := i, before := s, action := a, used := u, after := s' }
      s := s'
      used := u
  return run.toList

/-- The run that a list of actions of a search describes. -/
def runOf (i : Instance) (as : List Action) : List Edge := Id.run do
  let mut s := normalize i.cfg i.bounds init
  let mut used : Used := {}
  let mut run : Array Edge := #[]
  for a in as do
    match (successors i s used).find? (·.1 = a) with
    | none => break
    | some (a, u, s') =>
      run := run.push { inst := i, before := s, action := a, used := u, after := s' }
      s := s'
      used := u
  return run.toList

def Trace.ofRun (i : Instance) (run : List Edge) : Trace :=
  { main := i.name, windows := i.bounds.windows, batch := i.cfg.batch, target := i.cfg.target
    multipart := i.cfg.multipart, lease := i.cfg.lease
    steps := run.map fun e => stepOf e.before e.action (observe i.cfg i.bounds.windows i.bounds.archivers e.after) }

def Trace.toJson (t : Trace) (seed note : String) : Lean.Json :=
  obj <| [("spec", .str specName), ("main", .str t.main), ("source", .str "model")]
    ++ (if seed.isEmpty then [] else [("seed", .str seed)]) ++ (if note.isEmpty then [] else [("note", .str note)])
    ++ [("params", obj <| [("NUM_WINDOWS", num t.windows), ("BATCH", num t.batch), ("TARGET", num t.target)]
          ++ (if t.multipart then [("MULTIPART", num 1)] else []) ++ (if t.lease then [("LEASE", num 1)] else [])),
        ("steps", .arr (t.steps.map Step.toJson).toArray)]

/-- The actions of a run as the model takes them: the search ranks the record
times, so a claim names its time by a key. -/
def concrete (cfg : Config) (run : List Edge) : List Action := Id.run do
  let mut s := init
  let mut out : Array Action := #[]
  for e in run do
    let a := match e.action with
      | .gcClaim t o =>
        .gcClaim (if t = 0 then 0 else
          (((allKeys e.before).find? fun k => e.before.ledger k ≠ .none ∧ e.before.time k = t).map s.time).getD 0) o
      | a => a
    out := out.push a
    s := (step cfg s a).getD s
  return out.toList

end Lifecycle.Check
