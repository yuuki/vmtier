import Lifecycle.Properties

/-!
# Finite instances: bounds, decidable properties and normal forms

The finite checks are executable code, not proofs. They run the same `step`
as the theorems. A bound limits which steps a check takes; the model itself
has none.
-/

namespace Lifecycle.Check

/-- The bounds of a finite instance. -/
structure Bounds where
  archivers : List Nat := [1]
  windows : Nat
  attempts : Nat
  claims : Nat := 0
  faults : Nat := 0
  crashes : Nat := 0
  tokens : Nat := 0
  late : Nat := 0
  deriving Repr, Inhabited

/-- What the bounds count. -/
structure Used where
  claims : Nat := 0
  faults : Nat := 0
  crashes : Nat := 0
  deriving Repr, Inhabited, DecidableEq

structure Instance where
  name : String
  cfg : Config
  bounds : Bounds
  deriving Inhabited

def Action.outcome : Action → Outcome
  | .archLoad _ o | .record _ o | .putData _ o | .putIndex _ o | .mp _ _ o | .getData _ o | .getIndex _ o
  | .publish _ o | .gcClaim _ o | .gcAbort o | .gcDelete o | .gcForget o | .gcDefer o | .compLoad _ o
  | .compSelect o | .srcGet _ o | .compCommit o | .bfLoad _ _ o | .bfSelect o | .bfCommit o
  | .leaseAcquire _ o | .leaseRenew _ o | .leaseRelease _ o => o
  | _ => .ok

def Used.add (u : Used) (a : Action) : Used :=
  { claims := u.claims + (match a with | .gcClaim .. => 1 | _ => 0)
    faults := u.faults + (if Action.outcome a = .ok then 0 else 1)
    crashes := u.crashes + (match a with | .crash _ | .gcCrash => 1 | _ => 0) }

/-- The bounds admit the step. An archiver starts no attempt when all windows
are published or all attempts are taken. -/
def Bounds.allow (b : Bounds) (u : Used) (s : State) (a : Action) (s' : State) : Bool :=
  decide (u.claims ≤ b.claims ∧ u.faults ≤ b.faults ∧ u.crashes ≤ b.crashes ∧ s'.attempts ≤ b.attempts
    ∧ s'.lease.token ≤ b.tokens ∧ s'.late.length ≤ b.late)
  && (match a with
    | .archLoad .. => decide (s.coverage < b.windows ∧ s.attempts < b.attempts)
    | _ => true)

/-! ## The properties, decided on the keys that exist -/

instance (s : State) : Decidable (PublishedObjectsDurable s) := inferInstanceAs (Decidable (∀ _ ∈ _, _))
instance (s : State) : Decidable (PublishedKeysUnrecorded s) := inferInstanceAs (Decidable (∀ _ ∈ _, _))
instance (s : State) : Decidable (CollectorSparesPublished s) := inferInstanceAs (Decidable (∀ _ ∈ _, _))
instance (s : State) (k : Nat) : Decidable (AccountedAt s k) := inferInstanceAs (Decidable (_ → _))
instance (s : State) (k : Nat) : Decidable (UploadAccountedAt s k) := inferInstanceAs (Decidable (_ → _))
instance (s : State) (k : Nat) : Decidable (NothingLeftAt s k) := inferInstanceAs (Decidable (_ → _ → _))
instance (s : State) (i : Nat) : Decidable (CoveredOnceAt s i) := inferInstanceAs (Decidable (_ = _))
instance (s : State) : Decidable (GenerationCounts s) := inferInstanceAs (Decidable (_ = _))
instance (s : State) : Decidable (TokensUnique s) := inferInstanceAs (Decidable (∀ _ ∈ _, _))
instance (cfg : Config) (s s' : State) : Decidable (WindowsAppendOnly cfg s s') := inferInstanceAs (Decidable (_ ∧ _))
instance (s s' : State) : Decidable (ReferencedObjectsImmutable s s') := inferInstanceAs (Decidable (∀ _ ∈ _, _))
instance (s s' : State) : Decidable (ReplacementsKeepSamples s s') := inferInstanceAs (Decidable (∀ _ ∈ _, _))

/-- A step that a check looks at, with what the bounds had counted after it. -/
structure Edge where
  inst : Instance
  before : State
  action : Action
  used : Used
  after : State

/-- `CoverageContiguous` on the base windows of the instance. -/
def coverageHolds (e : Edge) : Bool :=
  let s := e.after
  decide (s.start ≤ s.coverage ∧ s.coverage ≤ e.inst.bounds.windows
    ∧ ∀ w ∈ s.windows, w.lo < w.hi ∧ s.start ≤ w.lo ∧ w.hi ≤ s.coverage)
  && (List.range e.inst.bounds.windows).all fun i => decide (CoveredOnceAt s i)

def leaseExclusiveHolds (s : State) (a : Action) (s' : State) : Bool :=
  (!s.lease.live || decide (s'.lease = s.lease)
    || (decide (a = .leaseExpire) && decide (s'.lease = { s.lease with live := false }))
    || ((match a with | .leaseRelease p _ => decide (p = s.lease.owner) | _ => false)
      && decide (s'.lease = { s.lease with owner := 0, live := false })))
  && (s.lease.live || !s'.lease.live || decide (s.lease.token < s'.lease.token))

/-- Every property by its name. Each is evaluated on the state after a step
and on the step. -/
def properties : List (String × (Edge → Bool)) :=
  let keys (e : Edge) := (List.range (2 * e.inst.bounds.attempts)).map (· + 1)
  let commit (e : Edge) := commitOf e.before e.action e.after
  [ ("PublishedObjectsDurable", fun e => decide (PublishedObjectsDurable e.after)),
    ("PublishedKeysUnrecorded", fun e => decide (PublishedKeysUnrecorded e.after)),
    ("CollectorSparesPublished", fun e => decide (CollectorSparesPublished e.after)),
    ("CoverageContiguous", coverageHolds),
    ("GenerationCounts", fun e => decide (GenerationCounts e.after)),
    ("StoredObjectsAccounted", fun e => (keys e).all fun k => decide (AccountedAt e.after k)),
    ("WindowsAppendOnly", fun e => decide (WindowsAppendOnly e.inst.cfg e.before e.after)),
    ("ReferencedObjectsImmutable", fun e => decide (ReferencedObjectsImmutable e.before e.after)),
    ("ReplacementsKeepSamples", fun e => decide (ReplacementsKeepSamples e.before e.after)),
    ("MultipartUploadsAccounted", fun e => (keys e).all fun k => decide (UploadAccountedAt e.after k)),
    ("CollectedUploadsLeaveNothing", fun e =>
      !e.inst.cfg.multipart || (keys e).all fun k => decide (NothingLeftAt e.after k)),
    ("MonotoneFencing", fun e => !e.inst.cfg.lease || match commit e with
      | some c => decide (e.before.ghost.maxToken ≤ c.2)
      | none => true),
    ("TokensUnique", fun e => decide (TokensUnique e.after)),
    ("CommitsUnderLease", fun e => !e.inst.cfg.lease || match commit e with
      | some c => decide (e.before.lease = { owner := c.1, token := c.2, live := true })
      | none => true),
    ("LeaseExclusive", fun e => leaseExclusiveHolds e.before e.action e.after) ]

/-- What holds also without the lease check. -/
def catalogConsistent : List String :=
  ["PublishedObjectsDurable", "PublishedKeysUnrecorded", "CoverageContiguous", "GenerationCounts",
   "StoredObjectsAccounted", "WindowsAppendOnly", "ReferencedObjectsImmutable"]

/-- The properties that a name of the manifest stands for. -/
def propertiesNamed (name : String) : List (String × (Edge → Bool)) :=
  if name = "Safety" then properties
  else if name = "CatalogConsistent" then properties.filter (catalogConsistent.contains ·.1)
  else properties.filter (·.1 = name)

/-- The name of the first property that the step breaks. -/
def firstBroken (ps : List (String × (Edge → Bool))) (e : Edge) : Option String :=
  (ps.find? fun p => !p.2 e).map (·.1)

/-! ## Normal form

Two states that differ only in record times with the same order, in the order
of a list that stands for a set, or in a search position that makes no
difference have the same future. The checks keep one of them. -/

def natLe (a b : Nat) : Bool := decide (a ≤ b)
def sortNat (xs : List Nat) : List Nat := sortBy natLe xs
def dedup (xs : List Nat) : List Nat := (sortNat xs).eraseDups

def normWindow (w : Window) : Window := { w with fill := dedup w.fill }
def normWindows (ws : List Window) : List Window :=
  sortBy (fun v w => decide (v.lo < w.lo ∨ (v.lo = w.lo ∧ v.att ≤ w.att))) (ws.map normWindow)

/-- A search position that differs from the start of the order, in an
instance of `windows` base windows. -/
def position (cfg : Config) (windows : Nat) (s : State) (p : Nat) : Nat :=
  if p ≤ s.start ∨ bucketEnd cfg windows ≤ p then 0 else p

@[noinline] def lookup {α : Type} [Inhabited α] (a : Array α) (i : Nat) : α := a.getD i default

/-- The first `n` values of `f`. `normalize` binds each array before it builds
the state, so that a lookup does not compute the array again. -/
@[noinline] def values {α : Type} (n : Nat) (f : Nat → α) : Array α := Array.ofFn (n := n) fun i => f i

def normRep (x : Rep) : Rep := { x with src := normWindows x.src, adds := dedup x.adds }

def normalize (cfg : Config) (b : Bounds) (s : State) : State :=
  let n := 2 * b.attempts + 1
  let procs := b.archivers.foldl max 0 + 1
  let times := ((List.range n).filter fun k => s.ledger k ≠ .none).foldl
    (fun acc k => let t := s.time k; if acc.contains t then acc else insertBy natLe t acc) []
  let rank (k : Nat) := if s.ledger k = .none then 0 else times.idxOf (s.time k) + 1
  let ups := values procs fun a => s.up (.arch a)
  let compUp := s.up .comp
  let bfUp := s.up .bf
  let objects := values n s.objects
  let ledger := values n s.ledger
  let time := values n rank
  let arch := values procs s.arch
  let resume := values procs fun a => position cfg b.windows s (s.resume a)
  let mpu := values n s.mpu
  let uploads := values n s.uploads
  let held := values procs s.held
  let draining := values procs s.draining
  let forgotten := values n s.ghost.forgotten
  let strays := values n s.ghost.strays
  let reclaimed := values n s.ghost.reclaimed
  { s with
    windows := normWindows s.windows
    objects := lookup objects
    ledger := lookup ledger
    time := lookup time
    seq := times.length
    up := fun | .arch a => lookup ups a | .comp => compUp | .bf => bfUp
    arch := lookup arch
    comp := normRep s.comp
    bf := normRep s.bf
    gc := { s.gc with
      deleted := dedup s.gc.deleted, failed := dedup s.gc.failed, uploads := dedup s.gc.uploads
      aborted := dedup s.gc.aborted, retired := dedup s.gc.retired }
    resume := lookup resume
    late := dedup s.late
    mpu := lookup mpu
    uploads := lookup uploads
    held := lookup held
    draining := lookup draining
    ghost := { s.ghost with
      forgotten := lookup forgotten, strays := lookup strays, reclaimed := lookup reclaimed
      lost := dedup s.ghost.lost
      granted := (sortBy (fun g h => decide (g.1 < h.1 ∨ (g.1 = h.1 ∧ g.2 ≤ h.2))) s.ghost.granted).eraseDups } }

/-! ## The steps to try -/

def outcomes : List Outcome := [.ok, .fail, .lost, .torn, .tornErr]

/-- The times that a claim can tell apart. -/
def thresholds (s : State) : List Nat :=
  ((allKeys s).filter fun k => s.ledger k = .pending ∨ s.ledger k = .retired).foldl
    (fun acc k => let t := s.time k; if acc.contains t then acc else t :: acc) [0]

/-- The actions of an instance that can be possible in a state. `step`
decides; an action that is left out here would be one that no check takes, so
the comparison with the state numbers of the earlier model matters
(`docs/lean-verification.md`). -/
def actions (i : Instance) (s : State) : List Action :=
  let c := i.cfg
  let procs := i.bounds.archivers.map Proc.arch ++ (if c.compact then [.comp] else []) ++ (if c.backfill then [.bf] else [])
  let perOutcome (o : Outcome) : List Action :=
    (i.bounds.archivers.flatMap fun a =>
      [.archLoad a o, .publish a o] ++ (if c.lease then [.leaseAcquire a o, .leaseRenew a o, .leaseRelease a o] else []))
    ++ (procs.flatMap fun p =>
      match (s.up p).stage with
      | .idle => []
      | .loaded => [.record p o]
      | .recorded => [.putData p o]
      | .putData => if c.multipart then
          [.mp p .create o, .mp p .record o, .mp p .part o, .mp p .complete o, .mp p .abort o] else [.putIndex p o]
      | .putIndex => [.getData p o]
      | .gotData => [.getIndex p o]
      | .gotIndex => [])
    ++ ((thresholds s).map fun t => .gcClaim t o)
    ++ [.gcAbort o, .gcDelete o, .gcForget o, .gcDefer o]
    ++ (if c.compact then
        ((if c.lease then i.bounds.archivers else [0]).map fun a => .compLoad a o)
          ++ [.compSelect o, .srcGet .comp o, .compCommit o] else [])
    ++ (if c.backfill then
        ((s.windows.map fun w => (w.lo, w.hi)).eraseDups.map fun w => .bfLoad w.1 w.2 o)
          ++ [.bfSelect o, .srcGet .bf o, .bfCommit o] else [])
  outcomes.flatMap perOutcome
    ++ procs.map .crash ++ [.gcCrash, .retire, .leaseExpire]
    ++ (if c.compact then [.compSelect .slow] else [])
    ++ (if c.backfill then (List.range i.bounds.windows).map .lateWrite else [])

/-- A late sample for a window under an attempt of an archiver ends the
attempt without a call that the model has (`lateWrite`). -/
def admitted (i : Instance) (s : State) : Action → Bool
  | .lateWrite w => i.bounds.archivers.all fun a => decide ((s.up (.arch a)).stage = .idle ∨ (s.arch a).idx ≠ w)
  | _ => true

/-- The steps of the instance from a state. -/
def successors (i : Instance) (s : State) (u : Used) : List (Action × Used × State) :=
  (actions i s).filterMap fun a =>
    match step i.cfg s a with
    | none => none
    | some s' =>
      let u' := u.add a
      if i.bounds.allow u' s a s' && admitted i s a then some (a, u', normalize i.cfg i.bounds s') else none

end Lifecycle.Check
