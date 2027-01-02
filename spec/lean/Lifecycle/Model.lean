/-!
# The life of an archive object: the executable model

An object is recorded in the ledger, uploaded, read back, published,
retired, claimed, deleted and forgotten, while calls fail, replies get lost,
uploads get damaged, processes stop and the collector runs at any time.

`step cfg s a` is the whole model: a partial function that gives the state
after the action `a`, or `none` when `a` is not possible in `s`. The proofs
(`Lifecycle/Proofs`), the finite checks and the replay of recorded runs of
the Go code (`Lifecycle/Check`) all use this one function. This file states
no property and imports no proof.

One action is one call of the Go code on the catalog, on the object store or
on the lease. The names in parentheses are the ones in the recorded traces.

| Action | Code |
|---|---|
| `archLoad` | `Archiver.RunPass`: `Repository.Status` |
| `record p` (`archRecord`, `compRecord`, `bfRecord`) | `uploadPack`: `RecordPendingObjects` |
| `putData p`, `putIndex p` | `uploadPack`: the two PUTs |
| `mp p call` (`archMpCreate`, …) | `S3.putMultipart`, in place of `putIndex` |
| `getData p`, `getIndex p` | `uploadPackReadBack`: read back and comparison |
| `publish a` (`archPublish`) | `Repository.PublishWindow`, one transaction |
| `compLoad`, `compSelect`, `srcGet .comp` (`compGet`), `compCommit` | `Compactor.RunPass` |
| `bfLoad`, `bfSelect`, `srcGet .bf` (`bfGet`), `bfCommit` | `Backfiller.Run` |
| `crash p`, `gcCrash` | the process stops |
| `retire` | `Repository.RetireWindows` of the oldest window |
| `gcClaim`, `gcAbort`, `gcDelete`, `gcForget`, `gcDefer` | `Collector.RunPass` |
| `leaseAcquire`, `leaseRenew`, `leaseRelease` | `Postgres.AcquireLease`, … |
| `leaseExpire`, `lateWrite` | the environment; no call of vmtier |

The model has no bound: any number of windows, attempts, keys, processes,
faults, crashes and claims. A finite check adds its bounds outside
(`Lifecycle/Check/Instance.lean`). What the model leaves out is listed in
`docs/lean-verification.md`.
-/

namespace Lifecycle

/-! ## Values -/

/-- How a call ends. -/
inductive Outcome
  /-- It took effect and returned success. -/
  | ok
  /-- It had no effect and returned an error. -/
  | fail
  /-- It took effect and returned an error: a lost reply. -/
  | lost
  /-- A PUT stored wrong bytes and returned success. -/
  | torn
  /-- A PUT stored wrong bytes and returned an error (`partial` in the traces). -/
  | tornErr
  /-- `compSelect` only: an error after `Compactor.SpanTimeout` had passed. -/
  | slow
  deriving DecidableEq, Repr, Inhabited

/-- The outcomes of a call that changes something. -/
def Outcome.isWrite : Outcome → Bool
  | .ok | .fail | .lost => true
  | _ => false

/-- The outcomes of a call that only reads. -/
def Outcome.isRead : Outcome → Bool
  | .ok | .fail => true
  | _ => false

/-- The outcomes of a PUT. -/
def Outcome.isPut : Outcome → Bool
  | .slow => false
  | _ => true

/-- A PUT that returned success, whatever it stored. -/
def Outcome.acked : Outcome → Bool
  | .ok | .torn => true
  | _ => false

inductive Obj | absent | good | bad
  deriving DecidableEq, Repr, Inhabited

/-- The ledger record of a key (`pending_objects`). -/
inductive Rec | none | pending | retired | deleting
  deriving DecidableEq, Repr, Inhabited

/-- Where a process is in `uploadPackReadBack`: after which call. -/
inductive Stage | idle | loaded | recorded | putData | putIndex | gotData | gotIndex
  deriving DecidableEq, Repr, Inhabited

/-- The multipart upload of the index, as its process knows it. `failed`: a
request failed and the client's own abort is next. -/
inductive Mp | none | created | recorded | part1 | parts | failed
  deriving DecidableEq, Repr, Inhabited

/-- The requests of a multipart upload, in their order. -/
inductive MpCall | create | record | part | complete | abort
  deriving DecidableEq, Repr, Inhabited

/-- A process that uploads packs. -/
inductive Proc | arch (a : Nat) | comp | bf
  deriving DecidableEq, Repr, Inhabited

/-- The upload of one pack. Attempt `att` has the index key `2 * att - 1`
and the payload key `2 * att`. -/
structure Upload where
  stage : Stage := .idle
  att : Nat := 0
  mp : Mp := .none
  deriving DecidableEq, Repr, Inhabited

/-- A published window or compacted span of the base windows `[lo, hi)`. Its
objects are the ones of attempt `att`, which also stands for its digest.
`fill`: the base windows whose late sample it holds. -/
structure Window where
  lo : Nat
  hi : Nat
  att : Nat
  fill : List Nat
  deriving DecidableEq, Repr, Inhabited

/-- What an archiver's pass read from the catalog. -/
structure Job where
  idx : Nat := 0
  gen : Nat := 0
  tok : Nat := 0
  deriving DecidableEq, Repr, Inhabited

/-- Where a compactor or a backfiller is before its upload starts. -/
inductive Phase | idle | loaded | selected | staging
  deriving DecidableEq, Repr, Inhabited

/-- A pass of the compactor or a run of the backfiller. `cov`, `st`: the
coverage that the compactor read. `[lo, hi)`: the span to replace. `src`: the
stored windows that it selected. `n`: the source objects read so far. `adds`:
the late samples that a backfill adds. `who`, `tok`: the archiver whose lease
the pass runs under, and its token. `pos`, `wraps`, `onward`: the search
position (`Compactor.resume`): where the first Select starts, whether the
next Select is the second one, and the position after the pass. -/
structure Rep where
  phase : Phase := .idle
  cov : Nat := 0
  st : Nat := 0
  lo : Nat := 0
  hi : Nat := 0
  src : List Window := []
  n : Nat := 0
  adds : List Nat := []
  who : Nat := 0
  tok : Nat := 0
  pos : Nat := 0
  wraps : Bool := false
  onward : Nat := 0
  deriving DecidableEq, Repr, Inhabited

inductive GcPhase | idle | deleting | forget | defer
  deriving DecidableEq, Repr, Inhabited

/-- A pass of the collector. `todo`: the claimed keys that are left, in the
order of the claim. `uploads`: the claimed keys for which the claim returned
an upload ID. `aborted`: the keys whose first of two calls succeeded.
`order`, `retired`: all claimed keys in their order, and those that were
retired; no step reads them. -/
structure Gc where
  phase : GcPhase := .idle
  todo : List Nat := []
  deleted : List Nat := []
  failed : List Nat := []
  uploads : List Nat := []
  aborted : List Nat := []
  order : List Nat := []
  retired : List Nat := []
  deriving DecidableEq, Repr, Inhabited

/-- The lease row: its owner (0: none), the last token handed out, and
whether the database's clock is before its expiry. -/
structure Lease where
  owner : Nat := 0
  token : Nat := 0
  live : Bool := false
  deriving DecidableEq, Repr, Inhabited

/-- Values that no step reads for its decision. Properties and witnesses
speak about them. -/
structure Ghost where
  /-- Keys that the collector forgot. -/
  forgotten : Nat → Bool := fun _ => false
  /-- Keys whose upload landed after the collector had claimed them. -/
  strays : Nat → Bool := fun _ => false
  /-- Keys whose upload held parts when the collector aborted it. -/
  reclaimed : Nat → Bool := fun _ => false
  /-- The replacements committed. -/
  replacements : Nat := 0
  /-- Attempts whose replacement committed and lost its reply. -/
  lost : List Nat := []
  /-- Every (token, owner) that an acquisition handed out. -/
  granted : List (Nat × Nat) := []
  /-- The newest and the oldest token of a commit (0 before the first). -/
  maxToken : Nat := 0
  minToken : Nat := 0
  /-- Commits that only the lease check refused, and whether one of them came
  after a commit with a newer token. -/
  fenced : Nat := 0
  fencedStale : Bool := false
  deriving Inhabited

structure State where
  generation : Nat := 0
  /-- The base windows published, retired ones included. -/
  coverage : Nat := 0
  /-- The base windows retired. -/
  start : Nat := 0
  windows : List Window := []
  objects : Nat → Obj := fun _ => .absent
  ledger : Nat → Rec := fun _ => .none
  /-- The time of each ledger record, and the last time given. -/
  time : Nat → Nat := fun _ => 0
  seq : Nat := 0
  attempts : Nat := 0
  up : Proc → Upload := fun _ => {}
  arch : Nat → Job := fun _ => {}
  comp : Rep := {}
  bf : Rep := {}
  gc : Gc := {}
  /-- The search position of each process's compactor (process 0: without the
  lease). -/
  resume : Nat → Nat := fun _ => 0
  /-- The base windows for which the source holds a late sample. -/
  late : List Nat := []
  /-- The parts of the open multipart upload of each key. -/
  mpu : Nat → Option Nat := fun _ => none
  /-- The keys whose ledger record holds an upload ID. -/
  uploads : Nat → Bool := fun _ => false
  lease : Lease := {}
  /-- The token that each archiver process holds, 0 without one. -/
  held : Nat → Nat := fun _ => 0
  /-- The processes whose renewal failed: they start no pass, and release. -/
  draining : Nat → Bool := fun _ => false
  ghost : Ghost := {}
  deriving Inhabited

/-- The parts of vmtier that run, and the mechanisms of the code. Every
mechanism is true in the implementation; a variant that sets one to false
must break a property (`Lifecycle/Counterexamples.lean`). -/
structure Config where
  /-- `Compactor.TargetWindow` in base windows. -/
  target : Nat := 2
  /-- `Collector.Batch`: the keys of one claim. -/
  batch : Nat := 4
  compact : Bool := false
  backfill : Bool := false
  retain : Bool := false
  /-- The index of every pack is a multipart upload. -/
  multipart : Bool := false
  /-- The PostgreSQL catalog with its archiver lease. -/
  lease : Bool := false
  /-- Every attempt has new keys. Otherwise they follow from the window. -/
  freshKeys : Bool := true
  /-- `RecordPendingObjects` refuses a recorded or published key. -/
  recordRefusesKnown : Bool := true
  /-- `RetireWindows` leaves the objects to the collector. -/
  retireKeepsObjects : Bool := true
  recordBeforePut : Bool := true
  readBack : Bool := true
  /-- A publication or a replacement requires pending records. -/
  requirePending : Bool := true
  consumePending : Bool := true
  checkGeneration : Bool := true
  claimMarks : Bool := true
  claimRefusesPublished : Bool := true
  forgetOnlyDeleted : Bool := true
  retireRecords : Bool := true
  /-- `CompactWindows` compares the digests of the stored windows. -/
  checkDigests : Bool := true
  /-- `BackfillWindow` requires the stored window that the run read. -/
  backfillMatches : Bool := true
  replaceConsumes : Bool := true
  replaceRecords : Bool := true
  countReplacements : Bool := true
  backfillKeepsStored : Bool := true
  recordUpload : Bool := true
  uploadNeedsPending : Bool := true
  gcAborts : Bool := true
  abortBeforeDelete : Bool := true
  fencePublication : Bool := true
  fenceReplacement : Bool := true
  freshTokens : Bool := true
  acquireRefusesHeld : Bool := true
  deriving DecidableEq, Repr, Inhabited

inductive Action
  | archLoad (a : Nat) (o : Outcome)
  | record (p : Proc) (o : Outcome)
  | putData (p : Proc) (o : Outcome)
  | putIndex (p : Proc) (o : Outcome)
  | mp (p : Proc) (call : MpCall) (o : Outcome)
  | getData (p : Proc) (o : Outcome)
  | getIndex (p : Proc) (o : Outcome)
  | publish (a : Nat) (o : Outcome)
  | crash (p : Proc)
  | retire
  | gcClaim (upto : Nat) (o : Outcome)
  | gcAbort (o : Outcome)
  | gcDelete (o : Outcome)
  | gcForget (o : Outcome)
  | gcDefer (o : Outcome)
  | gcCrash
  | compLoad (a : Nat) (o : Outcome)
  | compSelect (o : Outcome)
  | srcGet (p : Proc) (o : Outcome)
  | compCommit (o : Outcome)
  | lateWrite (i : Nat)
  | bfLoad (lo hi : Nat) (o : Outcome)
  | bfSelect (o : Outcome)
  | bfCommit (o : Outcome)
  | leaseAcquire (a : Nat) (o : Outcome)
  | leaseExpire
  | leaseRenew (a : Nat) (o : Outcome)
  | leaseRelease (a : Nat) (o : Outcome)
  deriving DecidableEq, Repr, Inhabited

/-! ## Helpers -/

/-- `f` with the value `v` at `i`. -/
def upd {α β : Type} [DecidableEq α] (f : α → β) (i : α) (v : β) : α → β :=
  fun j => if j = i then v else f j

/-- `f` with the value `v` at every element of `is`. -/
def updAll {β : Type} (f : Nat → β) (is : List Nat) (v : β) : Nat → β :=
  fun j => if j ∈ is then v else f j

def idxKey (att : Nat) : Nat := 2 * att - 1
def dataKey (att : Nat) : Nat := 2 * att
def keysOf (att : Nat) : List Nat := [idxKey att, dataKey att]

/-- The keys that published windows reference. -/
def publishedKeys (s : State) : List Nat := s.windows.flatMap fun w => keysOf w.att

/-- A window holds base window `i`. -/
def Window.covers (w : Window) (i : Nat) : Bool := decide (w.lo ≤ i ∧ i < w.hi)

/-- Two lists hold the same elements. -/
def sameSet {α : Type} [DecidableEq α] (xs ys : List α) : Bool :=
  xs.all (· ∈ ys) && ys.all (· ∈ xs)

def insertBy {α : Type} (le : α → α → Bool) (x : α) : List α → List α
  | [] => [x]
  | y :: ys => if le x y then x :: y :: ys else y :: insertBy le x ys

/-- Insertion sort: structural, so that the kernel can evaluate it. -/
def sortBy {α : Type} (le : α → α → Bool) : List α → List α
  | [] => []
  | x :: xs => insertBy le x (sortBy le xs)

def minLo (ws : List Window) : Nat :=
  match ws with
  | [] => 0
  | w :: ws => ws.foldl (fun m v => min m v.lo) w.lo

def maxHi (ws : List Window) : Nat := ws.foldl (fun m w => max m w.hi) 0

/-- Writes a ledger record for the keys `ks`. The upload ID is a column of
the record: a claim keeps it, every other change drops it. -/
def setLedger (s : State) (ks : List Nat) (r : Rec) : State :=
  { s with
    ledger := updAll s.ledger ks r
    uploads := if r = .deleting then s.uploads else updAll s.uploads ks false }

/-- Gives the records of `ks` the next time. -/
def stamp (s : State) (ks : List Nat) : State :=
  { s with seq := s.seq + 1, time := updAll s.time ks (s.seq + 1) }

/-- The pass of `p` ends. A compactor that ends here has tried its candidate,
so its search position moves (`RunPass`: `setResume`). -/
def endPass (s : State) (p : Proc) : State :=
  let s := { s with up := upd s.up p {} }
  match p with
  | .arch a => { s with arch := upd s.arch a {} }
  | .comp => { s with comp := {}, resume := upd s.resume s.comp.who s.comp.onward }
  | .bf => { s with bf := {} }

def setUp (s : State) (p : Proc) (u : Upload) : State := { s with up := upd s.up p u }

/-! ## The upload of a pack (`uploadPackReadBack`) -/

/-- `RecordPendingObjects` refuses the keys of an attempt. -/
def recordRefused (cfg : Config) (s : State) (att : Nat) : Bool :=
  cfg.recordRefusesKnown &&
    (keysOf att).any fun k => decide (s.ledger k ≠ .none) || decide (k ∈ publishedKeys s)

/-- Records both keys of an attempt, in one transaction. -/
def recordKeys (s : State) (att : Nat) : State :=
  stamp (setLedger s (keysOf att) .pending) (keysOf att)

def record (cfg : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  let x := s.up p
  let refused := recordRefused cfg s x.att
  if x.stage = .loaded ∧ o.isWrite ∧ (o = .lost → refused = false) then
    let s' := if o ≠ .fail ∧ cfg.recordBeforePut ∧ refused = false then recordKeys s x.att else s
    some (if o = .ok ∧ refused = false then setUp s' p { x with stage := .recorded } else endPass s' p)
  else none

/-- The state after a PUT reached the store. An upload that lands after its
key was claimed is a stray. -/
def afterPut (s : State) (k : Nat) (o : Outcome) : State :=
  if o = .fail then s
  else
    { s with
      objects := upd s.objects k (if o = .ok ∨ o = .lost then .good else .bad)
      ghost := { s.ghost with
        strays := if s.ledger k = .deleting ∨ s.ghost.forgotten k then upd s.ghost.strays k true
                  else s.ghost.strays } }

def putData (_ : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  let x := s.up p
  if x.stage = .recorded ∧ o.isPut then
    let s' := afterPut s (dataKey x.att) o
    some (if o.acked then setUp s' p { x with stage := .putData } else endPass s' p)
  else none

def putIndex (cfg : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  let x := s.up p
  if cfg.multipart = false ∧ x.stage = .putData ∧ o.isPut then
    let s' := afterPut s (idxKey x.att) o
    -- The variant records the keys only after both uploads returned.
    let s' := if o.acked ∧ cfg.recordBeforePut = false then recordKeys s' x.att else s'
    some (if o.acked then setUp s' p { x with stage := .putIndex } else endPass s' p)
  else none

def setMpu (s : State) (k : Nat) (n : Option Nat) : State := { s with mpu := upd s.mpu k n }

/-- `CreateMultipartUpload`. Without a reply the client has no upload ID, so
no abort follows. -/
def mpCreate (cfg : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  let x := s.up p
  if x.mp = .none ∧ o.isWrite then
    let s' := if o = .fail then s else setMpu s (idxKey x.att) (some 0)
    some (if o = .ok then setUp s' p { x with mp := if cfg.recordUpload then .created else .recorded }
          else endPass s' p)
  else none

/-- `RecordMultipartUpload`: the record must be pending and hold no ID. -/
def mpRecord (cfg : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  let x := s.up p
  let k := idxKey x.att
  let takes := (if cfg.uploadNeedsPending then decide (s.ledger k = .pending) else decide (s.ledger k ≠ .none))
    && !s.uploads k
  if x.mp = .created ∧ o.isWrite ∧ (o = .lost → takes) then
    let s' := if o ≠ .fail ∧ takes then { s with uploads := upd s.uploads k true } else s
    some (setUp s' p { x with mp := if o = .ok ∧ takes then .recorded else .failed })
  else none

/-- `UploadPart`, twice. It fails when the upload is gone (`NoSuchUpload`). -/
def mpPart (_ : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  let x := s.up p
  let k := idxKey x.att
  if (x.mp = .recorded ∨ x.mp = .part1) ∧ o.isWrite ∧ (o = .lost → s.mpu k ≠ none) then
    let s' := if o = .fail then s else setMpu s k ((s.mpu k).map (· + 1))
    let next := if x.mp = .recorded then Mp.part1 else .parts
    some (setUp s' p { x with mp := if o = .ok ∧ s.mpu k ≠ none then next else .failed })
  else none

/-- `CompleteMultipartUpload`: the object exists and the upload is gone. -/
def mpComplete (_ : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  let x := s.up p
  let k := idxKey x.att
  if x.mp = .parts ∧ (o.isWrite ∨ o = .torn) ∧ (o = .lost ∨ o = .torn → s.mpu k = some 2) then
    if o ≠ .fail ∧ s.mpu k = some 2 then
      let s' := setMpu (afterPut s k o) k none
      some (setUp s' p (if o.acked then { x with stage := .putIndex, mp := .none } else { x with mp := .failed }))
    else some (setUp s p { x with mp := .failed })
  else none

/-- The client's `AbortMultipartUpload` after an error. The pass ends
whatever it returns. -/
def mpAbort (_ : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  let x := s.up p
  let k := idxKey x.att
  if x.mp = .failed ∧ o.isWrite ∧ (o = .lost → s.mpu k ≠ none) then
    some (endPass (if o = .fail then s else setMpu s k none) p)
  else none

def mp (cfg : Config) (s : State) (p : Proc) (call : MpCall) (o : Outcome) : Option State :=
  if cfg.multipart ∧ (s.up p).stage = .putData then
    match call with
    | .create => mpCreate cfg s p o
    | .record => mpRecord cfg s p o
    | .part => mpPart cfg s p o
    | .complete => mpComplete cfg s p o
    | .abort => mpAbort cfg s p o
  else none

/-- One read back: the pass goes on only when the object holds the uploaded
bytes. -/
def readBack (cfg : Config) (s : State) (p : Proc) (o : Outcome)
    (before : Stage) (k : Nat) (after : Stage) : Option State :=
  let x := s.up p
  if x.stage = before ∧ o.isRead then
    some (if o = .ok ∧ (s.objects k = .good ∨ cfg.readBack = false) then setUp s p { x with stage := after }
          else endPass s p)
  else none

def getData (cfg : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  readBack cfg s p o .putIndex (dataKey (s.up p).att) .gotData

def getIndex (cfg : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  readBack cfg s p o .gotData (idxKey (s.up p).att) .gotIndex

/-- A transaction that publishes an attempt requires its ledger records. -/
def keysReady (cfg : Config) (s : State) (att : Nat) : Bool :=
  (keysOf att).all fun k =>
    if cfg.requirePending then decide (s.ledger k = .pending) else decide (s.ledger k ≠ .none)

/-! ## The lease (`internal/catalog/postgres_lease.go`) -/

def leaseValid (s : State) (a tok : Nat) : Bool :=
  s.lease.live && decide (s.lease.owner = a) && decide (s.lease.token = tok)

/-- The lease check inside a commit. -/
def fenceOk (cfg : Config) (fence : Bool) (s : State) (a tok : Nat) : Bool :=
  !cfg.lease || !fence || leaseValid s a tok

/-- Notes the token of a commit. -/
def noteCommit (cfg : Config) (s : State) (tok : Nat) : State :=
  if cfg.lease then
    { s with ghost := { s.ghost with
        maxToken := max s.ghost.maxToken tok
        minToken := if s.ghost.minToken = 0 then tok else min s.ghost.minToken tok } }
  else s

/-- Notes a commit that only the lease check refused. -/
def noteRefused (s : State) (tok : Nat) : State :=
  { s with ghost := { s.ghost with
      fenced := s.ghost.fenced + 1
      fencedStale := s.ghost.fencedStale || decide (tok < s.ghost.maxToken) } }

/-- No pass of process `a` is in flight: `runArchiveLeadership` waits for its
work to drain before it acquires or releases. -/
def drained (s : State) (a : Nat) : Bool :=
  decide ((s.up (.arch a)).stage = .idle) && (decide (s.comp.phase = .idle) || decide (s.comp.who ≠ a))

/-- `AcquireLease`: an unowned or expired lease gets the next token; the same
owner gets its live lease again; the live lease of another owner refuses. -/
def leaseAcquire (cfg : Config) (s : State) (a : Nat) (o : Outcome) : Option State :=
  let refused := cfg.acquireRefusesHeld && s.lease.live && decide (s.lease.owner ≠ a)
  let same := s.lease.live && decide (s.lease.owner = a)
  if cfg.lease ∧ a ≠ 0 ∧ s.held a = 0 ∧ drained s a ∧ o.isWrite ∧ (o = .lost → refused = false) then
    if o ≠ .fail ∧ refused = false then
      let row := if same then s.lease
        else { owner := a, token := if cfg.freshTokens ∨ s.lease.token = 0 then s.lease.token + 1 else s.lease.token, live := true }
      some { s with
        lease := row
        held := if o = .ok then upd s.held a row.token else s.held
        ghost := { s.ghost with granted := (row.token, a) :: s.ghost.granted } }
    else some s
  else none

/-- The database's clock passes the expiry. Nothing tells the holder. -/
def leaseExpire (cfg : Config) (s : State) : Option State :=
  if cfg.lease ∧ s.lease.live then some { s with lease := { s.lease with live := false } } else none

/-- `RenewLease`. The model has no expiry time, so a renewal decides only
whether the process goes on or drains. -/
def leaseRenew (cfg : Config) (s : State) (a : Nat) (o : Outcome) : Option State :=
  let valid := leaseValid s a (s.held a)
  if cfg.lease ∧ s.held a ≠ 0 ∧ s.draining a = false ∧ o.isWrite ∧ (o = .lost → valid) then
    some (if o = .ok ∧ valid then s else { s with draining := upd s.draining a true })
  else none

/-- `ReleaseLease` changes the row only when it still has this token. The
process holds no token afterwards, whatever the call returns. -/
def leaseRelease (cfg : Config) (s : State) (a : Nat) (o : Outcome) : Option State :=
  let mine := decide (s.lease.token = s.held a) && (decide (s.lease.owner = a) || decide (s.lease.owner = 0))
  if cfg.lease ∧ s.held a ≠ 0 ∧ drained s a ∧ o.isWrite ∧ (o = .lost → mine) then
    some { s with
      lease := if o ≠ .fail ∧ mine then { s.lease with owner := 0, live := false } else s.lease
      held := upd s.held a 0
      resume := upd s.resume a 0
      draining := upd s.draining a false }
  else none

/-- A process that may start a pass under the lease. -/
def mayStart (cfg : Config) (s : State) (a : Nat) : Bool :=
  !cfg.lease || (decide (s.held a ≠ 0) && !s.draining a)

/-! ## The archiver -/

/-- `RunPass` reads the generation and the coverage and takes the next
window. The attempt number stands for the random nonce of its keys. -/
def archLoad (cfg : Config) (s : State) (a : Nat) (o : Outcome) : Option State :=
  if (s.up (.arch a)).stage = .idle ∧ mayStart cfg s a ∧ o.isRead then
    some (if o = .ok then
      { s with
        attempts := s.attempts + 1
        up := upd s.up (.arch a)
          { stage := .loaded, att := if cfg.freshKeys then s.attempts + 1 else s.coverage + 1 }
        arch := upd s.arch a { idx := s.coverage, gen := s.generation, tok := s.held a } }
      else s)
  else none

/-- `PublishWindow` commits when no window of this index is published, the
generation and the coverage are the ones that the pass read, and both keys
are pending. -/
def canPublish (cfg : Config) (s : State) (j : Job) (att : Nat) : Bool :=
  !(s.windows.any (·.covers j.idx))
    && (!cfg.checkGeneration || (decide (s.generation = j.gen) && decide (s.coverage = j.idx)))
    && keysReady cfg s att

/-- The committed publication. -/
def published (cfg : Config) (s : State) (j : Job) (att : Nat) : State :=
  let s' := noteCommit cfg s j.tok
  let s' := { s' with
    windows := s.windows ++ [{ lo := j.idx, hi := j.idx + 1, att := att, fill := [] }]
    coverage := j.idx + 1
    generation := s.generation + 1 }
  if cfg.consumePending then setLedger s' (keysOf att) .none else s'

def publish (cfg : Config) (s : State) (a : Nat) (o : Outcome) : Option State :=
  let x := s.up (.arch a)
  let j := s.arch a
  let can := canPublish cfg s j x.att
  let fence := fenceOk cfg cfg.fencePublication s a j.tok
  if x.stage = .gotIndex ∧ o.isWrite ∧ (o = .lost → can && fence) then
    let s' := if o = .fail ∨ can = false then s
      else if fence then published cfg s j x.att else noteRefused s j.tok
    some (endPass s' (.arch a))
  else none

/-! ## Cold retention -/

/-- `RetireWindows` removes the oldest window and records its keys. -/
def retire (cfg : Config) (s : State) : Option State :=
  let oldest := s.windows.filter fun w => decide (w.lo = s.start)
  let ks := oldest.flatMap fun w => keysOf w.att
  if cfg.retain ∧ s.start < s.coverage ∧ oldest ≠ [] then
    let s' := { s with
      windows := s.windows.filter fun w => decide (w.lo ≠ s.start)
      start := max s.start (maxHi oldest) }
    let s' := if cfg.retireRecords then stamp (setLedger s' ks .retired) ks else s'
    some (if cfg.retireKeepsObjects then s' else { s' with objects := updAll s'.objects ks .absent })
  else none

/-! ## The collector -/

/-- The keys of every attempt taken so far. -/
def allKeys (s : State) : List Nat := (List.range (2 * s.attempts)).map (· + 1)

/-- The keys that a claim of the records up to time `t` may take: every key
claimed earlier and not forgotten, and the pending and retired keys that
old. -/
def eligible (s : State) (t : Nat) : List Nat :=
  (allKeys s).filter fun k =>
    decide (s.ledger k = .deleting)
      || ((decide (s.ledger k = .pending) || decide (s.ledger k = .retired)) && decide (s.time k ≤ t))

/-- The catalog's order of a claim: the record's time, then the key. -/
def claimLe (s : State) (j k : Nat) : Bool :=
  decide (s.time j < s.time k) || (decide (s.time j = s.time k) && decide (j ≤ k))

def claimed (cfg : Config) (s : State) (t : Nat) : List Nat :=
  (sortBy (claimLe s) (eligible s t)).take cfg.batch

/-- `ClaimUnpublishedObjects`, one transaction. It rolls back rather than
return a published key. The age of the records is not modeled: `t` may be any
time, so safety does not depend on it. -/
def gcClaim (cfg : Config) (s : State) (t : Nat) (o : Outcome) : Option State :=
  let ks := claimed cfg s t
  let fresh := ks.filter fun k => decide (s.ledger k ≠ .deleting)
  let refused := cfg.claimRefusesPublished && ks.any (· ∈ publishedKeys s)
  if s.gc.phase = .idle ∧ o.isWrite ∧ (o = .lost → refused = false) then
    let s' := if o ≠ .fail ∧ refused = false ∧ cfg.claimMarks
      then stamp (setLedger s fresh .deleting) fresh else s
    some { s' with gc :=
      if o = .ok ∧ refused = false then
        { phase := if ks = [] then .forget else .deleting
          todo := ks
          uploads := ks.filter s.uploads
          order := ks
          retired := ks.filter fun k => decide (s.ledger k = .retired) }
      else {} }
  else none

/-- The key has a recorded upload, and the first of its two calls is next. -/
def firstCall (cfg : Config) (g : Gc) (k : Nat) : Bool :=
  cfg.gcAborts && decide (k ∈ g.uploads) && !decide (k ∈ g.aborted)

/-- The second call of such a key is next. -/
def secondCall (cfg : Config) (g : Gc) (k : Nat) : Bool :=
  cfg.gcAborts && decide (k ∈ g.uploads) && decide (k ∈ g.aborted)

/-- The abort is next for the key. The variant deletes the object first. -/
def abortIsNext (cfg : Config) (g : Gc) (k : Nat) : Bool :=
  if cfg.abortBeforeDelete then firstCall cfg g k else secondCall cfg g k

/-- The collector goes on with the keys `todo`. -/
def Gc.next (g : Gc) (todo : List Nat) : Gc :=
  { g with todo := todo, phase := if todo = [] then .forget else .deleting }

/-- `deleteClaimed`: `AbortMultipartUpload` of the next key's recorded
upload. An upload that is gone is no error. -/
def gcAbort (cfg : Config) (s : State) (o : Outcome) : Option State :=
  match s.gc.todo with
  | [] => none
  | k :: rest =>
    if s.gc.phase = .deleting ∧ abortIsNext cfg s.gc k ∧ o.isWrite ∧ (o = .lost → s.mpu k ≠ none) then
      -- The key leaves the pass after its second call, and after an error.
      let g := s.gc.next (if o = .ok ∧ cfg.abortBeforeDelete then k :: rest else rest)
      some { s with
        mpu := if o = .fail then s.mpu else upd s.mpu k none
        ghost := if o ≠ .fail ∧ (s.mpu k).getD 0 > 0
          then { s.ghost with reclaimed := upd s.ghost.reclaimed k true } else s.ghost
        gc := { g with
          aborted := if o = .ok then k :: g.aborted else g.aborted
          deleted := if o = .ok ∧ cfg.abortBeforeDelete = false then k :: g.deleted else g.deleted
          failed := if o = .ok then g.failed else k :: g.failed } }
    else none

/-- `deleteClaimed`: the DELETE of the next key. -/
def gcDelete (cfg : Config) (s : State) (o : Outcome) : Option State :=
  match s.gc.todo with
  | [] => none
  | k :: rest =>
    if s.gc.phase = .deleting ∧ abortIsNext cfg s.gc k = false ∧ o.isWrite then
      -- In the variant the key stays in the pass for its abort.
      let stays := decide (o = .ok) && firstCall cfg s.gc k
      let g := s.gc.next (if stays then k :: rest else rest)
      some { s with
        objects := if o = .fail then s.objects else upd s.objects k .absent
        gc := { g with
          aborted := if stays then k :: g.aborted else g.aborted
          deleted := if o = .ok ∧ stays = false then k :: g.deleted else g.deleted
          failed := if o = .ok then g.failed else k :: g.failed } }
    else none

/-- `ForgetDeletedObjects` of the keys whose objects were deleted. -/
def gcForget (cfg : Config) (s : State) (o : Outcome) : Option State :=
  let asked := if cfg.forgetOnlyDeleted then s.gc.deleted else s.gc.deleted ++ s.gc.failed
  let ks := asked.filter fun k => decide (s.ledger k = .deleting)
  if s.gc.phase = .forget ∧ o.isWrite then
    let s' := if o = .fail then s
      else { setLedger s ks .none with ghost := { s.ghost with forgotten := updAll s.ghost.forgotten ks true } }
    some { s' with gc := if o = .ok then { s.gc with phase := .defer } else {} }
  else none

/-- `DeferClaimedObjects` moves the keys that were not deleted behind the
other claimed keys. -/
def gcDefer (_ : Config) (s : State) (o : Outcome) : Option State :=
  let ks := s.gc.failed.filter fun k => decide (s.ledger k = .deleting)
  if s.gc.phase = .defer ∧ o.isWrite then
    some { (if o = .fail ∨ ks = [] then s else stamp s ks) with gc := {} }
  else none

/-! ## Replacements: compaction and backfill -/

/-- The stored windows that start in `[lo, hi)`: the rows that
`replaceWindows` reads. -/
def storedIn (s : State) (lo hi : Nat) : List Window :=
  s.windows.filter fun w => decide (lo ≤ w.lo ∧ w.lo < hi)

def canReplace (cfg : Config) (s : State) (att : Nat) : Bool := !cfg.replaceConsumes || keysReady cfg s att

/-- The committed `replaceWindows`: the stored windows that start in the span
leave, `w` enters, the records of its keys are consumed, the superseded keys
are recorded as retired, and the generation advances. -/
def replaced (cfg : Config) (s : State) (w : Window) (o : Outcome) : State :=
  let old := (storedIn s w.lo w.hi).flatMap fun v => keysOf v.att
  let s' := { s with
    windows := (s.windows.filter fun v => !decide (w.lo ≤ v.lo ∧ v.lo < w.hi)) ++ [w]
    generation := if cfg.countReplacements then s.generation + 1 else s.generation
    ghost := { s.ghost with
      replacements := s.ghost.replacements + 1
      lost := if o = .lost then w.att :: s.ghost.lost else s.ghost.lost } }
  let s' := if cfg.replaceConsumes ∧ cfg.consumePending then setLedger s' (keysOf w.att) .none else s'
  if cfg.replaceRecords then stamp (setLedger s' old .retired) old else s'

def rep (s : State) : Proc → Rep
  | .bf => s.bf
  | _ => s.comp

/-- The next source object of a pass: for each source window in time order
its index, then its payload. -/
def sourceKey (x : Rep) : Option Nat :=
  ((sortBy (fun v w => decide (v.lo ≤ w.lo)) x.src)[x.n / 2]?).map fun w =>
    if x.n % 2 = 0 then idxKey w.att else dataKey w.att

def fills (ws : List Window) : List Nat := ws.flatMap (·.fill)

/-- One read of a source object (`loadSourcePack`, `loadSourceWindow`). The
pass goes on only when it holds the published bytes. A backfill that has read
its window and has nothing to add ends. The last read takes the attempt. -/
def srcGet (_ : Config) (s : State) (p : Proc) (o : Outcome) : Option State :=
  let x := rep s p
  if (p = .comp ∨ p = .bf) ∧ x.phase = .selected ∧ o.isRead then
    let good := decide (o = .ok) && (match sourceKey x with
      | some k => decide (s.objects k = .good)
      | none => true)
    let last := decide (x.n + 1 = 2 * x.src.length)
    let adds := if p = .comp then []
      else s.late.filter fun i => decide (x.lo ≤ i ∧ i < x.hi) && !decide (i ∈ fills x.src)
    let y := if good && last && (decide (p = .comp) || !adds.isEmpty)
      then some { x with phase := .staging, n := x.n + 1, adds := adds }
      else if good && !last then some { x with n := x.n + 1 } else none
    match y with
    | none => some (endPass s p)
    | some y =>
      let s' := if p = .comp then { s with comp := y } else { s with bf := y }
      some (if y.phase = .staging then
          { s' with attempts := s.attempts + 1, up := upd s.up p { stage := .loaded, att := s.attempts + 1 } }
        else s')
  else none

/-! ### The compactor -/

/-- The last complete bucket of a coverage ends here. -/
def bucketEnd (cfg : Config) (cov : Nat) : Nat := cov / cfg.target * cfg.target

/-- `RunPass` reads the coverage; without a complete bucket the pass ends. A
search position at or before the start, or behind the last complete bucket,
makes no difference: one Select covers every bucket. -/
def compLoad (cfg : Config) (s : State) (a : Nat) (o : Outcome) : Option State :=
  if cfg.compact ∧ s.comp.phase = .idle ∧ mayStart cfg s a ∧ (cfg.lease = false → a = 0) ∧ o.isRead then
    some (if o = .ok ∧ bucketEnd cfg s.start < bucketEnd cfg s.coverage then
      { s with comp :=
        { phase := .loaded, cov := s.coverage, st := s.start, who := a, tok := if cfg.lease then s.held a else 0
          pos := if s.start < s.resume a ∧ s.resume a < bucketEnd cfg s.coverage then s.resume a else 0 } }
      else s)
  else none

/-- The windows of bucket `b` that a pass takes (`collectBucketCandidates`). -/
def bucketWindows (cfg : Config) (s : State) (x : Rep) (b : Nat) : List Window :=
  s.windows.filter fun w =>
    decide (x.st ≤ w.lo ∧ w.lo / cfg.target = b ∧ w.hi ≤ (b + 1) * cfg.target)

/-- The buckets with at least two windows in the part of the stream that the
next Select covers. -/
def candidates (cfg : Config) (s : State) (x : Rep) : List Nat :=
  (List.range (x.cov / cfg.target)).filter fun b =>
    (if x.wraps then decide (b * cfg.target < x.pos) else decide (x.pos ≤ b * cfg.target))
      && decide (2 ≤ (bucketWindows cfg s x b).length)

/-- `findCandidates`: the pass takes the first bucket that holds at least two
windows. It makes a second Select, of the part before its position, unless it
knows that more than one bucket is left. -/
def compSelect (cfg : Config) (s : State) (o : Outcome) : Option State :=
  let x := s.comp
  if x.phase = .loaded ∧ (o.isRead ∨ o = .slow) then
    let buckets := if o = .ok then candidates cfg s x else []
    let src := if x.src ≠ [] then x.src
      else match buckets with
        | [] => []
        | b :: _ => bucketWindows cfg s x b
    let more := decide ((if x.src ≠ [] then 1 else 2) ≤ buckets.length)
    some (if 0 < x.pos ∧ x.wraps = false ∧ more = false ∧ o ≠ .slow then
        { s with comp := { x with wraps := true, src := src } }
      else if src ≠ [] then
        { s with comp := { x with
            phase := .selected, src := src, n := 0, lo := minLo src, hi := maxHi src
            onward := if o = .slow then 0 else maxHi src } }
      else
        { s with comp := {}, resume := if o = .slow then upd s.resume x.who 0 else s.resume })
  else none

/-- `CompactWindows` commits when the stored windows of the span are the ones
that the pass selected and the new keys are pending. A lost lease stops the
pass before its search position moves. -/
def compCommit (cfg : Config) (s : State) (o : Outcome) : Option State :=
  let x := s.comp
  let att := (s.up .comp).att
  let bounds := List.map fun w : Window => (w.lo, w.hi)
  let existing := storedIn s x.lo x.hi
  let can := (if cfg.checkDigests then sameSet existing x.src else sameSet (bounds existing) (bounds x.src))
    && canReplace cfg s att
  let fence := fenceOk cfg cfg.fenceReplacement s x.who x.tok
  if (s.up .comp).stage = .gotIndex ∧ o.isWrite ∧ (o = .lost → can && fence) then
    let s' := if o = .fail ∨ can = false then s
      else if fence then
        replaced cfg (noteCommit cfg s x.tok) { lo := x.lo, hi := x.hi, att := att, fill := fills x.src } o
      else noteRefused s x.tok
    some (if o ≠ .fail ∧ fence = false then { s' with comp := {}, up := upd s'.up .comp {} } else endPass s' .comp)
  else none

/-! ### The backfiller -/

/-- An administrator writes a sample to the source for a published base
window (ADR 0023). No attempt of an archiver for that window is in flight:
it compares its export with the source after its read back, so the write ends
it without a publication call. -/
def lateWrite (cfg : Config) (s : State) (i : Nat) : Option State :=
  if cfg.backfill ∧ i ∉ s.late ∧ s.start ≤ i ∧ i < s.coverage then
    some { s with late := i :: s.late }
  else none

/-- `Run` reads the catalog. The administrator names the bounds of a window
that is stored now. -/
def bfLoad (cfg : Config) (s : State) (lo hi : Nat) (o : Outcome) : Option State :=
  if cfg.backfill ∧ s.bf.phase = .idle ∧ (s.windows.any fun w => decide (w.lo = lo ∧ w.hi = hi)) ∧ o.isRead then
    some (if o = .ok then { s with bf := { phase := .loaded, lo := lo, hi := hi } } else s)
  else none

/-- `storedWindows`: the window must still be stored with these bounds. -/
def bfSelect (_ : Config) (s : State) (o : Outcome) : Option State :=
  let src := s.windows.filter fun w => decide (w.lo = s.bf.lo ∧ w.hi = s.bf.hi)
  if s.bf.phase = .loaded ∧ o.isRead then
    some { s with bf :=
      if o = .ok ∧ src.length = 1 then { s.bf with phase := .selected, src := src, n := 0 } else {} }
  else none

/-- `BackfillWindow` commits when the one stored window that starts in the
range is the one that the run read and the new keys are pending. The new
window holds the stored samples and the added ones. -/
def bfCommit (cfg : Config) (s : State) (o : Outcome) : Option State :=
  let x := s.bf
  let att := (s.up .bf).att
  let existing := storedIn s x.lo x.hi
  let can := (if cfg.backfillMatches then sameSet existing x.src else decide (existing.length = 1))
    && canReplace cfg s att
  if (s.up .bf).stage = .gotIndex ∧ o.isWrite ∧ (o = .lost → can) then
    let stored := if cfg.backfillKeepsStored then fills x.src else []
    some (endPass (if o = .fail ∨ can = false then s
      else replaced cfg s { lo := x.lo, hi := x.hi, att := att, fill := stored ++ x.adds } o) .bf)
  else none

/-! ## Crashes -/

/-- The process stops; a new one starts from nothing. The search position of
a compactor is lost. With the lease a process that stops is not modeled: what
another process sees of it is a lease that expires. -/
def crash (cfg : Config) (s : State) : Proc → Option State
  | .arch a => if cfg.lease = false ∧ (s.up (.arch a)).stage ≠ .idle then some (endPass s (.arch a)) else none
  | .comp =>
    if s.comp.phase ≠ .idle ∨ s.resume s.comp.who ≠ 0 then
      some { s with comp := {}, up := upd s.up .comp {}, resume := upd s.resume s.comp.who 0 }
    else none
  | .bf => if s.bf.phase ≠ .idle then some (endPass s .bf) else none

def gcCrash (_ : Config) (s : State) : Option State :=
  if s.gc.phase ≠ .idle then some { s with gc := {} } else none

/-! ## The transition system -/

def init : State := {}

/-- The model: the state after the action, or `none` when it is not possible. -/
def step (cfg : Config) (s : State) : Action → Option State
  | .archLoad a o => archLoad cfg s a o
  | .record p o => record cfg s p o
  | .putData p o => putData cfg s p o
  | .putIndex p o => putIndex cfg s p o
  | .mp p call o => mp cfg s p call o
  | .getData p o => getData cfg s p o
  | .getIndex p o => getIndex cfg s p o
  | .publish a o => publish cfg s a o
  | .crash p => crash cfg s p
  | .retire => retire cfg s
  | .gcClaim t o => gcClaim cfg s t o
  | .gcAbort o => gcAbort cfg s o
  | .gcDelete o => gcDelete cfg s o
  | .gcForget o => gcForget cfg s o
  | .gcDefer o => gcDefer cfg s o
  | .gcCrash => gcCrash cfg s
  | .compLoad a o => compLoad cfg s a o
  | .compSelect o => compSelect cfg s o
  | .srcGet p o => srcGet cfg s p o
  | .compCommit o => compCommit cfg s o
  | .lateWrite i => lateWrite cfg s i
  | .bfLoad lo hi o => bfLoad cfg s lo hi o
  | .bfSelect o => bfSelect cfg s o
  | .bfCommit o => bfCommit cfg s o
  | .leaseAcquire a o => leaseAcquire cfg s a o
  | .leaseExpire => leaseExpire cfg s
  | .leaseRenew a o => leaseRenew cfg s a o
  | .leaseRelease a o => leaseRelease cfg s a o

/-- The state after a list of actions, or `none` when one is not possible. -/
def run (cfg : Config) (s : State) : List Action → Option State
  | [] => some s
  | a :: as => (step cfg s a).bind fun s' => run cfg s' as

/-- The states of the system. -/
inductive Reachable (cfg : Config) : State → Prop
  | init : Reachable cfg init
  | step {s s' : State} {a : Action} : Reachable cfg s → step cfg s a = some s' → Reachable cfg s'

end Lifecycle
