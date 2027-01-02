import Lifecycle.Model

/-!
# The properties of the object life cycle

Definitions only. `Lifecycle/Theorems.lean` states that the model of the
implementation has them, `Lifecycle/Proofs` holds the proofs, and
`Lifecycle/Counterexamples.lean` shows that each of them fails when its
mechanism is removed. The names are the ones of `specs/properties.json`.

A property of a state is a predicate on `State`. A property of a step is a
predicate on the state before, the action and the state after.
-/

namespace Lifecycle

/-- The mechanisms of the code that the theorems need. What is left open is
which parts run (`compact`, `backfill`, `retain`, `multipart`, `lease`), the
numbers `target` and `batch`, and two mechanisms that the code has and no
theorem needs: a record refuses a known key (`recordRefusesKnown`), and a
claim refuses a published key (`claimRefusesPublished`). Each is a second
barrier: it matters only when fresh keys or the consumed records fail too
(`reused_keys` and `publish_keeps_records_unchecked` in
`Lifecycle/Counterexamples.lean`). -/
structure Config.Implementation (cfg : Config) : Prop where
  freshKeys : cfg.freshKeys = true
  retireKeepsObjects : cfg.retireKeepsObjects = true
  recordBeforePut : cfg.recordBeforePut = true
  readBack : cfg.readBack = true
  requirePending : cfg.requirePending = true
  consumePending : cfg.consumePending = true
  checkGeneration : cfg.checkGeneration = true
  claimMarks : cfg.claimMarks = true
  forgetOnlyDeleted : cfg.forgetOnlyDeleted = true
  retireRecords : cfg.retireRecords = true
  checkDigests : cfg.checkDigests = true
  backfillMatches : cfg.backfillMatches = true
  replaceConsumes : cfg.replaceConsumes = true
  replaceRecords : cfg.replaceRecords = true
  countReplacements : cfg.countReplacements = true
  backfillKeepsStored : cfg.backfillKeepsStored = true
  recordUpload : cfg.recordUpload = true
  uploadNeedsPending : cfg.uploadNeedsPending = true
  gcAborts : cfg.gcAborts = true
  abortBeforeDelete : cfg.abortBeforeDelete = true
  fencePublication : cfg.fencePublication = true
  fenceReplacement : cfg.fenceReplacement = true
  freshTokens : cfg.freshTokens = true
  acquireRefusesHeld : cfg.acquireRefusesHeld = true

/-! ## Properties of a state -/

/-- S-OBJ-1. Every object that a published window references exists and holds
the verified bytes. -/
def PublishedObjectsDurable (s : State) : Prop := ∀ k ∈ publishedKeys s, s.objects k = .good

/-- S-OBJ-2. A published key has no ledger record, so no claim returns it. -/
def PublishedKeysUnrecorded (s : State) : Prop := ∀ k ∈ publishedKeys s, s.ledger k = .none

/-- S-OBJ-3 for one key: a stored object is published, recorded, or a stray. -/
def AccountedAt (s : State) (k : Nat) : Prop :=
  s.objects k ≠ .absent → k ∈ publishedKeys s ∨ s.ledger k ≠ .none ∨ s.ghost.strays k = true

/-- S-OBJ-3. No object is left behind for which no process is responsible. -/
def StoredObjectsAccounted (s : State) : Prop := ∀ k, AccountedAt s k

def UploadAccountedAt (s : State) (k : Nat) : Prop :=
  0 < (s.mpu k).getD 0 → s.ledger k ≠ .none ∧ s.uploads k = true

/-- S-OBJ-5. An incomplete multipart upload that holds parts is one that the
collector will abort: its key is recorded with the upload ID. -/
def MultipartUploadsAccounted (s : State) : Prop := ∀ k, UploadAccountedAt s k

def NothingLeftAt (s : State) (k : Nat) : Prop :=
  k % 2 = 1 → s.ghost.forgotten k = true → s.objects k = .absent

/-- S-OBJ-6. The collector leaves no object of a multipart upload that it
collected: the index of an attempt whose key it forgot is absent. -/
def CollectedUploadsLeaveNothing (cfg : Config) (s : State) : Prop :=
  cfg.multipart = true → ∀ k, NothingLeftAt s k

/-- S-GC-1. The collector never holds a published key for deletion. -/
def CollectorSparesPublished (s : State) : Prop := ∀ k ∈ s.gc.todo, k ∉ publishedKeys s

def CoveredOnceAt (s : State) (i : Nat) : Prop :=
  (s.windows.filter (·.covers i)).length = if s.start ≤ i ∧ i < s.coverage then 1 else 0

/-- S-COV-1. The published windows partition the base windows from the
retained start to the coverage end: no gap and no overlap. -/
def CoverageContiguous (s : State) : Prop :=
  s.start ≤ s.coverage
    ∧ (∀ w ∈ s.windows, w.lo < w.hi ∧ s.start ≤ w.lo ∧ w.hi ≤ s.coverage)
    ∧ ∀ i, CoveredOnceAt s i

/-- S-COV-2. The generation counts every publication and every committed
replacement once, also one whose reply was lost. -/
def GenerationCounts (s : State) : Prop := s.generation = s.coverage + s.ghost.replacements

/-- S-LEASE-2. A fencing token is handed to one owner only. -/
def TokensUnique (s : State) : Prop :=
  ∀ g ∈ s.ghost.granted, ∀ h ∈ s.ghost.granted, g.1 = h.1 → g.2 = h.2

/-! ## Properties of a step -/

/-- S-COV-3. The retained start never moves back, and a published window
stays, is retired, is replaced by a wider span that covers it (compaction),
or is replaced by a window of the same bounds (backfill). -/
def WindowsAppendOnly (cfg : Config) (s s' : State) : Prop :=
  s.start ≤ s'.start ∧ ∀ x ∈ s.windows,
    x ∈ s'.windows ∨ x.hi ≤ s'.start ∨
      ∃ y ∈ s'.windows, y.lo ≤ x.lo ∧ x.hi ≤ y.hi ∧
        ((cfg.compact = true ∧ x.hi - x.lo < y.hi - y.lo) ∨ (cfg.backfill = true ∧ y.lo = x.lo ∧ y.hi = x.hi))

/-- S-OBJ-4. The object of a key that was published before the step is the
same after it, also in the step in which the key leaves the catalog. -/
def ReferencedObjectsImmutable (s s' : State) : Prop := ∀ k ∈ publishedKeys s, s'.objects k = s.objects k

/-- S-COV-4. A late sample that a published window holds is still held after
the step, unless its base window is retired. -/
def ReplacementsKeepSamples (s s' : State) : Prop :=
  ∀ x ∈ s.windows, ∀ i ∈ x.fill, i < s'.start ∨ ∃ y ∈ s'.windows, y.covers i = true ∧ i ∈ y.fill

/-- The process and the token of the publication or the compaction that the
step committed. (A backfill has no lease in this model.) -/
def commitOf (s : State) (a : Action) (s' : State) : Option (Nat × Nat) :=
  match a with
  | .publish p _ => if s'.generation ≠ s.generation then some (p, (s.arch p).tok) else none
  | .compCommit _ => if s'.ghost.replacements ≠ s.ghost.replacements then some (s.comp.who, s.comp.tok) else none
  | _ => none

/-- S-LEASE-1. No publication or compaction commits after one that was made
with a newer fencing token. (`Theorems.lean` also states it for whole runs.) -/
def MonotoneFencing (cfg : Config) (s : State) (a : Action) (s' : State) : Prop :=
  cfg.lease = true → ∀ c ∈ commitOf s a s', s.ghost.maxToken ≤ c.2

/-- S-LEASE-3. Every publication and compaction commits while the lease row
is live and names the committing process and the token of its pass. -/
def CommitsUnderLease (cfg : Config) (s : State) (a : Action) (s' : State) : Prop :=
  cfg.lease = true → ∀ c ∈ commitOf s a s', s.lease = { owner := c.1, token := c.2, live := true }

/-- S-LEASE-4. A live lease ends only by its owner's release or by its
expiry, and a lease that ended becomes live only with a newer token. -/
def LeaseExclusive (s : State) (a : Action) (s' : State) : Prop :=
  (s.lease.live = true → s'.lease ≠ s.lease →
      (a = .leaseExpire ∧ s'.lease = { s.lease with live := false })
      ∨ (∃ o, a = .leaseRelease s.lease.owner o) ∧ s'.lease = { s.lease with owner := 0, live := false })
    ∧ (s.lease.live = false → s'.lease.live = true → s.lease.token < s'.lease.token)

/-! ## A property of a run -/

/-- The fencing tokens of the publications and compactions that a run
commits, in the order of the commits. -/
def commitTokens (cfg : Config) (s : State) : List Action → List Nat
  | [] => []
  | a :: as => match step cfg s a with
    | none => []
    | some s' => (commitOf s a s').toList.map (·.2) ++ commitTokens cfg s' as

end Lifecycle
