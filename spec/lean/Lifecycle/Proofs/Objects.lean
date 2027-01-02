import Lifecycle.Proofs.Attempts

/-!
# What is known about every key

The argument has three parts. The ledger record of a key that an upload
found good stays `pending` only while nobody can have deleted its object. A
key leaves the ledger only by a publication, whose objects are good, or by
the collector, which deleted the object first. An upload that lands after
the claim is a stray, and the collector aborts a multipart upload before it
deletes the object, so none of those is a multipart upload.
-/

namespace Lifecycle

/-- The collector holds claimed keys. -/
def Gc.holds (g : Gc) : Prop := g.phase = .deleting ∨ g.phase = .forget

/-- The process has not completed the multipart upload of its index, if it
makes one, and the ledger does not have its upload ID yet. -/
def Upload.unrecorded (u : Upload) : Prop :=
  u.stage = .loaded ∨ u.stage = .recorded ∨ (u.stage = .putData ∧ (u.mp = .none ∨ u.mp = .created))

structure ObjectsInv (cfg : Config) (s : State) : Prop where
  /-- Keys of attempts that nobody has taken. -/
  fresh : ∀ k, 2 * s.attempts < k →
    s.ledger k = .none ∧ s.objects k = .absent ∧ s.mpu k = none ∧ s.ghost.forgotten k = false
  loaded : ∀ p, (s.up p).stage = .loaded → ∀ k ∈ keysOf (s.up p).att,
    s.ledger k = .none ∧ s.objects k = .absent ∧ s.mpu k = none ∧ s.ghost.forgotten k = false
  recorded : ∀ p, (s.up p).stage ≠ .idle → (s.up p).stage ≠ .loaded → ∀ k ∈ keysOf (s.up p).att,
    s.ledger k ≠ .none ∨ s.ghost.forgotten k = true
  data_read : ∀ p, (s.up p).stage = .gotData ∨ (s.up p).stage = .gotIndex →
    s.ledger (dataKey (s.up p).att) = .pending → s.objects (dataKey (s.up p).att) = .good
  index_read : ∀ p, (s.up p).stage = .gotIndex →
    s.ledger (idxKey (s.up p).att) = .pending → s.objects (idxKey (s.up p).att) = .good
  forgotten : ∀ k, s.ghost.forgotten k = true → s.ledger k = .none
  published : ∀ w ∈ s.windows, ∀ k ∈ keysOf w.att,
    s.objects k = .good ∧ s.ledger k = .none ∧ s.mpu k = none ∧ s.ghost.forgotten k = false
  accounted : StoredObjectsAccounted s
  -- Multipart uploads.
  mp_runs : ∀ p, (s.up p).mp ≠ .none → (s.up p).stage = .putData ∧ cfg.multipart = true
  mpu_index : ∀ k, s.mpu k ≠ none → k % 2 = 1
  mpu_none : ∀ p, (s.up p).stage ≠ .idle → (s.up p).mp = .none → s.mpu (idxKey (s.up p).att) = none
  parts : MultipartUploadsAccounted s
  id_record : ∀ k, s.uploads k = true → s.ledger k ≠ .none
  id_missing : ∀ p, (s.up p).unrecorded → s.uploads (idxKey (s.up p).att) = false
  id_known : ∀ p, (s.up p).mp = .recorded ∨ (s.up p).mp = .part1 ∨ (s.up p).mp = .parts →
    s.uploads (idxKey (s.up p).att) = true ∨ s.mpu (idxKey (s.up p).att) = none
  -- The collector.
  gc_empty : s.gc.phase ≠ .deleting → s.gc.todo = []
  gc_claimed : s.gc.holds → ∀ k, k ∈ s.gc.todo ∨ k ∈ s.gc.deleted ∨ k ∈ s.gc.aborted → s.ledger k = .deleting
  gc_deleted : s.gc.holds → ∀ k ∈ s.gc.deleted, s.objects k = .absent ∨ s.ghost.strays k = true
  gc_deleted_mp : s.gc.holds → ∀ k ∈ s.gc.deleted,
    (s.uploads k = true → s.mpu k = none) ∧ (cfg.multipart = true → k % 2 = 1 → s.objects k = .absent)
  gc_ids : s.gc.holds → ∀ k ∈ s.gc.todo, s.uploads k = true → k ∈ s.gc.uploads
  gc_aborted : s.gc.holds → ∀ k ∈ s.gc.aborted, s.uploads k = true → s.mpu k = none
  collected : CollectedUploadsLeaveNothing cfg s

theorem ObjectsInv.init (cfg : Config) : ObjectsInv cfg Lifecycle.init := by
  constructor <;> simp [Lifecycle.init, StoredObjectsAccounted, AccountedAt, MultipartUploadsAccounted, UploadAccountedAt,
    CollectedUploadsLeaveNothing, NothingLeftAt, Gc.holds, Upload.unrecorded]

theorem mem_insertBy {α : Type} (le : α → α → Bool) (x y : α) (xs : List α) : y ∈ insertBy le x xs ↔ y = x ∨ y ∈ xs := by
  induction xs with
  | nil => simp [insertBy]
  | cons z zs ih => simp only [insertBy]; grind

theorem mem_sortBy {α : Type} (le : α → α → Bool) (y : α) (xs : List α) : y ∈ sortBy le xs ↔ y ∈ xs := by
  induction xs with
  | nil => simp [sortBy]
  | cons z zs ih => simp [sortBy, mem_insertBy, ih]

theorem recorded_of_claimed {cfg : Config} {s : State} {t k : Nat} (h : k ∈ claimed cfg s t) : s.ledger k ≠ .none := by
  have := (mem_sortBy _ _ _).1 (List.mem_of_mem_take h)
  simp only [eligible, List.mem_filter] at this
  grind

/-- Opens the invariant `h` for `grind`. -/
macro "open_objects" h:ident : tactic => `(tactic|
  (have ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := $h
   simp only [StoredObjectsAccounted, AccountedAt, MultipartUploadsAccounted, UploadAccountedAt,
      CollectedUploadsLeaveNothing, NothingLeftAt, Gc.holds, Upload.unrecorded, idxKey, dataKey] at *))

/-- Proves every clause for the state after a step. -/
macro "close_objects" : tactic => do
  -- A simp set is found by its plain name only.
  let fields := Lean.mkIdent `fields
  `(tactic|
  (constructor <;> (try simp only [$fields:ident, StoredObjectsAccounted, AccountedAt, MultipartUploadsAccounted, UploadAccountedAt,
      CollectedUploadsLeaveNothing, NothingLeftAt, Gc.holds, Upload.unrecorded]) <;>
    -- After the branches: a condition that changes first hides its branch.
    (try simp only [idxKey, dataKey]) <;> grind))

/-- The steps that change nothing that the invariant reads. -/
def Action.leavesObjects : Action → Bool
  | .compLoad .. | .compSelect .. | .lateWrite .. | .bfLoad .. | .bfSelect .. | .leaseAcquire .. | .leaseExpire
  | .leaseRenew .. | .leaseRelease .. => true
  | _ => false

theorem ObjectsInv.other {cfg : Config} {s s' : State} {a : Action} (ha : a.leavesObjects = true)
    (h : ObjectsInv cfg s) (hs : step cfg s a = some s') : ObjectsInv cfg s' := by
  have same : s'.windows = s.windows ∧ s'.objects = s.objects ∧ s'.ledger = s.ledger ∧ s'.attempts = s.attempts
      ∧ s'.up = s.up ∧ s'.gc = s.gc ∧ s'.mpu = s.mpu ∧ s'.uploads = s.uploads ∧ s'.ghost.forgotten = s.ghost.forgotten
      ∧ s'.ghost.strays = s.ghost.strays := by
    cases a <;> simp only [Action.leavesObjects, Bool.false_eq_true] at ha <;>
    simp only [step, compLoad, compSelect, lateWrite, bfLoad, bfSelect, leaseAcquire, leaseExpire, leaseRenew,
      leaseRelease] at hs <;>
    take_step hs <;> refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> (repeat' split) <;> rfl
  obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10⟩ := same
  have ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _⟩ := h
  constructor <;>
  simp only [StoredObjectsAccounted, AccountedAt, MultipartUploadsAccounted, UploadAccountedAt, publishedKeys,
    CollectedUploadsLeaveNothing, NothingLeftAt, h1, h2, h3, h4, h5, h6, h7, h8, h9, h10] at * <;>
  assumption

end Lifecycle
