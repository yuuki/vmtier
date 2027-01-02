import Lifecycle.Proofs.Objects

/-!
# The transactions of the catalog keep the invariant

Three lemmas say what the end of a pass, a new attempt and a commit do to
the keys. The steps are then read as one of them.
-/

namespace Lifecycle

/-- The catalog and the store hold the same about every key. -/
def SameKeys (s s' : State) : Prop :=
  s'.objects = s.objects ∧ s'.mpu = s.mpu ∧ s'.gc = s.gc ∧ s'.ghost.forgotten = s.ghost.forgotten
    ∧ s'.ghost.strays = s.ghost.strays

theorem ObjectsInv.ended {cfg : Config} {s s' : State} {p : Proc} (h : ObjectsInv cfg s)
    (hup : ∀ q, s'.up q = if q = p then {} else s.up q) (hk : SameKeys s s') (hl : s'.ledger = s.ledger)
    (hi : s'.uploads = s.uploads) (hw : s'.windows = s.windows) (ha : s'.attempts = s.attempts) : ObjectsInv cfg s' := by
  open_objects h
  obtain ⟨h1, h2, h3, h4, h5⟩ := hk
  constructor <;>
  simp only [StoredObjectsAccounted, AccountedAt, MultipartUploadsAccounted, UploadAccountedAt, CollectedUploadsLeaveNothing,
    NothingLeftAt, Gc.holds, Upload.unrecorded, fields, h1, h2, h3, h4, h5, hl, hi, hw, ha, hup] <;>
  grind

theorem ObjectsInv.taken {cfg : Config} {s s' : State} {p : Proc} (A : AttemptsInv s) (h : ObjectsInv cfg s)
    (hup : ∀ q, s'.up q = if q = p then { stage := .loaded, att := s.attempts + 1 } else s.up q) (hk : SameKeys s s')
    (hl : s'.ledger = s.ledger) (hi : s'.uploads = s.uploads) (hw : s'.windows = s.windows)
    (ha : s'.attempts = s.attempts + 1) : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  obtain ⟨h1, h2, h3, h4, h5⟩ := hk
  constructor <;>
  simp only [StoredObjectsAccounted, AccountedAt, MultipartUploadsAccounted, UploadAccountedAt, CollectedUploadsLeaveNothing,
    NothingLeftAt, Gc.holds, Upload.unrecorded, fields, h1, h2, h3, h4, h5, hl, hi, hw, ha, hup] <;>
  (try simp only [idxKey, dataKey]) <;> grind

/-- A publication or a replacement: the window `w` of the upload of `p`
enters, the windows that `leaves` names leave, and `old` are their keys. -/
theorem ObjectsInv.commit {cfg : Config} {s s' : State} {p : Proc} {w : Window} {leaves : Window → Prop} {old : List Nat}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hst : (s.up p).stage = .gotIndex) (hatt : w.att = (s.up p).att)
    (hready : s.ledger (idxKey w.att) = .pending ∧ s.ledger (dataKey w.att) = .pending)
    (hup : ∀ q, s'.up q = if q = p then {} else s.up q) (hk : SameKeys s s')
    (hold : ∀ k, k ∈ old ↔ ∃ v ∈ s.windows, leaves v ∧ k ∈ keysOf v.att)
    (hl : ∀ k, s'.ledger k = if k ∈ old then .retired else if k ∈ keysOf w.att then .none else s.ledger k)
    (hi : ∀ k, s'.uploads k = if k ∈ old ∨ k ∈ keysOf w.att then false else s.uploads k)
    (hw : ∀ v, v ∈ s'.windows ↔ v = w ∨ v ∈ s.windows ∧ ¬leaves v) (ha : s'.attempts = s.attempts) : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  have good := h.data_read p (.inr hst)
  have goodIndex := h.index_read p hst
  have noIndexUpload : s.mpu (idxKey w.att) = none := by
    rw [hatt]
    exact h.mpu_none p (by simp [hst]) (Classical.byContradiction fun e => by simpa [hst] using (h.mp_runs p e).1)
  have noDataUpload : s.mpu (dataKey w.att) = none :=
    Classical.byContradiction fun e => by have := h.mpu_index _ e; grind
  have others : ∀ q, q ≠ p → (s.up q).stage ≠ .idle → ∀ k ∈ keysOf (s.up q).att, k ∉ keysOf w.att := by grind
  have gone : ∀ k ∈ old, s.mpu k = none ∧ s.ledger k = .none ∧ s.ghost.forgotten k = false ∧ k ∉ keysOf w.att := by
    have := h.published; grind
  have kept : ∀ v ∈ s.windows, ¬leaves v → ∀ k ∈ keysOf v.att, k ∉ old := by grind
  open_objects h
  obtain ⟨h1, h2, h3, h4, h5⟩ := hk
  constructor <;>
  simp only [StoredObjectsAccounted, AccountedAt, MultipartUploadsAccounted, UploadAccountedAt, CollectedUploadsLeaveNothing,
    NothingLeftAt, Gc.holds, Upload.unrecorded, fields, h1, h2, h3, h4, h5, hl, hi, hw, ha, hup] <;>
  (try simp only [idxKey, dataKey]) <;> grind

/-- Retention: the windows that `leaves` names leave, and `old` are their keys. -/
theorem ObjectsInv.retired {cfg : Config} {s s' : State} {leaves : Window → Prop} {old : List Nat}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hup : s'.up = s.up) (hk : SameKeys s s')
    (hold : ∀ k, k ∈ old ↔ ∃ v ∈ s.windows, leaves v ∧ k ∈ keysOf v.att)
    (hl : ∀ k, s'.ledger k = if k ∈ old then .retired else s.ledger k)
    (hi : ∀ k, s'.uploads k = if k ∈ old then false else s.uploads k)
    (hw : ∀ v, v ∈ s'.windows ↔ v ∈ s.windows ∧ ¬leaves v) (ha : s'.attempts = s.attempts) : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  have gone : ∀ k ∈ old, s.mpu k = none ∧ s.ledger k = .none ∧ s.ghost.forgotten k = false := by
    have := h.published; grind
  have kept : ∀ v ∈ s.windows, ¬leaves v → ∀ k ∈ keysOf v.att, k ∉ old := by grind
  have others : ∀ q, (s.up q).stage ≠ .idle → ∀ k ∈ keysOf (s.up q).att, k ∉ old := by grind
  open_objects h
  obtain ⟨h1, h2, h3, h4, h5⟩ := hk
  constructor <;>
  simp only [StoredObjectsAccounted, AccountedAt, MultipartUploadsAccounted, UploadAccountedAt, CollectedUploadsLeaveNothing,
    NothingLeftAt, Gc.holds, Upload.unrecorded, fields, h1, h2, h3, h4, h5, hl, hi, hw, ha, hup] <;>
  (try simp only [idxKey, dataKey]) <;> grind

/-! ## The steps -/

theorem ObjectsInv.archLoad {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Nat} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.archLoad a o) = some s') : ObjectsInv cfg s' := by
  simp only [step, Lifecycle.archLoad] at hs
  take_step hs
  split
  · exact h.taken A (p := .arch a) (by simp [fields, I.freshKeys]) (by simp [SameKeys]) rfl rfl rfl rfl
  · exact h

theorem ObjectsInv.srcGet {cfg : Config} {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.srcGet p o) = some s') : ObjectsInv cfg s' := by
  have same {s' : State} (hup : s'.up = s.up) (hk : SameKeys s s') (hl : s'.ledger = s.ledger)
      (hi : s'.uploads = s.uploads) (hw : s'.windows = s.windows) (ha : s'.attempts = s.attempts) : ObjectsInv cfg s' := by
    obtain ⟨h1, h2, h3, h4, h5⟩ := hk
    have hp : publishedKeys s' = publishedKeys s := by simp [publishedKeys, hw]
    open_objects h
    constructor <;>
    simp only [StoredObjectsAccounted, AccountedAt, MultipartUploadsAccounted, UploadAccountedAt, CollectedUploadsLeaveNothing,
      NothingLeftAt, Gc.holds, Upload.unrecorded, h1, h2, h3, h4, h5, hl, hi, hw, ha, hup, hp] <;>
    assumption
  simp only [step, Lifecycle.srcGet] at hs
  take_step hs
  · exact h.ended (p := p) (by simp) (by simp [SameKeys]) (by simp) (by simp) (by simp) (by simp)
  · rename_i y _
    by_cases hp : p = .comp <;> by_cases hy : y.phase = .staging <;> simp only [hp, hy, ite_true, ite_false]
    · exact h.taken A (p := .comp) (by simp [fields]) (by simp [SameKeys]) rfl rfl rfl rfl
    · exact same rfl (by simp [SameKeys]) rfl rfl rfl rfl
    · exact h.taken A (p := p) (by simp [fields]) (by simp [SameKeys]) rfl rfl rfl rfl
    · exact same rfl (by simp [SameKeys]) rfl rfl rfl rfl

theorem ObjectsInv.crash {cfg : Config} {s s' : State} {p : Proc}
    (h : ObjectsInv cfg s) (hs : step cfg s (.crash p) = some s') : ObjectsInv cfg s' := by
  cases p with
  | arch a =>
    simp only [step, Lifecycle.crash] at hs
    take_step hs
    exact h.ended (p := .arch a) (by simp) (by simp [SameKeys]) (by simp) (by simp) (by simp) (by simp)
  | comp =>
    simp only [step, Lifecycle.crash] at hs
    take_step hs
    exact h.ended (p := .comp) (by simp [fields]) (by simp [SameKeys]) rfl rfl rfl rfl
  | bf =>
    simp only [step, Lifecycle.crash] at hs
    take_step hs
    exact h.ended (p := .bf) (by simp) (by simp [SameKeys]) (by simp) (by simp) (by simp) (by simp)

theorem ready {cfg : Config} (I : cfg.Implementation) {s : State} {att : Nat} (h : keysReady cfg s att = true) :
    s.ledger (idxKey att) = .pending ∧ s.ledger (dataKey att) = .pending := by
  have := I.requirePending
  simpa [keysReady, keysOf, this] using h

theorem ObjectsInv.publish {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Nat} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.publish a o) = some s') : ObjectsInv cfg s' := by
  have := I.consumePending
  simp only [step, Lifecycle.publish] at hs
  take_step hs
  rename_i g
  by_cases hc : o = .fail ∨ canPublish cfg s (s.arch a) (s.up (.arch a)).att = false
  · simp only [hc, ite_true]
    exact h.ended (p := .arch a) (by simp) (by simp [SameKeys]) (by simp) (by simp) (by simp) (by simp)
  by_cases hf : fenceOk cfg cfg.fencePublication s a (s.arch a).tok = true <;> simp only [hc, hf, ite_true, ite_false]
  · have hready := ready I (att := (s.up (.arch a)).att) (by
      cases hk : keysReady cfg s (s.up (.arch a)).att with
      | true => rfl
      | false => exact absurd (.inr (by simp [canPublish, hk])) hc)
    refine h.commit A (p := .arch a) (leaves := fun _ => False) (old := [])
      (w := { lo := (s.arch a).idx, hi := (s.arch a).idx + 1, att := (s.up (.arch a)).att, fill := [] })
      g.1 rfl hready ?_ ?_ ?_ ?_ ?_ ?_ ?_ <;> simp [Lifecycle.published, this, SameKeys] <;> grind
  · exact h.ended (p := .arch a) (by simp) (by simp [SameKeys]) (by simp) (by simp) (by simp) (by simp)

theorem ObjectsInv.retire {cfg : Config} (I : cfg.Implementation) {s s' : State}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s .retire = some s') : ObjectsInv cfg s' := by
  have := I.retireRecords
  have := I.retireKeepsObjects
  simp only [step, Lifecycle.retire] at hs
  take_step hs
  refine h.retired A (leaves := fun w => w.lo = s.start)
    (old := (s.windows.filter fun w => decide (w.lo = s.start)).flatMap fun w => keysOf w.att) ?_ ?_ ?_ ?_ ?_ ?_ ?_ <;>
    simp [*, SameKeys] <;> grind

/-- The committed replacement of either kind. -/
theorem ObjectsInv.replaced {cfg : Config} (I : cfg.Implementation) {s s' : State} {p : Proc} {w : Window} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hst : (s.up p).stage = .gotIndex) (hatt : w.att = (s.up p).att)
    (hc : canReplace cfg s w.att = true) (hsame : SameKeys s s') (hl : s'.ledger = s.ledger) (hi : s'.uploads = s.uploads)
    (hw : s'.windows = s.windows) (ha : s'.attempts = s.attempts) (hup : s'.up = s.up) :
    ObjectsInv cfg (endPass (Lifecycle.replaced cfg s' w o) p) := by
  have consumes := I.replaceConsumes
  have := I.consumePending
  have := I.replaceRecords
  obtain ⟨h1, h2, h3, h4, h5⟩ := hsame
  refine h.commit A (p := p) (w := w) (leaves := fun v => w.lo ≤ v.lo ∧ v.lo < w.hi)
    (old := (storedIn s w.lo w.hi).flatMap fun v => keysOf v.att) hst hatt
    (ready I (by simpa [canReplace, consumes] using hc)) ?_ ?_ ?_ ?_ ?_ ?_ ?_ <;>
    simp [*, Lifecycle.replaced, SameKeys, storedIn] <;> grind

theorem ObjectsInv.compCommit {cfg : Config} (I : cfg.Implementation) {s s' : State} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.compCommit o) = some s') : ObjectsInv cfg s' := by
  simp only [step, Lifecycle.compCommit] at hs
  take_step hs
  rename_i g
  generalize hcan : ((if cfg.checkDigests = true then sameSet (storedIn s s.comp.lo s.comp.hi) s.comp.src
    else sameSet (List.map (fun w : Window => (w.lo, w.hi)) (storedIn s s.comp.lo s.comp.hi))
      (List.map (fun w : Window => (w.lo, w.hi)) s.comp.src)) && canReplace cfg s (s.up Proc.comp).att) = can at *
  have drop {x : State} (hx : SameKeys s x ∧ x.ledger = s.ledger ∧ x.uploads = s.uploads ∧ x.windows = s.windows
      ∧ x.attempts = s.attempts ∧ x.up = s.up) :
      ObjectsInv cfg { x with comp := {}, up := upd x.up .comp {} } ∧ ObjectsInv cfg (endPass x .comp) := by
    obtain ⟨⟨h1, h2, h3, h4, h5⟩, h6, h7, h8, h9, h10⟩ := hx
    constructor <;>
    exact h.ended (p := .comp) (by simp [fields, h10]) (by simp [SameKeys, *]) (by simp [*]) (by simp [*]) (by simp [*]) (by simp [*])
  by_cases hc : o = .fail ∨ can = false
  · simp only [hc, ite_true]
    split
    · exact (drop (by simp [SameKeys])).1
    · exact (drop (by simp [SameKeys])).2
  by_cases hf : fenceOk cfg cfg.fenceReplacement s s.comp.who s.comp.tok = true
  · simp only [hc, hf, ite_true, ite_false, and_false, Bool.true_eq_false]
    exact h.replaced I A g.1 rfl (by grind) (by simp [SameKeys]) (by simp) (by simp) (by simp) (by simp) (by simp)
  · simp only [hc, hf, ite_false]
    split
    · exact (drop (by simp [SameKeys])).1
    · exact (drop (by simp [SameKeys])).2

theorem ObjectsInv.bfCommit {cfg : Config} (I : cfg.Implementation) {s s' : State} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.bfCommit o) = some s') : ObjectsInv cfg s' := by
  simp only [step, Lifecycle.bfCommit] at hs
  take_step hs
  rename_i g
  generalize hcan : ((if cfg.backfillMatches = true then sameSet (storedIn s s.bf.lo s.bf.hi) s.bf.src
    else decide ((storedIn s s.bf.lo s.bf.hi).length = 1)) && canReplace cfg s (s.up Proc.bf).att) = can at *
  by_cases hc : o = .fail ∨ can = false <;> simp only [hc, ite_true, ite_false]
  · exact h.ended (p := .bf) (by simp) (by simp [SameKeys]) (by simp) (by simp) (by simp) (by simp)
  · exact h.replaced I A g.1 rfl (by grind) (by simp [SameKeys]) rfl rfl rfl rfl rfl

end Lifecycle
