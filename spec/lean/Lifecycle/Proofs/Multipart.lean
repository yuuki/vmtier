import Lifecycle.Proofs.Objects

/-! # The requests of a multipart upload keep the invariant -/

namespace Lifecycle

theorem ObjectsInv.mpCreate {cfg : Config} (I : cfg.Implementation) {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.mp p .create o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  have := I.recordUpload
  simp only [step, Lifecycle.mp, Lifecycle.mpCreate] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.mpRecord {cfg : Config} (I : cfg.Implementation) {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.mp p .record o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  have := I.uploadNeedsPending
  simp only [step, Lifecycle.mp, Lifecycle.mpRecord] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.mpPart {cfg : Config} {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.mp p .part o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  simp only [step, Lifecycle.mp, Lifecycle.mpPart] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.mpComplete {cfg : Config} {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.mp p .complete o) = some s') : ObjectsInv cfg s' := by
  -- An upload that can complete holds parts, so the ledger has its ID.
  have held : s.mpu (idxKey (s.up p).att) = some 2 →
      s.ledger (idxKey (s.up p).att) ≠ .none ∧ s.uploads (idxKey (s.up p).att) = true := by
    intro e
    have := h.parts (idxKey (s.up p).att)
    simpa [UploadAccountedAt, e] using this
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  simp only [step, Lifecycle.mp, Lifecycle.mpComplete] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.mpAbort {cfg : Config} {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.mp p .abort o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  simp only [step, Lifecycle.mp, Lifecycle.mpAbort] at hs
  take_step hs <;> close_objects

end Lifecycle
