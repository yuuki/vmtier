import Lifecycle.Proofs.Objects

/-! # The calls of an upload keep the invariant -/

namespace Lifecycle

theorem ObjectsInv.record {cfg : Config} (I : cfg.Implementation) {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.record p o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  have := I.recordBeforePut
  simp only [step, Lifecycle.record] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.putData {cfg : Config} {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.putData p o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  simp only [step, Lifecycle.putData] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.putIndex {cfg : Config} (I : cfg.Implementation) {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.putIndex p o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  have := I.recordBeforePut
  simp only [step, Lifecycle.putIndex] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.getData {cfg : Config} (I : cfg.Implementation) {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.getData p o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  have := I.readBack
  simp only [step, Lifecycle.getData, readBack] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.getIndex {cfg : Config} (I : cfg.Implementation) {s s' : State} {p : Proc} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.getIndex p o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  have := I.readBack
  simp only [step, Lifecycle.getIndex, readBack] at hs
  take_step hs <;> close_objects

end Lifecycle
