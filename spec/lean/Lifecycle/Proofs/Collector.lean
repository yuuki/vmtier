import Lifecycle.Proofs.Objects

/-! # The collector keeps the invariant -/

namespace Lifecycle

theorem ObjectsInv.gcClaim {cfg : Config} (I : cfg.Implementation) {s s' : State} {t : Nat} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.gcClaim t o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  have := I.claimMarks
  simp only [step, Lifecycle.gcClaim] at hs
  have := @recorded_of_claimed cfg s t
  take_step hs <;> close_objects

theorem ObjectsInv.gcAbort {cfg : Config} (I : cfg.Implementation) {s s' : State} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.gcAbort o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  have := I.gcAborts
  have := I.abortBeforeDelete
  simp only [step, Lifecycle.gcAbort, abortIsNext, firstCall, Gc.next] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.gcDelete {cfg : Config} (I : cfg.Implementation) {s s' : State} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.gcDelete o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  have := I.gcAborts
  have := I.abortBeforeDelete
  simp only [step, Lifecycle.gcDelete, abortIsNext, firstCall, Gc.next] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.gcForget {cfg : Config} (I : cfg.Implementation) {s s' : State} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.gcForget o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  have := I.forgetOnlyDeleted
  simp only [step, Lifecycle.gcForget] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.gcDefer {cfg : Config} {s s' : State} {o : Outcome}
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.gcDefer o) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  simp only [step, Lifecycle.gcDefer] at hs
  take_step hs <;> close_objects

theorem ObjectsInv.gcCrash {cfg : Config} {s s' : State} 
    (A : AttemptsInv s) (h : ObjectsInv cfg s) (hs : step cfg s (.gcCrash) = some s') : ObjectsInv cfg s' := by
  have ⟨_, _, _, _, _, _⟩ := A
  open_objects h
  simp only [step, Lifecycle.gcCrash] at hs
  take_step hs <;> close_objects

end Lifecycle
