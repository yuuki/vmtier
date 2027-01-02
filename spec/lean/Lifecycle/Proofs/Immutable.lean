import Lifecycle.Proofs.Invariant

/-! # No step touches the object of a published key -/

namespace Lifecycle

theorem referencedObjectsImmutable {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Action} (h : Inv cfg s)
    (hs : step cfg s a = some s') : ReferencedObjectsImmutable s s' := by
  have := I.retireKeepsObjects
  have ⟨_, _, _, _, hup, _⟩ := h.attempts
  have hpub := h.objects.published
  have hgc := h.objects.gc_claimed
  simp only [Gc.holds] at hgc
  simp only [ReferencedObjectsImmutable, mem_publishedKeys]
  cases a
  case crash p => cases p <;> simp only [step, crash] at hs <;> take_step hs <;> simp [fields]
  case mp p call o =>
    cases call <;> simp only [step, mp, mpCreate, mpRecord, mpPart, mpComplete, mpAbort] at hs <;> take_step hs <;>
      simp only [fields] <;> grind
  case gcDelete o => simp only [step, gcDelete] at hs; take_step hs; simp only [fields]; grind
  case gcAbort o => simp only [step, gcAbort] at hs; take_step hs; simp
  all_goals
    simp only [step, archLoad, record, putData, putIndex, getData, getIndex, readBack, publish, published, retire, gcClaim,
      gcForget, gcDefer, gcCrash, compLoad, compSelect, srcGet, compCommit, replaced, lateWrite, bfLoad, bfSelect, bfCommit,
      leaseAcquire, leaseExpire, leaseRenew, leaseRelease] at hs
    take_step hs
  all_goals (try simp only [fields]) <;> grind

end Lifecycle
