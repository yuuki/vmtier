import Lifecycle.Proofs.Invariant

/-! # The fencing tokens of a whole run -/

namespace Lifecycle

theorem maxToken_step {cfg : Config} (hl : cfg.lease = true) {s s' : State} {a : Action}
    (hs : step cfg s a = some s') :
    s.ghost.maxToken ≤ s'.ghost.maxToken ∧ ∀ c ∈ commitOf s a s', c.2 ≤ s'.ghost.maxToken := by
  cases ha : a.isLease with
  | false =>
    have h := lease_untouched ha hs
    clear hs
    refine ⟨Nat.le_of_eq h.2.1.symm, ?_⟩
    cases a <;> simp [Action.isLease, commitOf] at ha ⊢
  | true =>
    cases a <;> simp only [Action.isLease, Bool.false_eq_true] at ha <;>
    simp only [step, publish, compCommit, replaced, published, noteCommit, noteRefused, leaseAcquire, leaseExpire,
      leaseRenew, leaseRelease, hl, ite_true] at hs <;>
    refine ⟨?_, ?_⟩
    all_goals first
      | (intro c hc; simp only [commitOf] at hc; grind)
      | grind

theorem commitTokens_step {cfg : Config} (I : cfg.Implementation) (hl : cfg.lease = true) {s : State} (h : Inv cfg s)
    (as : List Action) :
    (commitTokens cfg s as).Pairwise (· ≤ ·) ∧ ∀ t ∈ commitTokens cfg s as, s.ghost.maxToken ≤ t := by
  induction as generalizing s with
  | nil => simp [commitTokens]
  | cons a as ih =>
    unfold commitTokens
    split
    · simp
    · rename_i s' hs
      have ⟨hp, hb⟩ := ih (h.step I hs)
      have ⟨hm, hc⟩ := maxToken_step hl hs
      have hf := monotoneFencing I h.lease hs hl
      cases hco : commitOf s a s' with
      | none => simp only [Option.toList_none, List.map_nil, List.nil_append]; exact ⟨hp, fun t ht => Nat.le_trans hm (hb t ht)⟩
      | some c =>
        have h1 := hc c (by simp [hco])
        have h2 := hf c (by simp [hco])
        simp only [Option.toList_some, List.map_cons, List.map_nil, List.cons_append, List.nil_append,
          List.pairwise_cons, List.mem_cons]
        exact ⟨⟨fun t ht => Nat.le_trans h1 (hb t ht), hp⟩, by grind⟩

end Lifecycle
