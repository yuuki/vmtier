import Lifecycle.Proofs.Frame

/-! # The fencing tokens -/

namespace Lifecycle

/-- Why a fencing token names one owner, and why no token of a commit is
newer than the lease row. -/
structure LeaseInv (s : State) : Prop where
  commits_old : s.ghost.maxToken ≤ s.lease.token
  granted_old : ∀ g ∈ s.ghost.granted, g.1 ≤ s.lease.token
  /-- A live lease was not handed to anyone but its owner. -/
  live_owner : s.lease.live = true → ∀ g ∈ s.ghost.granted, g.1 = s.lease.token → g.2 = s.lease.owner
  live_owned : s.lease.live = true → s.lease.owner ≠ 0
  unique : TokensUnique s

theorem LeaseInv.frame {s s' : State} (h : LeaseInv s) (hl : s'.lease = s.lease)
    (hm : s'.ghost.maxToken = s.ghost.maxToken) (hg : s'.ghost.granted = s.ghost.granted) : LeaseInv s' := by
  obtain ⟨h1, h2, h3, h4, h5⟩ := h
  refine ⟨?_, ?_, ?_, ?_, ?_⟩ <;> simp only [TokensUnique, hl, hm, hg] <;> assumption

/-- The steps that change neither the lease row nor what the tokens of the
commits and the acquisitions are. -/
def Action.isLease : Action → Bool
  | .leaseAcquire .. | .leaseExpire | .leaseRenew .. | .leaseRelease .. | .publish .. | .compCommit .. => true
  | _ => false

theorem afterPut_ghost (s : State) (k : Nat) (o : Outcome) :
    (afterPut s k o).ghost.maxToken = s.ghost.maxToken ∧ (afterPut s k o).ghost.granted = s.ghost.granted := by
  unfold afterPut; split <;> simp

theorem lease_untouched {cfg : Config} {s s' : State} {a : Action} (ha : a.isLease = false)
    (h : step cfg s a = some s') :
    s'.lease = s.lease ∧ s'.ghost.maxToken = s.ghost.maxToken ∧ s'.ghost.granted = s.ghost.granted := by
  cases a <;> simp only [Action.isLease, Bool.true_eq_false] at ha <;>
  simp only [step, archLoad, record, putData, putIndex, mp, getData, getIndex, readBack, crash, retire, gcClaim, gcAbort,
    gcDelete, gcForget, gcDefer, gcCrash, compLoad, compSelect, srcGet, lateWrite, bfLoad, bfSelect, bfCommit, replaced] at h <;>
  grind [afterPut_ghost, mpCreate, mpRecord, mpPart, mpComplete, mpAbort]

theorem LeaseInv.init : LeaseInv Lifecycle.init := by
  constructor <;> simp [Lifecycle.init, TokensUnique]

theorem LeaseInv.step {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Action} (h : LeaseInv s)
    (hs : step cfg s a = some s') : LeaseInv s' := by
  cases ha : a.isLease with
  | false =>
    obtain ⟨h1, h2, h3⟩ := lease_untouched ha hs
    exact h.frame h1 h2 h3
  | true =>
    have ⟨_, _, _, _, _⟩ := h
    have := I.fencePublication
    have := I.fenceReplacement
    have := I.freshTokens
    have := I.acquireRefusesHeld
    cases a <;> simp only [Action.isLease, Bool.false_eq_true] at ha <;>
    simp only [Lifecycle.step, leaseAcquire, leaseExpire, leaseRenew, leaseRelease, publish, compCommit, replaced, published, noteCommit,
      noteRefused, fenceOk, leaseValid] at hs <;>
    constructor <;> grind [TokensUnique]

theorem monotoneFencing {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Action} (h : LeaseInv s)
    (hs : step cfg s a = some s') : MonotoneFencing cfg s a s' := by
  have := h.commits_old
  have := I.fencePublication
  have := I.fenceReplacement
  cases a <;> simp only [MonotoneFencing, commitOf] <;>
  simp only [step, publish, compCommit, replaced, noteRefused, fenceOk, leaseValid] at hs <;>
  grind

theorem leaseValid_iff (s : State) (a tok : Nat) :
    leaseValid s a tok = true ↔ s.lease = { owner := a, token := tok, live := true } := by
  cases h : s.lease
  simp [leaseValid, h]
  grind

theorem commitsUnderLease {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Action}
    (hs : step cfg s a = some s') : CommitsUnderLease cfg s a s' := by
  have := I.fencePublication
  have := I.fenceReplacement
  cases a <;> simp only [CommitsUnderLease, commitOf] <;>
  simp only [step, publish, compCommit, replaced, noteRefused, fenceOk] at hs <;>
  grind [leaseValid_iff]

theorem leaseExclusive {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Action} (h : LeaseInv s)
    (hs : step cfg s a = some s') : LeaseExclusive s a s' := by
  cases ha : a.isLease with
  | false => have := lease_untouched ha hs; simp only [LeaseExclusive]; grind
  | true =>
    have := h.live_owned
    have := I.freshTokens
    have := I.acquireRefusesHeld
    cases a <;> simp only [Action.isLease, Bool.false_eq_true] at ha <;>
    simp only [LeaseExclusive, Lifecycle.step, leaseAcquire, leaseExpire, leaseRenew, leaseRelease, publish, compCommit, replaced,
      published] at hs ⊢
    case leaseRelease p o =>
      have : p = s.lease.owner → ∃ o', Action.leaseRelease p o = .leaseRelease s.lease.owner o' := fun h => ⟨o, by rw [h]⟩
      grind
    all_goals grind

end Lifecycle
