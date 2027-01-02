import Lifecycle.Proofs.Frame

/-!
# No two packs share an attempt

Every upload and every published window has an attempt of its own, so every
later argument about a key has one owner to look at.
-/

namespace Lifecycle

structure AttemptsInv (s : State) : Prop where
  up_taken : ∀ p, (s.up p).stage ≠ .idle → 1 ≤ (s.up p).att ∧ (s.up p).att ≤ s.attempts
  up_apart : ∀ p q, p ≠ q → (s.up p).stage ≠ .idle → (s.up q).stage ≠ .idle → (s.up p).att ≠ (s.up q).att
  win_taken : ∀ w ∈ s.windows, 1 ≤ w.att ∧ w.att ≤ s.attempts
  win_apart : ∀ v ∈ s.windows, ∀ w ∈ s.windows, v.att = w.att → v = w
  win_up : ∀ w ∈ s.windows, ∀ p, (s.up p).stage ≠ .idle → (s.up p).att ≠ w.att
  nodup : s.windows.Nodup

/-- A step that publishes nothing and takes no attempt. -/
theorem AttemptsInv.frame {s s' : State} (h : AttemptsInv s) (hw : s'.windows = s.windows) (ha : s'.attempts = s.attempts)
    (hu : ∀ p, (s'.up p).stage ≠ .idle → (s.up p).stage ≠ .idle ∧ (s'.up p).att = (s.up p).att) : AttemptsInv s' := by
  have ⟨_, _, _, _, _, _⟩ := h
  constructor <;> grind

def Action.takesOrPublishes : Action → Bool
  | .archLoad .. | .publish .. | .retire | .srcGet .. | .compCommit .. | .bfCommit .. => true
  | _ => false

theorem attempts_untouched {cfg : Config} {s s' : State} {a : Action} (ha : a.takesOrPublishes = false)
    (h : step cfg s a = some s') :
    s'.windows = s.windows ∧ s'.attempts = s.attempts
      ∧ ∀ p, (s'.up p).stage ≠ .idle → (s.up p).stage ≠ .idle ∧ (s'.up p).att = (s.up p).att := by
  cases a <;> simp only [Action.takesOrPublishes, Bool.true_eq_false] at ha
  case crash p => cases p <;> simp only [step, crash] at h <;> take_step h <;> simp only [fields] <;> grind
  case mp p call o =>
    cases call <;> simp only [step, mp, mpCreate, mpRecord, mpPart, mpComplete, mpAbort] at h
    all_goals (take_step h <;> simp only [fields] <;> grind)
  case gcAbort o => simp only [step, gcAbort] at h; grind
  case gcDelete o => simp only [step, gcDelete] at h; grind
  all_goals
    simp only [step, record, putData, putIndex, getData, getIndex, readBack, gcClaim, gcForget, gcDefer, gcCrash,
      compLoad, compSelect, lateWrite, bfLoad, bfSelect, leaseAcquire, leaseExpire, leaseRenew, leaseRelease] at h
  all_goals first | (take_step h <;> simp only [fields] <;> grind) | grind

theorem AttemptsInv.init : AttemptsInv Lifecycle.init := by
  constructor <;> simp [Lifecycle.init]

/-- The steps that take an attempt or change the windows. The new window of a
commit has the attempt of the upload that ends. -/
theorem AttemptsInv.step {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Action} (h : AttemptsInv s)
    (hs : step cfg s a = some s') : AttemptsInv s' := by
  cases ha : a.takesOrPublishes with
  | false =>
    obtain ⟨h1, h2, h3⟩ := attempts_untouched ha hs
    exact h.frame h1 h2 h3
  | true =>
    have ⟨_, _, _, _, _, _⟩ := h
    have := I.freshKeys
    have nodup_filter (f : Window → Bool) : (s.windows.filter f).Nodup := List.Pairwise.filter _ h.nodup
    cases a <;> simp only [Action.takesOrPublishes, Bool.false_eq_true] at ha <;>
    simp only [Lifecycle.step, archLoad, publish, retire, srcGet, compCommit, bfCommit, published, replaced] at hs <;>
    take_step hs <;> constructor <;> (try simp only [fields]) <;> grind [List.nodup_append]

end Lifecycle
