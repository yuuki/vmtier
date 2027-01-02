import Lifecycle.Proofs.Invariant

/-!
# No reachable state is a dead end

Whatever failed before, an archiver that runs once without a fault publishes
the next base window. This says that such a run exists from every reachable
state. It is not a liveness property: nothing here makes the run happen.
-/

namespace Lifecycle

/-- One pass of archiver `a` without a fault. -/
def cleanPass (cfg : Config) (a : Nat) : List Action :=
  let p := Proc.arch a
  [.archLoad a .ok, .record p .ok, .putData p .ok]
    ++ (if cfg.multipart then
          [.mp p .create .ok, .mp p .record .ok, .mp p .part .ok, .mp p .part .ok, .mp p .complete .ok]
        else [.putIndex p .ok])
    ++ [.getData p .ok, .getIndex p .ok, .publish a .ok]

theorem cleanPass_publishes {cfg : Config} (I : cfg.Implementation) (hl : cfg.lease = false) {s : State} (h : Inv cfg s) {a : Nat}
    (hi : (s.up (.arch a)).stage = .idle) :
    (run cfg s (cleanPass cfg a)).map (·.coverage) = some (s.coverage + 1) := by
  have hf1 := h.objects.fresh (idxKey (s.attempts + 1)) (by simp only [idxKey]; omega)
  have hf2 := h.objects.fresh (dataKey (s.attempts + 1)) (by simp only [dataKey]; omega)
  have hu : s.uploads (idxKey (s.attempts + 1)) = false := by
    have := h.objects.id_record (idxKey (s.attempts + 1)); grind
  have hne : idxKey (s.attempts + 1) ≠ dataKey (s.attempts + 1) := by simp only [idxKey, dataKey]; omega
  have hr : ∀ w ∈ s.windows, w.covers s.coverage = false := by
    have := h.windows.bounds; simp only [Window.covers]; grind
  have := I.freshKeys
  have := I.recordBeforePut
  have := I.readBack
  have := I.requirePending
  have := I.recordUpload
  have := I.uploadNeedsPending
  have hnr : recordRefused cfg { s with
      attempts := s.attempts + 1, up := upd s.up (.arch a) { stage := .loaded, att := s.attempts + 1 },
      arch := upd s.arch a { idx := s.coverage, gen := s.generation, tok := s.held a } } (s.attempts + 1) = false := by
    have hw := h.attempts.win_taken
    have h1 : ∀ w ∈ s.windows, idxKey (s.attempts + 1) ≠ idxKey w.att ∧ idxKey (s.attempts + 1) ≠ dataKey w.att := by grind
    have h2 : ∀ w ∈ s.windows, dataKey (s.attempts + 1) ≠ idxKey w.att ∧ dataKey (s.attempts + 1) ≠ dataKey w.att := by grind
    simp [recordRefused, keysOf, hf1, hf2, publishedKeys]
    exact fun _ => ⟨h1, h2⟩
  have hf : ∀ x, fenceOk cfg cfg.fencePublication x a (s.held a) = true := by simp [fenceOk, hl]
  have hne' := Ne.symm hne
  cases hm : cfg.multipart <;>
  simp [cleanPass, run, step, archLoad, record, putData, putIndex, mp, mpCreate, mpRecord, mpPart, mpComplete, getData,
    getIndex, Lifecycle.readBack, publish, mayStart, keysOf, canPublish, keysReady, published, Outcome.isRead,
    Outcome.isPut, Outcome.isWrite, Outcome.acked, fields, *] <;>
  exact hr

/-- From every reachable state without the lease, at most one crash and one
pass without a fault publish the next base window. -/
theorem can_publish_next {cfg : Config} (I : cfg.Implementation) (hl : cfg.lease = false) {s : State} (h : Reachable cfg s)
    (a : Nat) : ∃ as s', run cfg s as = some s' ∧ s'.coverage = s.coverage + 1 := by
  have clean {s : State} (h : Inv cfg s) (hi : (s.up (.arch a)).stage = .idle) :
      ∃ s', run cfg s (cleanPass cfg a) = some s' ∧ s'.coverage = s.coverage + 1 := by
    simpa using cleanPass_publishes I hl h hi
  have hv := Inv.reachable I h
  by_cases hi : (s.up (.arch a)).stage = .idle
  · obtain ⟨s', h1, h2⟩ := clean hv hi
    exact ⟨_, s', h1, h2⟩
  · have hc : step cfg s (.crash (.arch a)) = some (endPass s (.arch a)) := by simp [step, crash, hl, hi]
    obtain ⟨s', h1, h2⟩ := clean (hv.step I hc) (by simp)
    exact ⟨.crash (.arch a) :: cleanPass cfg a, s', by simp [run, hc, h1], by simpa using h2⟩

end Lifecycle
