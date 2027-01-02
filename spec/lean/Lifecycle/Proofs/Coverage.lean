import Lifecycle.Proofs.Windows

/-! # No gap, no overlap, no lost sample -/

namespace Lifecycle

def Action.changesWindows : Action → Bool
  | .publish .. | .retire | .compCommit .. | .bfCommit .. => true
  | _ => false

/-- What these proofs read of a state. -/
def SameCatalog (s s' : State) : Prop :=
  s'.windows = s.windows ∧ s'.start = s.start ∧ s'.coverage = s.coverage ∧ s'.generation = s.generation
    ∧ s'.ghost.replacements = s.ghost.replacements

theorem catalog_untouched {cfg : Config} {s s' : State} {a : Action} (ha : a.changesWindows = false)
    (h : step cfg s a = some s') : SameCatalog s s' := by
  unfold SameCatalog
  cases a <;> simp only [Action.changesWindows, Bool.true_eq_false] at ha
  case crash p => cases p <;> simp only [step, crash] at h <;> take_step h <;> simp only [fields] <;> grind
  case mp p call o =>
    cases call <;> simp only [step, mp, mpCreate, mpRecord, mpPart, mpComplete, mpAbort] at h
    all_goals (take_step h <;> simp only [fields] <;> grind)
  case gcAbort o => simp only [step, gcAbort] at h; grind
  case gcDelete o => simp only [step, gcDelete] at h; grind
  all_goals
    simp only [step, archLoad, record, putData, putIndex, getData, getIndex, readBack, gcClaim, gcForget, gcDefer, gcCrash,
      compLoad, compSelect, srcGet, lateWrite, bfLoad, bfSelect, leaseAcquire, leaseExpire, leaseRenew, leaseRelease] at h
  all_goals (take_step h <;> (try simp only [fields]) <;> grind)

/-- What one of the four catalog transactions does to the windows. -/
inductive Commit (cfg : Config) (s s' : State) : Prop
  | none (h : SameCatalog s s')
  | publish (w : Window) (hw : s'.windows = s.windows ++ [w]) (hlo : w.lo = s.coverage) (hhi : w.hi = s.coverage + 1)
      (hfill : w.fill = []) (hst : s'.start = s.start) (hcov : s'.coverage = s.coverage + 1)
      (hgen : s'.generation = s.generation + 1) (hrep : s'.ghost.replacements = s.ghost.replacements)
  | retire (old : List Window) (hne : old ≠ []) (hold : ∀ w, w ∈ old ↔ w ∈ s.windows ∧ w.lo = s.start)
      (hw : ∀ w, w ∈ s'.windows ↔ w ∈ s.windows ∧ w.lo ≠ s.start)
      (hst : s'.start = max s.start (maxHi old)) (hcov : s'.coverage = s.coverage)
      (hgen : s'.generation = s.generation) (hrep : s'.ghost.replacements = s.ghost.replacements)
  | replace (src : List Window) (w : Window) (hspan : Span src w.lo w.hi)
      (hsrc : ∀ v, v ∈ src ↔ v ∈ s.windows ∧ w.lo ≤ v.lo ∧ v.lo < w.hi)
      (hw : ∀ v, v ∈ s'.windows ↔ v = w ∨ v ∈ s.windows ∧ ¬(w.lo ≤ v.lo ∧ v.lo < w.hi))
      (hkeep : ∀ i ∈ fills src, i ∈ w.fill) (hfill : ∀ i ∈ w.fill, w.lo ≤ i ∧ i < w.hi)
      (hkind : (cfg.compact = true ∧ ∀ v ∈ src, v.hi - v.lo < w.hi - w.lo)
        ∨ (cfg.backfill = true ∧ ∀ v ∈ src, w.lo = v.lo ∧ w.hi = v.hi))
      (hst : s'.start = s.start) (hcov : s'.coverage = s.coverage)
      (hgen : s'.generation = s.generation + 1) (hrep : s'.ghost.replacements = s.ghost.replacements + 1)

theorem mem_storedIn (s : State) (lo hi : Nat) (w : Window) : w ∈ storedIn s lo hi ↔ w ∈ s.windows ∧ lo ≤ w.lo ∧ w.lo < hi := by
  simp [storedIn]

theorem fills_inside {src : List Window} {lo hi : Nat} (h : Span src lo hi) : ∀ i ∈ fills src, lo ≤ i ∧ i < hi := by
  have := h.inside; have := h.fill; simp only [fills, List.mem_flatMap]; grind

theorem commit_of_step {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Action} (hp : PassInv cfg s)
    (hs : step cfg s a = some s') : Commit cfg s s' := by
  cases ha : a.changesWindows with
  | false => exact .none (catalog_untouched ha hs)
  | true =>
    have := I.checkGeneration
    have := I.checkDigests
    have := I.backfillMatches
    have := I.countReplacements
    have := I.backfillKeepsStored
    have := I.retireRecords
    have := I.retireKeepsObjects
    cases a <;> simp only [Action.changesWindows, Bool.false_eq_true] at ha
    case publish a o =>
      simp only [step, publish] at hs
      take_step hs
      by_cases hc : o = .fail ∨ canPublish cfg s (s.arch a) (s.up (.arch a)).att = false
      · exact .none (by simp [SameCatalog, hc])
      by_cases hf : fenceOk cfg cfg.fencePublication s a (s.arch a).tok = true
      · have hcan : canPublish cfg s (s.arch a) (s.up (.arch a)).att = true := by grind
        have hidx : (s.arch a).idx = s.coverage := by simp only [canPublish] at hcan; grind
        refine .publish { lo := s.coverage, hi := s.coverage + 1, att := (s.up (.arch a)).att, fill := [] }
          ?_ rfl rfl rfl ?_ ?_ ?_ ?_ <;> simp only [fields, hc, hf, published, hidx] <;> grind
      · exact .none (by simp [SameCatalog, hc, hf])
    case retire =>
      simp only [step, retire] at hs
      take_step hs
      rename_i g
      refine .retire (s.windows.filter fun w => decide (w.lo = s.start)) g.2.2 ?_ ?_ ?_ ?_ ?_ ?_ <;>
        (try simp only [fields]) <;> grind
    case compCommit o =>
      simp only [step, compCommit] at hs
      take_step hs
      have hph := hp.comp_up (by grind)
      have hsel := hp.comp_picked (.inr hph)
      have hspan := hp.comp_span hsel.1
      have hwide := hp.comp_wider
      rw [← hsel.2.1, ← hsel.2.2] at hspan hwide
      have hon := hp.comp_runs (by grind)
      have hin := fills_inside hspan
      generalize hcan : ((if cfg.checkDigests = true then sameSet (storedIn s s.comp.lo s.comp.hi) s.comp.src
        else sameSet (List.map (fun w : Window => (w.lo, w.hi)) (storedIn s s.comp.lo s.comp.hi))
          (List.map (fun w : Window => (w.lo, w.hi)) s.comp.src)) && canReplace cfg s (s.up Proc.comp).att) = can at *
      by_cases hc : o = .fail ∨ can = false
      · exact .none (by simp only [SameCatalog, fields]; grind)
      by_cases hf : fenceOk cfg cfg.fenceReplacement s s.comp.who s.comp.tok = true
      · have hset : ∀ v, v ∈ storedIn s s.comp.lo s.comp.hi ↔ v ∈ s.comp.src := (sameSet_iff _ _).1 (by grind)
        simp only [mem_storedIn] at hset
        refine .replace s.comp.src
          { lo := s.comp.lo, hi := s.comp.hi, att := (s.up .comp).att, fill := fills s.comp.src } hspan
          (fun v => (hset v).symm) ?_ (fun _ h => h) hin (.inl ⟨hon, hwide⟩) ?_ ?_ ?_ ?_ <;>
          simp only [fields, hc, hf, replaced] <;> grind
      · exact .none (by simp only [SameCatalog, fields]; grind)
    case bfCommit o =>
      simp only [step, bfCommit] at hs
      take_step hs
      have hph := hp.bf_up (by grind)
      have ⟨hspan, heq⟩ := hp.bf_span (.inr hph)
      have hon := hp.bf_runs (by grind)
      have hadd := hp.bf_adds
      have hin := fills_inside hspan
      generalize hcan : ((if cfg.backfillMatches = true then sameSet (storedIn s s.bf.lo s.bf.hi) s.bf.src
        else decide ((storedIn s s.bf.lo s.bf.hi).length = 1)) && canReplace cfg s (s.up Proc.bf).att) = can at *
      by_cases hc : o = .fail ∨ can = false
      · exact .none (by simp only [SameCatalog, fields]; grind)
      · have hset : ∀ v, v ∈ storedIn s s.bf.lo s.bf.hi ↔ v ∈ s.bf.src := (sameSet_iff _ _).1 (by grind)
        simp only [mem_storedIn] at hset
        refine .replace s.bf.src
          { lo := s.bf.lo, hi := s.bf.hi, att := (s.up .bf).att, fill := fills s.bf.src ++ s.bf.adds } hspan
          (fun v => (hset v).symm) ?_ ?_ ?_ (.inr ⟨hon, ?_⟩) ?_ ?_ ?_ ?_ <;>
          (try simp only [fields, hc, replaced]) <;> grind

theorem WindowsInv.step {cfg : Config} {s s' : State} (h : WindowsInv s) (hc : Commit cfg s s') : WindowsInv s' := by
  have ⟨_, hb, ha, hfu, hfi, hg⟩ := h
  simp only [GenerationCounts] at hg
  cases hc with
  | none h => simp only [SameCatalog] at h; constructor <;> grind [GenerationCounts]
  | publish w => constructor <;> grind [GenerationCounts]
  | retire old hne hold hw =>
    obtain ⟨o, ho⟩ := List.exists_mem_of_ne_nil _ hne
    have hm := maxHi_spec old
    have : maxHi old = o.hi := by grind
    constructor <;> grind [GenerationCounts]
  | replace src w hspan hsrc hw =>
    have ⟨h1, h2, h3, h4⟩ := hspan
    have ⟨f, hf1, hf2⟩ := h3 w.lo (Nat.le_refl _) h1
    have ⟨l, hl1, hl2⟩ := h3 (w.hi - 1) (by omega) (by omega)
    have out : ∀ v ∈ s.windows, ¬(w.lo ≤ v.lo ∧ v.lo < w.hi) → v.hi ≤ w.lo ∨ w.hi ≤ v.lo := by
      intro v hv hn
      have := ha v hv f ((hsrc f).1 hf1).1
      grind
    constructor <;> grind [GenerationCounts]

theorem nodup_length_one {ws : List Window} (hn : ws.Nodup) {w : Window} (h : ∀ v, v ∈ ws ↔ v = w) : ws.length = 1 := by
  match ws, hn with
  | [], _ => simp at h
  | [_], _ => rfl
  | a :: b :: _, hn =>
    have := (h a).1 (by simp)
    have := (h b).1 (by simp)
    grind

theorem coverageContiguous {s : State} (h : WindowsInv s) (hn : s.windows.Nodup) : CoverageContiguous s := by
  have ⟨h1, hb, ha, hfu, _, _⟩ := h
  refine ⟨h1, hb, fun i => ?_⟩
  unfold CoveredOnceAt
  split
  · rename_i hi
    obtain ⟨w, hw, hwi⟩ := hfu i hi.1 hi.2
    refine nodup_length_one (List.Pairwise.filter _ hn) (w := w) fun v => ?_
    simp only [List.mem_filter, Window.covers]
    grind
  · simp only [List.length_eq_zero_iff, List.filter_eq_nil_iff, Window.covers]
    grind

theorem windowsAppendOnly {cfg : Config} {s s' : State} (hc : Commit cfg s s') :
    WindowsAppendOnly cfg s s' := by
  unfold WindowsAppendOnly
  cases hc with
  | none h => simp only [SameCatalog] at h; grind
  | publish w => grind
  | retire old hne hold hw =>
    have hm := maxHi_spec old
    grind
  | replace src w hspan hsrc hw hkeep hfill hkind =>
    have := hspan.inside
    have := (hw w).2 (.inl rfl)
    refine ⟨by omega, fun x hx => ?_⟩
    by_cases hin : w.lo ≤ x.lo ∧ x.lo < w.hi
    · exact .inr (.inr ⟨w, this, by grind⟩)
    · exact .inl ((hw x).2 (.inr ⟨hx, hin⟩))

theorem replacementsKeepSamples {cfg : Config} {s s' : State} (h : WindowsInv s) (hc : Commit cfg s s') :
    ReplacementsKeepSamples s s' := by
  have hfi := h.fill
  unfold ReplacementsKeepSamples
  cases hc with
  | none h => simp only [SameCatalog] at h; grind [Window.covers]
  | publish w => grind [Window.covers]
  | retire old hne hold hw =>
    have hm := maxHi_spec old
    grind [Window.covers]
  | replace src w hspan hsrc hw hkeep hfill hkind =>
    intro x hx i hi
    right
    by_cases hin : w.lo ≤ x.lo ∧ x.lo < w.hi
    · have : i ∈ w.fill := hkeep i (List.mem_flatMap.2 ⟨x, (hsrc x).2 ⟨hx, hin⟩, hi⟩)
      exact ⟨w, (hw w).2 (.inl rfl), by grind [Window.covers], this⟩
    · exact ⟨x, (hw x).2 (.inr ⟨hx, hin⟩), by grind [Window.covers], hi⟩

end Lifecycle
