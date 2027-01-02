import Lifecycle.Proofs.Attempts

/-!
# The published windows partition the retained coverage

A replacement commits only against the stored windows that its pass
selected. So what has to be kept about a pass is a fact about its selection
alone: the selected windows cover the span without a gap, whatever happened
to the catalog since.
-/

namespace Lifecycle

/-- `src` covers `[lo, hi)` without a gap and stays inside. -/
structure Span (src : List Window) (lo hi : Nat) : Prop where
  nonempty : lo < hi
  inside : ∀ v ∈ src, lo ≤ v.lo ∧ v.lo < v.hi ∧ v.hi ≤ hi
  full : ∀ i, lo ≤ i → i < hi → ∃ v ∈ src, v.lo ≤ i ∧ i < v.hi
  fill : ∀ v ∈ src, ∀ i ∈ v.fill, v.lo ≤ i ∧ i < v.hi

structure WindowsInv (s : State) : Prop where
  start_le : s.start ≤ s.coverage
  bounds : ∀ w ∈ s.windows, w.lo < w.hi ∧ s.start ≤ w.lo ∧ w.hi ≤ s.coverage
  apart : ∀ v ∈ s.windows, ∀ w ∈ s.windows, v ≠ w → v.hi ≤ w.lo ∨ w.hi ≤ v.lo
  full : ∀ i, s.start ≤ i → i < s.coverage → ∃ w ∈ s.windows, w.lo ≤ i ∧ i < w.hi
  fill : ∀ w ∈ s.windows, ∀ i ∈ w.fill, w.lo ≤ i ∧ i < w.hi
  generation : GenerationCounts s

/-- What a pass of the compactor and a run of the backfiller know. -/
structure PassInv (cfg : Config) (s : State) : Prop where
  comp_runs : s.comp.phase ≠ .idle → cfg.compact = true
  comp_up : (s.up .comp).stage ≠ .idle → s.comp.phase = .staging
  comp_span : s.comp.src ≠ [] → Span s.comp.src (minLo s.comp.src) (maxHi s.comp.src)
  /-- A compaction takes at least two windows. -/
  comp_wider : ∀ v ∈ s.comp.src, v.hi - v.lo < maxHi s.comp.src - minLo s.comp.src
  comp_picked : s.comp.phase = .selected ∨ s.comp.phase = .staging →
    s.comp.src ≠ [] ∧ s.comp.lo = minLo s.comp.src ∧ s.comp.hi = maxHi s.comp.src
  bf_runs : s.bf.phase ≠ .idle → cfg.backfill = true
  bf_up : (s.up .bf).stage ≠ .idle → s.bf.phase = .staging
  bf_span : s.bf.phase = .selected ∨ s.bf.phase = .staging →
    Span s.bf.src s.bf.lo s.bf.hi ∧ ∀ v ∈ s.bf.src, v.lo = s.bf.lo ∧ v.hi = s.bf.hi
  bf_adds : ∀ i ∈ s.bf.adds, s.bf.lo ≤ i ∧ i < s.bf.hi

/-! ## The bounds of a selection -/

theorem foldl_min_spec (ws : List Window) (m : Nat) :
    let r := ws.foldl (fun m v => min m v.lo) m
    r ≤ m ∧ (∀ v ∈ ws, r ≤ v.lo) ∧ (r = m ∨ ∃ v ∈ ws, r = v.lo) := by
  induction ws generalizing m with
  | nil => simp
  | cons w ws ih => have := ih (min m w.lo); grind

theorem foldl_max_spec (ws : List Window) (m : Nat) :
    let r := ws.foldl (fun m v => max m v.hi) m
    m ≤ r ∧ (∀ v ∈ ws, v.hi ≤ r) ∧ (r = m ∨ ∃ v ∈ ws, r = v.hi) := by
  induction ws generalizing m with
  | nil => simp
  | cons w ws ih => have := ih (max m w.hi); grind

theorem minLo_spec {ws : List Window} (h : ws ≠ []) : (∀ v ∈ ws, minLo ws ≤ v.lo) ∧ ∃ v ∈ ws, minLo ws = v.lo := by
  cases ws with
  | nil => contradiction
  | cons w ws => have := foldl_min_spec ws w.lo; simp only [minLo]; grind

theorem maxHi_spec (ws : List Window) : (∀ v ∈ ws, v.hi ≤ maxHi ws) ∧ (maxHi ws = 0 ∨ ∃ v ∈ ws, maxHi ws = v.hi) := by
  have := foldl_max_spec ws 0; simp only [maxHi]; grind

/-- The windows of one bucket cover the span between their bounds: a window
between two of them belongs to the bucket too. -/
theorem bucket_span {cfg : Config} {s : State} (h : WindowsInv s) {x : Rep} {b : Nat}
    (hne : bucketWindows cfg s x b ≠ []) :
    Span (bucketWindows cfg s x b) (minLo (bucketWindows cfg s x b)) (maxHi (bucketWindows cfg s x b)) := by
  have hmem (w : Window) : w ∈ bucketWindows cfg s x b ↔
      w ∈ s.windows ∧ x.st ≤ w.lo ∧ w.lo / cfg.target = b ∧ w.hi ≤ (b + 1) * cfg.target := by
    simp [bucketWindows]
  generalize bucketWindows cfg s x b = ws at *
  obtain ⟨hlo, v, hv, hvlo⟩ := minLo_spec hne
  obtain ⟨hhi, hu⟩ := maxHi_spec ws
  have hb := h.bounds
  have ⟨u, hu, huhi⟩ : ∃ u ∈ ws, maxHi ws = u.hi := by grind
  refine ⟨by grind, by grind, fun i h1 h2 => ?_, fun v hv => h.fill v ((hmem v).1 hv).1⟩
  obtain ⟨z, hz, hz1, hz2⟩ := h.full i (by grind) (by grind)
  have hzv := h.apart z hz v ((hmem v).1 hv).1
  have hzu := h.apart z hz u ((hmem u).1 hu).1
  have h3 : v.lo ≤ z.lo := by grind
  have h4 : z.lo ≤ u.lo := by grind
  have h5 : z.hi ≤ u.hi := by grind
  have h6 := Nat.div_le_div_right (c := cfg.target) h3
  have h7 := Nat.div_le_div_right (c := cfg.target) h4
  exact ⟨z, (hmem z).2 (by grind), hz1, hz2⟩

theorem wider {s : State} (h : WindowsInv s) {ws : List Window} (hnd : ws.Nodup) (hsub : ∀ w ∈ ws, w ∈ s.windows)
    (h2 : 2 ≤ ws.length) (hs : Span ws (minLo ws) (maxHi ws)) : ∀ v ∈ ws, v.hi - v.lo < maxHi ws - minLo ws := by
  intro v hv
  have ⟨z, hz, hzv⟩ : ∃ z ∈ ws, z ≠ v := by
    match ws, h2, hnd with
    | a :: b :: _, _, hnd =>
      by_cases h : a = v
      · exact ⟨b, by simp, by grind⟩
      · exact ⟨a, by simp, h⟩
  have := hs.inside v hv
  have := hs.inside z hz
  have := h.apart z (hsub z hz) v (hsub v hv) hzv
  omega

/-! ## The steps -/

theorem PassInv.init (cfg : Config) : PassInv cfg Lifecycle.init := by
  constructor <;> simp [Lifecycle.init]

def Action.isPass : Action → Bool
  | .compLoad .. | .compSelect .. | .srcGet .. | .bfLoad .. | .bfSelect .. => true
  | _ => false

theorem passes_untouched {cfg : Config} {s s' : State} {a : Action} (ha : a.isPass = false) (h : step cfg s a = some s') :
    (s'.comp = s.comp ∨ s'.comp = {} ∧ (s'.up .comp).stage = .idle) ∧ (s'.bf = s.bf ∨ s'.bf = {} ∧ (s'.up .bf).stage = .idle)
      ∧ ((s'.up .comp).stage ≠ .idle → (s.up .comp).stage ≠ .idle) ∧ ((s'.up .bf).stage ≠ .idle → (s.up .bf).stage ≠ .idle) := by
  cases a <;> simp only [Action.isPass, Bool.true_eq_false] at ha
  case crash p => cases p <;> simp only [step, crash] at h <;> take_step h <;> simp only [fields] <;> grind
  case mp p call o =>
    cases call <;> simp only [step, mp, mpCreate, mpRecord, mpPart, mpComplete, mpAbort] at h
    all_goals (take_step h <;> simp only [fields] <;> grind)
  case gcAbort o => simp only [step, gcAbort] at h; grind
  case gcDelete o => simp only [step, gcDelete] at h; grind
  all_goals
    simp only [step, archLoad, record, putData, putIndex, getData, getIndex, readBack, publish, published, retire, gcClaim,
      gcForget, gcDefer, gcCrash, compCommit, replaced, bfCommit, lateWrite, leaseAcquire, leaseExpire, leaseRenew,
      leaseRelease] at h
  all_goals (take_step h <;> (try simp only [fields]) <;> grind)

theorem PassInv.frame {cfg : Config} {s s' : State} (h : PassInv cfg s)
    (hc : s'.comp = s.comp ∨ s'.comp = {} ∧ (s'.up .comp).stage = .idle)
    (hb : s'.bf = s.bf ∨ s'.bf = {} ∧ (s'.up .bf).stage = .idle)
    (huc : (s'.up .comp).stage ≠ .idle → (s.up .comp).stage ≠ .idle)
    (hub : (s'.up .bf).stage ≠ .idle → (s.up .bf).stage ≠ .idle) : PassInv cfg s' := by
  have ⟨_, _, _, _, _, _, _, _, _⟩ := h
  constructor <;> grind

theorem sourced {ws : List Window} {p : Window → Bool} (h : (ws.filter p).length = 1) :
    ∃ w ∈ ws, p w = true ∧ ws.filter p = [w] := by
  obtain ⟨w, hw⟩ := List.length_eq_one_iff.1 h
  have : w ∈ ws.filter p := by simp [hw]
  exact ⟨w, (List.mem_filter.1 this).1, (List.mem_filter.1 this).2, hw⟩

theorem PassInv.step {cfg : Config} {s s' : State} {a : Action} (h : PassInv cfg s) (hw : WindowsInv s)
    (hn : s.windows.Nodup) (hs : step cfg s a = some s') : PassInv cfg s' := by
  cases ha : a.isPass with
  | false =>
    obtain ⟨h1, h2, h3, h4⟩ := passes_untouched ha hs
    exact h.frame h1 h2 h3 h4
  | true =>
    have ⟨_, _, _, _, _, _, _, _, _⟩ := h
    cases a <;> simp only [Action.isPass, Bool.false_eq_true] at ha
    case compLoad =>
      simp only [Lifecycle.step, compLoad] at hs
      take_step hs <;> constructor <;> simp only [fields] <;> grind
    case bfLoad =>
      simp only [Lifecycle.step, bfLoad] at hs
      take_step hs <;> constructor <;> simp only [fields] <;> grind
    case srcGet =>
      simp only [Lifecycle.step, srcGet, rep] at hs
      take_step hs <;> constructor <;> (try simp only [fields]) <;> grind
    case bfSelect =>
      simp only [Lifecycle.step, bfSelect] at hs
      have hb := hw.bounds
      have hf := hw.fill
      have hone := @sourced s.windows (fun w => decide (w.lo = s.bf.lo ∧ w.hi = s.bf.hi))
      take_step hs
      constructor <;> (try simp only [fields]) <;> try grind
      intro hph
      split at hph
      · rename_i hc
        obtain ⟨w, hw1, hw2, hw3⟩ := hone hc.2
        simp only [hc, hw3]
        simp at hw2
        refine ⟨⟨?_, ?_, ?_, ?_⟩, ?_⟩ <;> simp <;> grind
      · simp at hph
    case compSelect =>
      have key : ∀ b ∈ candidates cfg s s.comp, bucketWindows cfg s s.comp b ≠ []
          ∧ Span (bucketWindows cfg s s.comp b) (minLo (bucketWindows cfg s s.comp b)) (maxHi (bucketWindows cfg s s.comp b))
          ∧ ∀ v ∈ bucketWindows cfg s s.comp b, v.hi - v.lo
              < maxHi (bucketWindows cfg s s.comp b) - minLo (bucketWindows cfg s s.comp b) := by
        intro b hb
        have h2 : 2 ≤ (bucketWindows cfg s s.comp b).length := by grind [candidates]
        have hne : bucketWindows cfg s s.comp b ≠ [] := by grind
        have hsp := bucket_span hw hne
        exact ⟨hne, hsp, wider hw (List.Pairwise.filter _ hn) (by grind [bucketWindows]) h2 hsp⟩
      simp only [Lifecycle.step, compSelect] at hs
      take_step hs <;> constructor <;> (try simp only [fields]) <;> grind

/-- The stored windows that start in the span of a commit are exactly the
selected ones. -/
theorem sameSet_iff {α : Type} [DecidableEq α] (xs ys : List α) : sameSet xs ys = true ↔ ∀ x, x ∈ xs ↔ x ∈ ys := by
  simp [sameSet]; grind

theorem WindowsInv.init : WindowsInv Lifecycle.init := by
  constructor <;> simp [Lifecycle.init, GenerationCounts]

end Lifecycle
