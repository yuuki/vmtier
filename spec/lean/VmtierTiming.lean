/-!
# The timing contract of vmtier

`docs/design.md` ("Data and time contract") fixes archive age `H`, enforced
lateness `L`, Hot retention `R`, safety margin `s`, window width `w` and
publication allowance `G` (ADR 0039, zero by default) with

    H > L ≥ 0,  G ≥ 0,  s > 0,  R > H + G + s + w,
    eligible_end(now) = floor((now - H) / w) * w
    required_end(now) = floor((now - H - G) / w) * w

The archiver may publish a window from the time it is eligible. Queries need
it in Cold only once it is required; until then Hot answers for it.

This file proves the absence of a retention gap over integer timestamps.
A sample can be accepted before it becomes searchable. Returning it from
Hot also requires that it was searchable by the query time (ADR 0010).
All query times and searchability bounds must use the same clock.

* `requiredEnd` is `cold.Reader.RequiredEnd`, and `eligibleEnd` is
  `cold.Reader.EligibleEnd` and the archiver's `eligibleEnd`. Go's `/` truncates toward zero, so it is `Int.tdiv`, not
  Lean's `/`.
* `timeValid` is `archive.Config.validateTime`, which the archiver checks
  before export and again before publication.
* `gatewayAccepts` is the coverage check of `cold.Reader.Search`.

What is assumed, not proved: Hot retains every sample younger than `R`;
ingress enforces `L`, measured until Hot serves the sample on the archiver's
clock; export plus oracle verification return exactly the samples Hot
serves; compaction preserves exact sample contents across merged spans and
`Select` returns spans straddling query boundaries; and the catalog's
coverage is partitioned contiguously from `start` to `cov` by disjoint
spans (checked by `spec/VmtierPublication.tla`).
All quantities are UTC milliseconds.
-/

namespace VmtierTiming

/-- Separate the basic timing parameters from the stronger archive policy
so the query bound can be checked independently. -/
structure Timing where
  H : Int
  L : Int
  R : Int
  s : Int
  w : Int
  G : Int
  lateness_nonneg : 0 ≤ L
  lateness_lt_age : L < H
  safety_pos : 0 < s
  window_pos : 0 < w
  allowance_nonneg : 0 ≤ G

/-- The full policy enforced by the archiver. -/
structure Contract extends Timing where
  retention_headroom : H + G + s + w < R

/-- `cold.Reader.RequiredEnd(now)`: `(now - H - G) / w * w` with Go's
truncating division. -/
def requiredEnd (c : Timing) (now : Int) : Int :=
  Int.tdiv (now - c.H - c.G) c.w * c.w

/-- The archiver's `eligibleEnd` and `cold.Reader.EligibleEnd(now)`:
`(now - H) / w * w`, the end of the newest window that can be published. -/
def eligibleEnd (c : Timing) (now : Int) : Int :=
  Int.tdiv (now - c.H) c.w * c.w

/-- `archive.Config.validateTime(start, end, now)`: the window holds no
sample younger than `H`, and its start is not expired or inside the safety
margin of Hot retention. -/
def timeValid (c : Timing) (start stop now : Int) : Prop :=
  stop ≤ now - c.H ∧ ¬ start ≤ now - c.R + c.s

/-- The coverage check of `cold.Reader.Search` for `[lo, hi]` at `now`, with
committed coverage ending at `cov`: the query fails when it needs an
interval below the required end that Cold has not archived. -/
def gatewayAccepts (c : Timing) (cov lo hi now : Int) : Prop :=
  ¬ (cov < requiredEnd c now ∧ cov ≤ hi ∧ lo < requiredEnd c now)

/-- Truncating division never rounds down by a whole divisor: the required
end trails `now - H - G` by less than one window, whatever the sign. -/
theorem requiredEnd_gt (c : Timing) (now : Int) :
    now - c.H - c.G - c.w < requiredEnd c now := by
  unfold requiredEnd
  have hdecomp := Int.tdiv_mul_add_tmod (now - c.H - c.G) c.w
  have hmod := Int.tmod_lt_of_pos (now - c.H - c.G) c.window_pos
  generalize Int.tdiv (now - c.H - c.G) c.w * c.w = q at *
  omega

/-- Once `now ≥ H`, the eligible end is at most `now - H`: the archiver
never selects a window that `validateTime` would refuse as too young. -/
theorem eligibleEnd_le (c : Timing) (now : Int) (h : c.H ≤ now) :
    eligibleEnd c now ≤ now - c.H := by
  unfold eligibleEnd
  have hdecomp := Int.tdiv_mul_add_tmod (now - c.H) c.w
  have hmod := Int.tmod_nonneg c.w (show 0 ≤ now - c.H by omega)
  generalize Int.tdiv (now - c.H) c.w * c.w = q at *
  omega

/-- Once `now ≥ H + G`, the required end is at most `now - H - G`: a window
that queries require has been eligible for at least `G`. In particular the
gateway never requires a window that `validateTime` would refuse as too
young. -/
theorem requiredEnd_le (c : Timing) (now : Int) (h : c.H + c.G ≤ now) :
    requiredEnd c now ≤ now - c.H - c.G := by
  unfold requiredEnd
  have hdecomp := Int.tdiv_mul_add_tmod (now - c.H - c.G) c.w
  have hmod := Int.tmod_nonneg c.w (show 0 ≤ now - c.H - c.G by omega)
  generalize Int.tdiv (now - c.H - c.G) c.w * c.w = q at *
  omega

/-- With no allowance the two ends are the same: the default keeps the
contract that existed before the allowance. -/
theorem requiredEnd_eq_eligibleEnd (c : Timing) (now : Int) (h : c.G = 0) :
    requiredEnd c now = eligibleEnd c now := by
  unfold requiredEnd eligibleEnd
  rw [h, Int.sub_zero]

/-- A window `[start, start + w)` can be archived exactly while
`start + w + H ≤ now < start + R - s`. -/
theorem timeValid_iff (c : Timing) (start now : Int) :
    timeValid c start (start + c.w) now ↔
      start + c.w + c.H ≤ now ∧ now < start + c.R - c.s := by
  unfold timeValid
  omega

/-- That interval is never empty: every window has
`R - H - s - w > 0` milliseconds in which it can be archived. -/
theorem archivable_interval_nonempty (c : Contract) (start : Int) :
    ∃ now, timeValid c.toTiming start (start + c.w) now := by
  refine ⟨start + c.w + c.H, ?_⟩
  rw [timeValid_iff]
  have := c.retention_headroom
  have := c.allowance_nonneg
  omega

/-- A window that no accepted query requires yet can still be published for
some time after the allowance has passed: `requiredEnd_le` shows that nothing
requires it for `G` milliseconds from `start + w + H`, and at the end of that
time `validateTime` still accepts it. -/
theorem archivable_after_allowance (c : Contract) (start : Int) :
    timeValid c.toTiming start (start + c.w) (start + c.w + c.H + c.G) := by
  rw [timeValid_iff]
  have := c.retention_headroom
  have := c.allowance_nonneg
  omega

/-- An attempt checks `validateTime` when it starts exporting at `x1` and
again at `x2 ≥ x1` before publication. Then every sample of the window that
ingress ever accepts (Hot serves it from a time `a ≤ t + L`) was served
before the export began, and Hot still retained it at every instant of the
export: the published window is complete. -/
theorem export_complete (c : Timing) (start x1 x2 t a : Int)
    (h1 : timeValid c start (start + c.w) x1)
    (h2 : timeValid c start (start + c.w) x2)
    (ht : start ≤ t ∧ t < start + c.w)
    (hlate : a ≤ t + c.L) :
    a < x1 ∧ ∀ x, x1 ≤ x → x ≤ x2 → x - c.R < t := by
  unfold timeValid at h1 h2
  have := c.lateness_lt_age
  have := c.safety_pos
  refine ⟨by omega, fun x _ _ => by omega⟩

/-- An accepted range contains no timestamp between the Cold coverage end
and the start of Hot retention. Equality R = H + G + w suffices because the
rounding error is strictly less than w. -/
theorem query_no_gap (c : Timing) (cov lo hi now t : Int)
    (hroom : c.H + c.G + c.w ≤ c.R)
    (hacc : gatewayAccepts c cov lo hi now)
    (ht : lo ≤ t ∧ t ≤ hi) :
    t < cov ∨ now - c.R < t := by
  unfold gatewayAccepts at hacc
  have hreq := requiredEnd_gt c now
  generalize requiredEnd c now = req at *
  omega

/-- Hot applies its retention with its own clock, when it runs its part of
the query. Under the full policy the safety margin covers that: the range has
no gap if Hot's time is at most `s` ahead of the time of the coverage check. -/
theorem query_no_gap_with_delay (c : Contract) (cov lo hi now hotNow t : Int)
    (hdelay : hotNow ≤ now + c.s)
    (hacc : gatewayAccepts c.toTiming cov lo hi now)
    (ht : lo ≤ t ∧ t ≤ hi) :
    t < cov ∨ hotNow - c.R < t := by
  unfold gatewayAccepts at hacc
  have hreq := requiredEnd_gt c.toTiming now
  have := c.retention_headroom
  generalize requiredEnd c.toTiming now = req at *
  omega

/-- For a sample searchable from time a, the Hot alternative requires
both visibility and retention. The Cold alternative still needs a lower
bound on the retained range, supplied by retention_complete. -/
theorem query_complete (c : Timing) (cov lo hi now t a : Int)
    (hroom : c.H + c.G + c.w ≤ c.R)
    (hacc : gatewayAccepts c cov lo hi now)
    (ht : lo ≤ t ∧ t ≤ hi) (hvisible : a ≤ now) :
    t < cov ∨ (a ≤ now ∧ now - c.R < t) := by
  have := query_no_gap c cov lo hi now t hroom hacc ht
  omega

/-- `catalog.RetentionBoundary(now, C, w)`: `(now - C) / w * w - w` with Go's
truncating division, on the catalog's clock. `RetireWindows` retires the
windows that end at or before it, and runs only once it exceeds the coverage
origin; a retirement then moves the stream's start to at most this boundary.
The window subtracted at the end is a margin for clock skew, see
`retention_complete`. -/
def retentionBoundary (C w now : Int) : Int :=
  Int.tdiv (now - C) w * w - w

/-- A retirement that runs (its boundary exceeds a nonnegative origin) never
retires a window that is younger than `C` plus one window at the time it
runs. -/
theorem retentionBoundary_le (C w now origin : Int) (hw : 0 < w)
    (horigin : 0 ≤ origin) (hpast : origin < retentionBoundary C w now) :
    retentionBoundary C w now ≤ now - C - w := by
  unfold retentionBoundary at *
  by_cases hx : 0 ≤ now - C
  · have hdecomp := Int.tdiv_mul_add_tmod (now - C) w
    have hmod := Int.tmod_nonneg w hx
    generalize Int.tdiv (now - C) w * w = q at *
    omega
  · -- A negative dividend truncates to a quotient of at most zero, so the
    -- boundary cannot exceed the origin.
    have hneg : Int.tdiv (now - C) w ≤ 0 := by
      have := Int.neg_tdiv (-(now - C)) w
      rw [Int.neg_neg] at this
      have := Int.tdiv_nonneg (show 0 ≤ -(now - C) by omega) (Int.le_of_lt hw)
      omega
    have := Int.mul_nonpos_of_nonpos_of_nonneg hneg (Int.le_of_lt hw)
    omega

/-- Cold retention never takes a sample a query still needs, for any
retention `C`. A stream starts at its origin (the coverage origin, or a later
one for a stream added with `catalog-add-streams`), or, after a retirement at
catalog time `r`, at most at that retirement's boundary. The gateway checks
coverage with its own clock `now`; the catalog's clock at the retirement may
run ahead of it by at most one window (`r ≤ now + w`), the margin that
`retentionBoundary` subtracts. Consider a sample in an accepted query at or
after the origin, younger than `C` and already searchable by `now`. It lies
in Cold's retained range `[start, cov)` or is visible within Hot retention. -/
theorem retention_complete (c : Contract) (C origin start r cov lo hi now t a : Int)
    (horigin : 0 ≤ origin)
    (hstart : start = origin ∨
      (origin < retentionBoundary C c.w r ∧ start ≤ retentionBoundary C c.w r ∧ r ≤ now + c.w))
    (hacc : gatewayAccepts c.toTiming cov lo hi now)
    (ht : lo ≤ t ∧ t ≤ hi) (hold : origin ≤ t) (hyoung : now - C < t)
    (hvisible : a ≤ now) :
    (start ≤ t ∧ t < cov) ∨ (a ≤ now ∧ now - c.R < t) := by
  have hroom : c.H + c.G + c.w ≤ c.R := by
    have := c.retention_headroom
    have := c.safety_pos
    omega
  have hq := query_complete c.toTiming cov lo hi now t a hroom hacc ht hvisible
  rcases hstart with h | ⟨hpast, hle, hr⟩
  · omega
  · have := retentionBoundary_le C c.w r origin c.window_pos horigin hpast
    omega

/-- The skew bound is needed: with `R = 100`, `C = 200` and `w = 10`, a
retirement on a catalog clock `r = 1050`, more than a window ahead of the
gateway's `now = 1000`, moves the start to `840`. A sample at `810` is younger
than `C` at the gateway, yet it is neither in Cold's retained range nor
younger than `R`. -/
example :
    let C := 200; let w := 10; let R := 100; let now := 1000; let r := 1050
    let start : Int := Int.tdiv (r - C) w * w - w
    let t := 810
    ¬ (r ≤ now + w) ∧ now - C < t ∧ ¬ (start ≤ t) ∧ ¬ (now - R < t) := by
  decide

/-- Dropping the visibility premise would let an accepted write at t = 104
stand in for a sample first searchable at 109. This obeys the full policy
and lateness bound, yet the query at 105 cannot see it. -/
example :
    let c : Contract := ⟨⟨10, 5, 30, 1, 10, 0, by decide, by decide, by decide, by decide, by decide⟩, by decide⟩
    let t := 104; let a := 109; let now := 105; let cov := 90
    t ≤ now ∧ a ≤ t + c.L ∧ gatewayAccepts c.toTiming cov t t now ∧
      now - c.R < t ∧ ¬ (t < cov ∨ (a ≤ now ∧ now - c.R < t)) := by
  unfold gatewayAccepts
  decide

/-- At equality the query bound holds even though there is no time to
archive a window. Keep both claims linked to the same parameters. -/
example (c : Timing) (heq : c.R = c.H + c.G + c.w) (hzero : c.G = 0) (start cov lo hi now t : Int)
    (hacc : gatewayAccepts c cov lo hi now) (ht : lo ≤ t ∧ t ≤ hi) :
    (t < cov ∨ now - c.R < t) ∧ ¬ ∃ x, timeValid c start (start + c.w) x := by
  refine ⟨query_no_gap c cov lo hi now t (by omega) hacc ht, ?_⟩
  rintro ⟨x, hx⟩
  rw [timeValid_iff] at hx
  have := c.safety_pos
  omega

/-- One millisecond below the query bound (R = H + w - 1), the coverage
check accepts t = 10 at now = 29, just as Hot drops it. -/
example :
    let c : Timing := ⟨10, 5, 19, 1, 10, 0, by decide, by decide, by decide, by decide, by decide⟩
    let t := 10; let now := 29; let cov := 10
    c.R = c.H + c.w - 1 ∧ gatewayAccepts c cov t t now ∧
      ¬ (t < cov ∨ now - c.R < t) := by
  unfold gatewayAccepts
  decide

/-- The allowance must be part of the retention bound. With `G = 5` and
`R = H + w`, which is enough without an allowance, the coverage check accepts
t = 10 at now = 32 although Hot has dropped it. -/
example :
    let c : Timing := ⟨10, 5, 20, 1, 10, 5, by decide, by decide, by decide, by decide, by decide⟩
    let t := 10; let now := 32; let cov := 10
    c.R = c.H + c.w ∧ gatewayAccepts c cov t t now ∧
      ¬ (t < cov ∨ now - c.R < t) := by
  unfold gatewayAccepts
  decide

end VmtierTiming
