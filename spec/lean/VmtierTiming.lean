/-!
# The timing contract of vmtier

`docs/design.md` ("Data and time contract") fixes archive age `H`, enforced
lateness `L`, Hot retention `R`, safety margin `s` and window width `w` with

    H > L ≥ 0,  s > 0,  R > H + s + w,
    eligible_end(now) = floor((now - H) / w) * w

and claims that a query vmtier answers never misses an accepted sample:
Cold serves the windows below its coverage end, Hot what it still retains,
and a gap between them is an error. This file proves that claim for the
arithmetic the code performs, over all integers:

* `requiredEnd` is `cold.Reader.RequiredEnd` (and the archiver's
  `eligibleEnd`). Go's `/` truncates toward zero, so it is `Int.tdiv`, not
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

/-- The configuration `archive.Config.validateConfig` and `passConfig`
accept. -/
structure Contract where
  H : Int
  L : Int
  R : Int
  s : Int
  w : Int
  lateness_nonneg : 0 ≤ L
  lateness_lt_age : L < H
  safety_pos : 0 < s
  window_pos : 0 < w
  retention_headroom : H + s + w < R

/-- `cold.Reader.RequiredEnd(now)`: `(now - H) / w * w` with Go's
truncating division. The archiver's `eligibleEnd` is the same expression. -/
def requiredEnd (c : Contract) (now : Int) : Int :=
  Int.tdiv (now - c.H) c.w * c.w

/-- `archive.Config.validateTime(start, end, now)`: the window holds no
sample younger than `H`, and its start is not expired or inside the safety
margin of Hot retention. -/
def timeValid (c : Contract) (start stop now : Int) : Prop :=
  stop ≤ now - c.H ∧ ¬ start ≤ now - c.R + c.s

/-- The coverage check of `cold.Reader.Search` for `[lo, hi]` at `now`, with
committed coverage ending at `cov`: the query fails when it needs an
interval below the required end that Cold has not archived. -/
def gatewayAccepts (c : Contract) (cov lo hi now : Int) : Prop :=
  ¬ (cov < requiredEnd c now ∧ cov ≤ hi ∧ lo < requiredEnd c now)

/-- Truncating division never rounds down by a whole divisor: the required
end trails `now - H` by less than one window, whatever the sign. -/
theorem requiredEnd_gt (c : Contract) (now : Int) :
    now - c.H - c.w < requiredEnd c now := by
  unfold requiredEnd
  have hdecomp := Int.tdiv_mul_add_tmod (now - c.H) c.w
  have hmod := Int.tmod_lt_of_pos (now - c.H) c.window_pos
  generalize Int.tdiv (now - c.H) c.w * c.w = q at *
  omega

/-- Once `now ≥ H`, the required end is at most `now - H`: the gateway never
requires a window that `validateTime` would still refuse as too young. -/
theorem requiredEnd_le (c : Contract) (now : Int) (h : c.H ≤ now) :
    requiredEnd c now ≤ now - c.H := by
  unfold requiredEnd
  have hdecomp := Int.tdiv_mul_add_tmod (now - c.H) c.w
  have hmod := Int.tmod_nonneg c.w (show 0 ≤ now - c.H by omega)
  generalize Int.tdiv (now - c.H) c.w * c.w = q at *
  omega

/-- A window `[start, start + w)` can be archived exactly while
`start + w + H ≤ now < start + R - s`. -/
theorem timeValid_iff (c : Contract) (start now : Int) :
    timeValid c start (start + c.w) now ↔
      start + c.w + c.H ≤ now ∧ now < start + c.R - c.s := by
  unfold timeValid
  omega

/-- That interval is never empty: every window has
`R - H - s - w > 0` milliseconds in which it can be archived. -/
theorem archivable_interval_nonempty (c : Contract) (start : Int) :
    ∃ now, timeValid c start (start + c.w) now := by
  refine ⟨start + c.w + c.H, ?_⟩
  rw [timeValid_iff]
  have := c.retention_headroom
  omega

/-- An attempt checks `validateTime` when it starts exporting at `x1` and
again at `x2 ≥ x1` before publication. Then every sample of the window that
ingress ever accepts (Hot serves it from a time `a ≤ t + L`) was served
before the export began, and Hot still retained it at every instant of the
export: the published window is complete. -/
theorem export_complete (c : Contract) (start x1 x2 t a : Int)
    (h1 : timeValid c start (start + c.w) x1)
    (h2 : timeValid c start (start + c.w) x2)
    (ht : start ≤ t ∧ t < start + c.w)
    (hlate : a ≤ t + c.L) :
    a < x1 ∧ ∀ x, x1 ≤ x → x ≤ x2 → x - c.R < t := by
  unfold timeValid at h1 h2
  have := c.lateness_lt_age
  have := c.safety_pos
  refine ⟨by omega, fun x _ _ => by omega⟩

/-- A query at `now` for `[lo, hi]` that the gateway accepts misses no
accepted sample at or after the coverage start: each one lies below the
coverage end, where Cold serves it, or is younger than `R`, where Hot still
holds it. -/
theorem query_complete (c : Contract) (cov lo hi now t : Int)
    (hacc : gatewayAccepts c cov lo hi now)
    (ht : lo ≤ t ∧ t ≤ hi) :
    t < cov ∨ now - c.R < t := by
  unfold gatewayAccepts at hacc
  have hreq := requiredEnd_gt c now
  have := c.retention_headroom
  have := c.safety_pos
  generalize requiredEnd c now = req at *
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
`retentionBoundary` subtracts. Then every accepted sample at or after the
origin and younger than `C` that an accepted query asks for lies in Cold's
retained range `[start, cov)` or is younger than `R`. Samples older than `C`,
like those before the origin, are outside the guarantee. -/
theorem retention_complete (c : Contract) (C origin start r cov lo hi now t : Int)
    (horigin : 0 ≤ origin)
    (hstart : start = origin ∨
      (origin < retentionBoundary C c.w r ∧ start ≤ retentionBoundary C c.w r ∧ r ≤ now + c.w))
    (hacc : gatewayAccepts c cov lo hi now)
    (ht : lo ≤ t ∧ t ≤ hi) (hold : origin ≤ t) (hyoung : now - C < t) :
    (start ≤ t ∧ t < cov) ∨ now - c.R < t := by
  have hq := query_complete c cov lo hi now t hacc ht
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

/-- The headroom condition is needed: with `R = H + w` (so `R > H + s + w`
fails), a query at `now = 25` with coverage ending at the required end
`10` passes the gateway, yet a sample at `10` is neither below the coverage
end nor younger than `R`: Hot has already dropped it. -/
example :
    let H := 10; let w := 10; let R := 15
    let now := 25; let cov := Int.tdiv (now - H) w * w; let t := 10
    ¬ (cov < Int.tdiv (now - H) w * w ∧ cov ≤ t ∧ t < Int.tdiv (now - H) w * w) ∧
      ¬ (t < cov ∨ now - R < t) := by
  decide

end VmtierTiming
