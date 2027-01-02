import Lifecycle.Proofs.Immutable
import Lifecycle.Proofs.Fencing
import Lifecycle.Proofs.Progress

/-!
# What is proved

Every theorem is about `step` of `Lifecycle/Model.lean`, for every number of
windows, attempts, keys, archivers, crashes, lost replies and collector
passes, every size of a bucket and of a claim, and every choice of the parts
that run (compaction, backfill, retention, multipart uploads, the lease).
The one condition is `cfg.Implementation`: the mechanisms of the code are
present. `Lifecycle/Counterexamples.lean` shows that they are needed, and
`Lifecycle/Witnesses.lean` that the conditions can be met.

A theorem about the model is not a theorem about the Go code. What links the
two is the replay of recorded runs (`docs/lean-verification.md`).
-/

namespace Lifecycle

variable {cfg : Config} {s s' : State} {a : Action}

/-! ## Every reachable state -/

/-- S-OBJ-1 -/
theorem PublishedObjectsDurable.holds (I : cfg.Implementation) (h : Reachable cfg s) : PublishedObjectsDurable s := by
  have hp := (Inv.reachable I h).objects.published
  intro k hk
  obtain ⟨w, hw, hkw⟩ := List.mem_flatMap.1 hk
  exact (hp w hw k hkw).1

/-- S-OBJ-2 -/
theorem PublishedKeysUnrecorded.holds (I : cfg.Implementation) (h : Reachable cfg s) : PublishedKeysUnrecorded s := by
  have hp := (Inv.reachable I h).objects.published
  intro k hk
  obtain ⟨w, hw, hkw⟩ := List.mem_flatMap.1 hk
  exact (hp w hw k hkw).2.1

/-- S-OBJ-3 -/
theorem StoredObjectsAccounted.holds (I : cfg.Implementation) (h : Reachable cfg s) : StoredObjectsAccounted s :=
  (Inv.reachable I h).objects.accounted

/-- S-OBJ-5 -/
theorem MultipartUploadsAccounted.holds (I : cfg.Implementation) (h : Reachable cfg s) : MultipartUploadsAccounted s :=
  (Inv.reachable I h).objects.parts

/-- S-OBJ-6 -/
theorem CollectedUploadsLeaveNothing.holds (I : cfg.Implementation) (h : Reachable cfg s) :
    CollectedUploadsLeaveNothing cfg s :=
  (Inv.reachable I h).objects.collected

/-- S-GC-1 -/
theorem CollectorSparesPublished.holds (I : cfg.Implementation) (h : Reachable cfg s) : CollectorSparesPublished s := by
  have hi := (Inv.reachable I h).objects
  intro k hk hpub
  by_cases hd : s.gc.phase = .deleting
  · have h1 := hi.gc_claimed (by simp [Gc.holds, hd]) k (.inl hk)
    have h2 := PublishedKeysUnrecorded.holds I h k hpub
    simp [h1] at h2
  · simp [hi.gc_empty hd] at hk

/-- S-COV-1 -/
theorem CoverageContiguous.holds (I : cfg.Implementation) (h : Reachable cfg s) : CoverageContiguous s :=
  have hi := Inv.reachable I h
  coverageContiguous hi.windows hi.attempts.nodup

/-- S-COV-2 -/
theorem GenerationCounts.holds (I : cfg.Implementation) (h : Reachable cfg s) : GenerationCounts s :=
  (Inv.reachable I h).windows.generation

/-- S-LEASE-2 -/
theorem TokensUnique.holds (I : cfg.Implementation) (h : Reachable cfg s) : TokensUnique s :=
  (Inv.reachable I h).lease.unique

/-! ## Every step from a reachable state -/

/-- S-OBJ-4 -/
theorem ReferencedObjectsImmutable.holds (I : cfg.Implementation) (h : Reachable cfg s) (hs : step cfg s a = some s') :
    ReferencedObjectsImmutable s s' :=
  referencedObjectsImmutable I (Inv.reachable I h) hs

/-- S-COV-3 -/
theorem WindowsAppendOnly.holds (I : cfg.Implementation) (h : Reachable cfg s) (hs : step cfg s a = some s') :
    WindowsAppendOnly cfg s s' :=
  have hi := Inv.reachable I h
  windowsAppendOnly (commit_of_step I hi.passes hs)

/-- S-COV-4 -/
theorem ReplacementsKeepSamples.holds (I : cfg.Implementation) (h : Reachable cfg s) (hs : step cfg s a = some s') :
    ReplacementsKeepSamples s s' :=
  have hi := Inv.reachable I h
  replacementsKeepSamples hi.windows (commit_of_step I hi.passes hs)

/-- S-LEASE-1 -/
theorem MonotoneFencing.holds (I : cfg.Implementation) (h : Reachable cfg s) (hs : step cfg s a = some s') :
    MonotoneFencing cfg s a s' :=
  monotoneFencing I (Inv.reachable I h).lease hs

/-- S-LEASE-3 -/
theorem CommitsUnderLease.holds (I : cfg.Implementation) (hs : step cfg s a = some s') : CommitsUnderLease cfg s a s' :=
  commitsUnderLease I hs

/-- S-LEASE-4 -/
theorem LeaseExclusive.holds (I : cfg.Implementation) (h : Reachable cfg s) (hs : step cfg s a = some s') :
    LeaseExclusive s a s' :=
  leaseExclusive I (Inv.reachable I h).lease hs

/-! ## Every run -/

/-- S-LEASE-1 without the history variable of the model: in the order of the
commits of any run, the fencing tokens never decrease. -/
theorem commitTokens_sorted (I : cfg.Implementation) (hl : cfg.lease = true) (as : List Action) :
    (commitTokens cfg init as).Pairwise (· ≤ ·) :=
  (commitTokens_step I hl (.init cfg) as).1

/-- No reachable state is a dead end: with at most one crash and then calls
that succeed, an archiver publishes the next window. This says that it is
possible, not that it happens; L-ARCH-1 stays a tested property. -/
theorem next_window_publishable (I : cfg.Implementation) (hl : cfg.lease = false) (h : Reachable cfg s) (a : Nat) :
    ∃ as s', run cfg s as = some s' ∧ s'.coverage = s.coverage + 1 :=
  can_publish_next I hl h a

end Lifecycle
