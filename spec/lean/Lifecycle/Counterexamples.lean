import Lifecycle.Check.Instance

/-!
# Every mechanism is needed

Each theorem names a variant of the configuration that lacks one mechanism
of the code, and a run of it that breaks a property of
`Lifecycle/Properties.lean`. The kernel evaluates the run with the same
`step` that the theorems are about. So a property here is one that can fail,
and the proofs need the mechanism.

`lake exe lifecycle find INSTANCE PROPERTY --lean` found the runs; they are
the shortest ones within the bounds of the instance.
-/

namespace Lifecycle

/-- A run of `cfg` whose last step breaks `P`. -/
def Breaks (cfg : Config) (P : Config → State → Action → State → Prop) : Prop :=
  ∃ s a s', Reachable cfg s ∧ step cfg s a = some s' ∧ ¬P cfg s a s'

/-- The last step of a run passes `test`. -/
def endsIn (cfg : Config) (test : Config → State → Action → State → Bool) (s : State) : List Action → Bool
  | [] => false
  | [a] => match step cfg s a with | some s' => test cfg s a s' | none => false
  | a :: as => match step cfg s a with | some s' => endsIn cfg test s' as | none => false

theorem endsIn_reachable {cfg : Config} {test : Config → State → Action → State → Bool} {s : State} {as : List Action}
    (hs : Reachable cfg s) (h : endsIn cfg test s as = true) :
    ∃ s a s', Reachable cfg s ∧ step cfg s a = some s' ∧ test cfg s a s' = true := by
  induction as generalizing s with
  | nil => simp [endsIn] at h
  | cons a as ih =>
    cases hst : step cfg s a with
    | none => cases as <;> simp [endsIn, hst] at h
    | some s' =>
      cases as with
      | nil => exact ⟨s, a, s', hs, hst, by simpa [endsIn, hst] using h⟩
      | cons b as => exact ih (.step hs hst) (by simpa [endsIn, hst] using h)

theorem Breaks.of {cfg : Config} {P : Config → State → Action → State → Prop}
    {test : Config → State → Action → State → Bool} (sound : ∀ cfg s a s', test cfg s a s' = true → ¬P cfg s a s')
    (as : List Action) (h : endsIn cfg test init as = true) : Breaks cfg P := by
  obtain ⟨s, a, s', h1, h2, h3⟩ := endsIn_reachable .init h
  exact ⟨s, a, s', h1, h2, sound _ _ _ _ h3⟩

/-! ## Why a failed test refutes the property

The tests look at the keys of the attempts taken. A property of all keys
fails when it fails for one of them. -/

section

open Check
set_option linter.unusedVariables false

theorem publishedObjectsDurable_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (!decide (PublishedObjectsDurable s')) = true → ¬PublishedObjectsDurable s' := by simp

theorem publishedKeysUnrecorded_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (!decide (PublishedKeysUnrecorded s')) = true → ¬PublishedKeysUnrecorded s' := by simp

theorem collectorSparesPublished_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (!decide (CollectorSparesPublished s')) = true → ¬CollectorSparesPublished s' := by simp

theorem generationCounts_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (!decide (GenerationCounts s')) = true → ¬GenerationCounts s' := by simp

theorem tokensUnique_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (!decide (TokensUnique s')) = true → ¬TokensUnique s' := by simp

theorem windowsAppendOnly_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (!decide (WindowsAppendOnly cfg s s')) = true → ¬WindowsAppendOnly cfg s s' := by simp

theorem referencedObjectsImmutable_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (!decide (ReferencedObjectsImmutable s s')) = true → ¬ReferencedObjectsImmutable s s' := by simp

theorem replacementsKeepSamples_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (!decide (ReplacementsKeepSamples s s')) = true → ¬ReplacementsKeepSamples s s' := by simp

theorem any_fails {P : Nat → Prop} [DecidablePred P] {ks : List Nat} (h : (ks.any fun k => !decide (P k)) = true) :
    ¬∀ k, P k := by
  simp only [List.any_eq_true, Bool.not_eq_true', decide_eq_false_iff_not] at h
  obtain ⟨k, _, hk⟩ := h
  exact fun hall => hk (hall k)

theorem storedObjectsAccounted_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    ((allKeys s').any fun k => !decide (AccountedAt s' k)) = true → ¬StoredObjectsAccounted s' := any_fails

theorem multipartUploadsAccounted_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    ((allKeys s').any fun k => !decide (UploadAccountedAt s' k)) = true → ¬MultipartUploadsAccounted s' := any_fails

theorem collectedUploadsLeaveNothing_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (cfg.multipart && (allKeys s').any fun k => !decide (NothingLeftAt s' k)) = true → ¬CollectedUploadsLeaveNothing cfg s' := by
  intro h hall
  simp only [Bool.and_eq_true] at h
  exact any_fails h.2 (hall h.1)

/-- The coverage is not partitioned: some base window is not covered once. -/
theorem coverageContiguous_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    ((List.range (s'.coverage + 1)).any fun i => !decide (CoveredOnceAt s' i)) = true → ¬CoverageContiguous s' :=
  fun h hc => any_fails h hc.2.2

theorem monotoneFencing_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (cfg.lease && match commitOf s a s' with | some c => decide (c.2 < s.ghost.maxToken) | none => false) = true →
      ¬MonotoneFencing cfg s a s' := by
  intro h hm
  simp only [Bool.and_eq_true] at h
  split at h
  · rename_i c hc
    have := hm h.1 c hc
    simp at h
    omega
  · simp at h

theorem commitsUnderLease_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (cfg.lease && match commitOf s a s' with
      | some c => !decide (s.lease = { owner := c.1, token := c.2, live := true })
      | none => false) = true → ¬CommitsUnderLease cfg s a s' := by
  intro h hm
  simp only [Bool.and_eq_true] at h
  split at h
  · rename_i c hc
    have := hm h.1 c hc
    simp [this] at h
  · simp at h

/-- A live lease changed its owner. -/
theorem leaseExclusive_fails (cfg : Config) (s : State) (a : Action) (s' : State) :
    (s.lease.live && s'.lease.live && decide (s'.lease ≠ s.lease)) = true → ¬LeaseExclusive s a s' := by
  intro h hx
  simp only [Bool.and_eq_true, decide_eq_true_eq] at h
  rcases hx.1 h.1.1 h.2 with ⟨_, e⟩ | ⟨_, e⟩ <;> simp [e] at h

end

/-! ## The variants -/

/-- Keys derived from the window instead of a fresh nonce, and a record that
does not refuse a known key (VmtierPublication_ReusedKeys.cfg has no
ledger): two archivers take the same window, one publishes it, and the
upload of the other overwrites the published objects. No collector and no
retention, so that this is the only way to the violation. The Go mutant
reuse-attempt-keys keeps the refusal of the catalog: there the second
attempt of a window fails at its record. -/
theorem reused_keys_PublishedObjectsDurable :
    Breaks { freshKeys := false, recordRefusesKnown := false }
      (fun _ _ _ s' => PublishedObjectsDurable s') :=
  .of publishedObjectsDurable_fails
     [.archLoad 1 .ok, .archLoad 2 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .record (.arch 2) .ok,
      .putData (.arch 2) .torn] (by decide +kernel)

theorem reused_keys_ReferencedObjectsImmutable :
    Breaks { freshKeys := false, recordRefusesKnown := false }
      (fun _ s _ s' => ReferencedObjectsImmutable s s') :=
  .of referencedObjectsImmutable_fails
     [.archLoad 1 .ok, .archLoad 2 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .record (.arch 2) .ok,
      .putData (.arch 2) .torn] (by decide +kernel)

/-- A retirement that removes the objects of its window in the same step: no
published object is ever damaged, so PublishedObjectsDurable holds, and
the objects change in the step in which their keys leave the catalog. -/
theorem retire_deletes_objects :
    Breaks { retain := true, retireKeepsObjects := false }
      (fun _ s _ s' => ReferencedObjectsImmutable s s') :=
  .of referencedObjectsImmutable_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .retire] (by decide +kernel)

/-- Publication without the read back: a torn upload is published. -/
theorem no_read_back :
    Breaks { retain := true, readBack := false }
      (fun _ _ _ s' => PublishedObjectsDurable s') :=
  .of publishedObjectsDurable_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .torn,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok] (by decide +kernel)

/-- Keys recorded after their uploads: a crash in between leaves an object
that no ledger record names. -/
theorem record_after_put :
    Breaks { retain := true, recordBeforePut := false }
      (fun _ _ _ s' => StoredObjectsAccounted s') :=
  .of storedObjectsAccounted_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok] (by decide +kernel)

/-- A claim that leaves its keys pending: the collector deletes the objects of
an attempt that then publishes. -/
theorem claim_without_mark_PublishedObjectsDurable :
    Breaks { retain := true, claimMarks := false }
      (fun _ _ _ s' => PublishedObjectsDurable s') :=
  .of publishedObjectsDurable_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .gcClaim 1 .ok, .publish 1 .ok, .gcDelete .ok] (by decide +kernel)

theorem claim_without_mark_CollectorSparesPublished :
    Breaks { retain := true, claimMarks := false }
      (fun _ _ _ s' => CollectorSparesPublished s') :=
  .of collectorSparesPublished_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .gcClaim 1 .ok, .publish 1 .ok] (by decide +kernel)

/-- Publication that accepts a ledger record in any state: an attempt whose
keys the collector has claimed publishes, and the collector then deletes
its objects. -/
theorem publish_claimed_keys :
    Breaks { retain := true, requirePending := false }
      (fun _ _ _ s' => PublishedObjectsDurable s') :=
  .of publishedObjectsDurable_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .gcClaim 1 .ok, .publish 1 .ok, .gcDelete .ok] (by decide +kernel)

/-- Publication that leaves the ledger records: the keys stay pending after
they are published, and only the claim's own check keeps the collector
from them. -/
theorem publish_keeps_records :
    Breaks { retain := true, consumePending := false }
      (fun _ _ _ s' => PublishedKeysUnrecorded s') :=
  .of publishedKeysUnrecorded_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok] (by decide +kernel)

/-- The same without the claim's check: the collector deletes published objects. -/
theorem publish_keeps_records_unchecked :
    Breaks { retain := true, consumePending := false, claimRefusesPublished := false }
      (fun _ _ _ s' => PublishedObjectsDurable s') :=
  .of publishedObjectsDurable_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .gcClaim 1 .ok, .gcDelete .ok] (by decide +kernel)

/-- Publication without the generation and coverage check: an archiver that
read the catalog before another one published and the window was retired
publishes the window again. -/
theorem no_generation_check :
    Breaks { retain := true, checkGeneration := false }
      (fun _ _ _ s' => CoverageContiguous s') :=
  .of coverageContiguous_fails
     [.archLoad 1 .ok, .archLoad 2 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .record (.arch 2) .ok,
      .putData (.arch 2) .ok, .putIndex (.arch 2) .ok, .getData (.arch 2) .ok, .getIndex (.arch 2) .ok, .retire,
      .publish 2 .ok] (by decide +kernel)

/-- A collector that forgets every claimed key, deleted or not: an object whose
deletion failed stays without a record. -/
theorem forget_undeleted :
    Breaks { retain := true, forgetOnlyDeleted := false }
      (fun _ _ _ s' => StoredObjectsAccounted s') :=
  .of storedObjectsAccounted_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .gcClaim 1 .ok, .gcDelete .ok,
      .gcDelete .fail, .gcForget .ok] (by decide +kernel)

/-- A retirement that records nothing: the objects of the retired window stay
without a record. -/
theorem retire_unrecorded :
    Breaks { retain := true, retireRecords := false }
      (fun _ _ _ s' => StoredObjectsAccounted s') :=
  .of storedObjectsAccounted_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .retire] (by decide +kernel)

/-- A compaction that does not record the superseded keys: the objects of the
two source windows stay without a record (VmtierPublication_CompactUnrecorded.cfg). -/
theorem compact_unrecorded :
    Breaks { compact := true, replaceRecords := false }
      (fun _ _ _ s' => StoredObjectsAccounted s') :=
  .of storedObjectsAccounted_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok,
      .putData (.arch 1) .ok, .putIndex (.arch 1) .ok, .getData (.arch 1) .ok, .getIndex (.arch 1) .ok,
      .publish 1 .ok, .compLoad 0 .ok, .compSelect .ok, .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok,
      .srcGet .comp .ok, .record .comp .ok, .putData .comp .ok, .putIndex .comp .ok, .getData .comp .ok,
      .getIndex .comp .ok, .compCommit .ok] (by decide +kernel)

/-- A backfill that does not record the superseded keys: the objects of the
replaced window stay without a record (VmtierPublication_BackfillUnrecorded.cfg). -/
theorem backfill_unrecorded :
    Breaks { backfill := true, replaceRecords := false }
      (fun _ _ _ s' => StoredObjectsAccounted s') :=
  .of storedObjectsAccounted_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .bfLoad 0 1 .ok, .bfSelect .ok,
      .srcGet .bf .ok, .lateWrite 0, .srcGet .bf .ok, .record .bf .ok, .putData .bf .ok, .putIndex .bf .ok,
      .getData .bf .ok, .getIndex .bf .ok, .bfCommit .ok] (by decide +kernel)

/-- A replacement that neither requires nor consumes the pending records of its
new keys: the keys of the compacted span stay pending after they are
published. -/
theorem replace_keeps_records :
    Breaks { compact := true, replaceConsumes := false }
      (fun _ _ _ s' => PublishedKeysUnrecorded s') :=
  .of publishedKeysUnrecorded_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok,
      .putData (.arch 1) .ok, .putIndex (.arch 1) .ok, .getData (.arch 1) .ok, .getIndex (.arch 1) .ok,
      .publish 1 .ok, .compLoad 0 .ok, .compSelect .ok, .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok,
      .srcGet .comp .ok, .record .comp .ok, .putData .comp .ok, .putIndex .comp .ok, .getData .comp .ok,
      .getIndex .comp .ok, .compCommit .ok] (by decide +kernel)

/-- A backfill that accepts any stored window that starts in its range: after
a compaction merged its window into a span, it replaces the span by a
window of the old, narrower bounds. -/
theorem backfill_changes_bounds_WindowsAppendOnly :
    Breaks { compact := true, backfill := true, backfillMatches := false }
      (fun cfg s _ s' => WindowsAppendOnly cfg s s') :=
  .of windowsAppendOnly_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok,
      .putData (.arch 1) .ok, .putIndex (.arch 1) .ok, .getData (.arch 1) .ok, .getIndex (.arch 1) .ok,
      .publish 1 .ok, .compLoad 0 .ok, .compSelect .ok, .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok,
      .srcGet .comp .ok, .record .comp .ok, .putData .comp .ok, .putIndex .comp .ok, .getData .comp .ok,
      .getIndex .comp .ok, .bfLoad 0 1 .ok, .bfSelect .ok, .compCommit .ok, .srcGet .bf .ok, .lateWrite 0,
      .srcGet .bf .ok, .record .bf .ok, .putData .bf .ok, .putIndex .bf .ok, .getData .bf .ok, .getIndex .bf .ok,
      .bfCommit .ok] (by decide +kernel)

theorem backfill_changes_bounds_CoverageContiguous :
    Breaks { compact := true, backfill := true, backfillMatches := false }
      (fun _ _ _ s' => CoverageContiguous s') :=
  .of coverageContiguous_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok,
      .putData (.arch 1) .ok, .putIndex (.arch 1) .ok, .getData (.arch 1) .ok, .getIndex (.arch 1) .ok,
      .publish 1 .ok, .compLoad 0 .ok, .compSelect .ok, .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok,
      .srcGet .comp .ok, .record .comp .ok, .putData .comp .ok, .putIndex .comp .ok, .getData .comp .ok,
      .getIndex .comp .ok, .bfLoad 0 1 .ok, .bfSelect .ok, .compCommit .ok, .srcGet .bf .ok, .lateWrite 0,
      .srcGet .bf .ok, .record .bf .ok, .putData .bf .ok, .putIndex .bf .ok, .getData .bf .ok, .getIndex .bf .ok,
      .bfCommit .ok] (by decide +kernel)

/-- A compaction that compares only the bounds of the stored windows: after a
backfill replaced one of its sources, it commits a span built from the old
source, without the sample that the backfill added. -/
theorem compact_stale_sources :
    Breaks { compact := true, backfill := true, checkDigests := false }
      (fun _ s _ s' => ReplacementsKeepSamples s s') :=
  .of replacementsKeepSamples_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok,
      .putData (.arch 1) .ok, .putIndex (.arch 1) .ok, .getData (.arch 1) .ok, .getIndex (.arch 1) .ok,
      .publish 1 .ok, .compLoad 0 .ok, .compSelect .ok, .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok,
      .srcGet .comp .ok, .record .comp .ok, .putData .comp .ok, .putIndex .comp .ok, .getData .comp .ok,
      .getIndex .comp .ok, .bfLoad 0 1 .ok, .bfSelect .ok, .srcGet .bf .ok, .lateWrite 0, .srcGet .bf .ok,
      .record .bf .ok, .putData .bf .ok, .putIndex .bf .ok, .getData .bf .ok, .getIndex .bf .ok, .bfCommit .ok,
      .compCommit .ok] (by decide +kernel)

/-- A backfill whose pack holds only the added samples: the late sample that
the span held is lost. -/
theorem backfill_drops_stored :
    Breaks { compact := true, backfill := true, backfillKeepsStored := false }
      (fun _ s _ s' => ReplacementsKeepSamples s s') :=
  .of replacementsKeepSamples_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok,
      .putData (.arch 1) .ok, .putIndex (.arch 1) .ok, .getData (.arch 1) .ok, .getIndex (.arch 1) .ok,
      .publish 1 .ok, .compLoad 0 .ok, .compSelect .ok, .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok,
      .srcGet .comp .ok, .record .comp .ok, .putData .comp .ok, .putIndex .comp .ok, .getData .comp .ok,
      .getIndex .comp .ok, .compCommit .ok, .bfLoad 0 2 .ok, .bfSelect .ok, .srcGet .bf .ok, .lateWrite 0,
      .srcGet .bf .ok, .record .bf .ok, .putData .bf .ok, .putIndex .bf .ok, .getData .bf .ok, .getIndex .bf .ok,
      .bfCommit .ok, .bfLoad 0 2 .ok, .bfSelect .ok, .srcGet .bf .ok, .lateWrite 1, .srcGet .bf .ok,
      .record .bf .ok, .putData .bf .ok, .putIndex .bf .ok, .getData .bf .ok, .getIndex .bf .ok, .bfCommit .ok] (by decide +kernel)

/-- A replacement that does not advance the generation: a reader that compares
generations cannot tell that the windows changed. -/
theorem replace_uncounted :
    Breaks { compact := true, countReplacements := false }
      (fun _ _ _ s' => GenerationCounts s') :=
  .of generationCounts_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok,
      .putData (.arch 1) .ok, .putIndex (.arch 1) .ok, .getData (.arch 1) .ok, .getIndex (.arch 1) .ok,
      .publish 1 .ok, .compLoad 0 .ok, .compSelect .ok, .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok,
      .srcGet .comp .ok, .record .comp .ok, .putData .comp .ok, .putIndex .comp .ok, .getData .comp .ok,
      .getIndex .comp .ok, .compCommit .ok] (by decide +kernel)

/-- Parts uploaded without the record of the upload ID: from the first part
the upload holds parts that no record names (VmtierPublication_MultipartUnrecorded.cfg). -/
theorem multipart_unrecorded :
    Breaks { multipart := true, recordUpload := false }
      (fun _ _ _ s' => MultipartUploadsAccounted s') :=
  .of multipartUploadsAccounted_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .mp (.arch 1) .create .ok,
      .mp (.arch 1) .part .ok] (by decide +kernel)

/-- An upload ID recorded on a key that the collector has claimed: the claim
returned no upload ID, so the collector deletes and forgets the key without
an abort, and the parts that the attempt then uploads stay. -/
theorem multipart_record_claimed :
    Breaks { multipart := true, uploadNeedsPending := false }
      (fun _ _ _ s' => MultipartUploadsAccounted s') :=
  .of multipartUploadsAccounted_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .mp (.arch 1) .create .ok, .gcClaim 1 .ok,
      .mp (.arch 1) .record .ok, .mp (.arch 1) .part .ok, .gcDelete .ok, .gcDelete .ok, .gcForget .ok] (by decide +kernel)

/-- A collector that deletes and forgets a claimed key without the abort of
its recorded upload: the parts of the attempt stay. -/
theorem multipart_no_abort :
    Breaks { multipart := true, gcAborts := false }
      (fun _ _ _ s' => MultipartUploadsAccounted s') :=
  .of multipartUploadsAccounted_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .mp (.arch 1) .create .ok,
      .mp (.arch 1) .record .ok, .mp (.arch 1) .part .ok, .gcClaim 1 .ok, .gcDelete .ok, .gcDelete .ok,
      .gcForget .ok] (by decide +kernel)

/-- A collector that deletes the object before it aborts the recorded upload:
a completion between the two calls stores the object again, and the
collector forgets the key. -/
theorem multipart_delete_first :
    Breaks { multipart := true, abortBeforeDelete := false }
      (fun cfg _ _ s' => CollectedUploadsLeaveNothing cfg s') :=
  .of collectedUploadsLeaveNothing_fails
     [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .mp (.arch 1) .create .ok,
      .mp (.arch 1) .record .ok, .mp (.arch 1) .part .ok, .mp (.arch 1) .part .ok, .gcClaim 1 .ok, .gcDelete .ok,
      .mp (.arch 1) .complete .ok, .gcAbort .ok, .gcDelete .ok, .gcForget .ok] (by decide +kernel)

/-- Publication without the lease check: a process whose lease another one
took over publishes after its successor (VmtierPublication_NoFencing.cfg).
The catalog stays consistent (VmtierPublication_NoFencingCatalog.cfg). -/
theorem lease_no_fencing_MonotoneFencing :
    Breaks { lease := true, fencePublication := false }
      (fun cfg s a s' => MonotoneFencing cfg s a s') :=
  .of monotoneFencing_fails
     [.leaseAcquire 1 .ok, .leaseExpire, .leaseAcquire 2 .ok, .archLoad 2 .ok, .record (.arch 2) .ok,
      .putData (.arch 2) .ok, .putIndex (.arch 2) .ok, .getData (.arch 2) .ok, .getIndex (.arch 2) .ok,
      .publish 2 .ok, .archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok] (by decide +kernel)

/-- Compaction without the lease check: a process whose lease another one took
over compacts after its successor published
(VmtierPublication_CompactNoFencing.cfg). -/
theorem lease_compact_no_fencing_MonotoneFencing :
    Breaks { compact := true, lease := true, fenceReplacement := false }
      (fun cfg s a s' => MonotoneFencing cfg s a s') :=
  .of monotoneFencing_fails
     [.leaseAcquire 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .leaseExpire, .leaseAcquire 2 .ok,
      .archLoad 2 .ok, .record (.arch 2) .ok, .putData (.arch 2) .ok, .putIndex (.arch 2) .ok,
      .getData (.arch 2) .ok, .getIndex (.arch 2) .ok, .publish 2 .ok, .compLoad 1 .ok, .compSelect .ok,
      .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok, .record .comp .ok,
      .putData .comp .ok, .putIndex .comp .ok, .getData .comp .ok, .getIndex .comp .ok, .compCommit .ok] (by decide +kernel)

theorem lease_no_fencing_CommitsUnderLease :
    Breaks { lease := true, fencePublication := false }
      (fun cfg s a s' => CommitsUnderLease cfg s a s') :=
  .of commitsUnderLease_fails
     [.leaseAcquire 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .leaseExpire, .publish 1 .ok] (by decide +kernel)

theorem lease_compact_no_fencing_CommitsUnderLease :
    Breaks { compact := true, lease := true, fenceReplacement := false }
      (fun cfg s a s' => CommitsUnderLease cfg s a s') :=
  .of commitsUnderLease_fails
     [.leaseAcquire 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok,
      .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok, .archLoad 1 .ok, .record (.arch 1) .ok,
      .putData (.arch 1) .ok, .putIndex (.arch 1) .ok, .getData (.arch 1) .ok, .getIndex (.arch 1) .ok,
      .publish 1 .ok, .compLoad 1 .ok, .compSelect .ok, .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok,
      .srcGet .comp .ok, .record .comp .ok, .putData .comp .ok, .putIndex .comp .ok, .getData .comp .ok,
      .getIndex .comp .ok, .leaseExpire, .compCommit .ok] (by decide +kernel)

/-- An acquisition that takes the live lease of another process: two processes
work under a lease at the same time. The lease check still refuses the
first one, so the catalog properties hold. -/
theorem lease_steals :
    Breaks { lease := true, acquireRefusesHeld := false }
      (fun _ s a s' => LeaseExclusive s a s') :=
  .of leaseExclusive_fails
     [.leaseAcquire 1 .ok, .leaseAcquire 2 .ok] (by decide +kernel)

/-- An acquisition that hands out the token of the expired lease again: two
processes hold the same token. -/
theorem lease_reused_token :
    Breaks { lease := true, freshTokens := false }
      (fun _ _ _ s' => TokensUnique s') :=
  .of tokensUnique_fails
     [.leaseAcquire 1 .ok, .leaseRelease 1 .ok, .leaseAcquire 2 .ok] (by decide +kernel)

end Lifecycle
