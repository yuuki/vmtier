import Lifecycle.Check.Instance

/-!
# The finite instances

The instances that `specs/checks.json` names, with the bounds and the
switches of the Quint model that they replace. A variant sets one mechanism
to false.
-/

namespace Lifecycle.Check

def instances : List Instance := [
  -- The implementation: one archiver at a time (the SQLite catalog has one owner
  -- process), two windows, three attempts, two faults, one crash and two claims
  -- of at most four keys.
  { name := "lifecycle_impl"
    cfg := { retain := true }
    bounds := { windows := 2, attempts := 3, claims := 2, faults := 2, crashes := 1 } },
  -- Two archivers that hold the same catalog state, as two PostgreSQL archivers
  -- do while a lease changes hands (the TLA+ model has the lease). Smaller
  -- bounds: two attempts, one fault, no crash, one claim.
  { name := "lifecycle_two_archivers"
    cfg := { retain := true }
    bounds := { archivers := [1, 2], windows := 2, attempts := 2, claims := 1, faults := 1 } },
  -- Keys derived from the window instead of a fresh nonce, and a record that
  -- does not refuse a known key (VmtierPublication_ReusedKeys.cfg has no
  -- ledger): two archivers take the same window, one publishes it, and the
  -- upload of the other overwrites the published objects. No collector and no
  -- retention, so that this is the only way to the violation. The Go mutant
  -- reuse-attempt-keys keeps the refusal of the catalog: there the second
  -- attempt of a window fails at its record.
  { name := "lifecycle_reused_keys"
    cfg := { freshKeys := false, recordRefusesKnown := false }
    bounds := { archivers := [1, 2], windows := 2, attempts := 2, faults := 1 } },
  -- A retirement that removes the objects of its window in the same step: no
  -- published object is ever damaged, so PublishedObjectsDurable holds, and
  -- the objects change in the step in which their keys leave the catalog.
  { name := "lifecycle_retire_deletes_objects"
    cfg := { retain := true, retireKeepsObjects := false }
    bounds := { archivers := [1, 2], windows := 2, attempts := 2, claims := 1, faults := 1 } },
  -- A claim of one key at a time, so that a pass ends between the two keys of
  -- an attempt.
  { name := "lifecycle_batch_one"
    cfg := { batch := 1, retain := true }
    bounds := { windows := 1, attempts := 2, claims := 3, faults := 1, crashes := 1 } },
  -- Publication without the read back: a torn upload is published.
  { name := "lifecycle_no_read_back"
    cfg := { retain := true, readBack := false }
    bounds := { windows := 1, attempts := 2, claims := 1, faults := 1 } },
  -- Keys recorded after their uploads: a crash in between leaves an object
  -- that no ledger record names.
  { name := "lifecycle_record_after_put"
    cfg := { retain := true, recordBeforePut := false }
    bounds := { windows := 1, attempts := 2, claims := 1, crashes := 1 } },
  -- A claim that leaves its keys pending: the collector deletes the objects of
  -- an attempt that then publishes.
  { name := "lifecycle_claim_without_mark"
    cfg := { retain := true, claimMarks := false }
    bounds := { windows := 1, attempts := 2, claims := 1 } },
  -- Publication that accepts a ledger record in any state: an attempt whose
  -- keys the collector has claimed publishes, and the collector then deletes
  -- its objects.
  { name := "lifecycle_publish_claimed_keys"
    cfg := { retain := true, requirePending := false }
    bounds := { windows := 1, attempts := 2, claims := 1 } },
  -- Publication that leaves the ledger records: the keys stay pending after
  -- they are published, and only the claim's own check keeps the collector
  -- from them.
  { name := "lifecycle_publish_keeps_records"
    cfg := { retain := true, consumePending := false }
    bounds := { windows := 1, attempts := 2, claims := 1 } },
  -- The same without the claim's check: the collector deletes published objects.
  { name := "lifecycle_publish_keeps_records_unchecked"
    cfg := { retain := true, consumePending := false, claimRefusesPublished := false }
    bounds := { windows := 1, attempts := 2, claims := 1 } },
  -- Publication without the generation and coverage check: an archiver that
  -- read the catalog before another one published and the window was retired
  -- publishes the window again.
  { name := "lifecycle_no_generation_check"
    cfg := { retain := true, checkGeneration := false }
    bounds := { archivers := [1, 2], windows := 2, attempts := 2 } },
  -- A collector that forgets every claimed key, deleted or not: an object whose
  -- deletion failed stays without a record.
  { name := "lifecycle_forget_undeleted"
    cfg := { retain := true, forgetOnlyDeleted := false }
    bounds := { windows := 1, attempts := 1, claims := 1, faults := 2 } },
  -- A retirement that records nothing: the objects of the retired window stay
  -- without a record.
  { name := "lifecycle_retire_unrecorded"
    cfg := { retain := true, retireRecords := false }
    bounds := { windows := 1, attempts := 1 } },
  -- Compaction as implemented: two windows that one pass merges into one span,
  -- against the archiver, Cold retention and the collector. Three attempts (two
  -- publications and one compaction, or a retry instead), one fault, one crash,
  -- one claim. The witnesses are checked on this instance.
  { name := "lifecycle_compact"
    cfg := { compact := true, retain := true }
    bounds := { windows := 2, attempts := 3, claims := 1, faults := 1, crashes := 1 } },
  -- The same with two faults, so that a damaged upload and a lost reply fit in
  -- one execution. Safety only: a witness costs a search of the whole instance.
  { name := "lifecycle_compact_two_faults"
    cfg := { compact := true, retain := true }
    bounds := { windows := 2, attempts := 3, claims := 1, faults := 2, crashes := 1 } },
  -- Backfill as implemented: one window, one late sample, three attempts (the
  -- publication, a backfill and a retry), two faults, one crash, one claim.
  { name := "lifecycle_backfill"
    cfg := { backfill := true, retain := true }
    bounds := { windows := 1, attempts := 3, claims := 1, faults := 2, crashes := 1, late := 1 } },
  -- Both: two publications, their compaction and a backfill, in any order that
  -- four attempts allow, so that a backfill replaces a compacted span and each
  -- of the two finds the other's replacement at its commit. No fault, no
  -- crash, one claim; Cold retention is off to bound the instance, as in
  -- VmtierPublication_BackfillSpan.cfg.
  { name := "lifecycle_replace"
    cfg := { compact := true, backfill := true }
    bounds := { windows := 2, attempts := 4, claims := 1, late := 1 } },
  -- A compaction that does not record the superseded keys: the objects of the
  -- two source windows stay without a record (VmtierPublication_CompactUnrecorded.cfg).
  { name := "lifecycle_compact_unrecorded"
    cfg := { compact := true, replaceRecords := false }
    bounds := { windows := 2, attempts := 3 } },
  -- A backfill that does not record the superseded keys: the objects of the
  -- replaced window stay without a record (VmtierPublication_BackfillUnrecorded.cfg).
  { name := "lifecycle_backfill_unrecorded"
    cfg := { backfill := true, replaceRecords := false }
    bounds := { windows := 1, attempts := 2, late := 1 } },
  -- A replacement that neither requires nor consumes the pending records of its
  -- new keys: the keys of the compacted span stay pending after they are
  -- published.
  { name := "lifecycle_replace_keeps_records"
    cfg := { compact := true, replaceConsumes := false }
    bounds := { windows := 2, attempts := 3 } },
  -- A backfill that accepts any stored window that starts in its range: after
  -- a compaction merged its window into a span, it replaces the span by a
  -- window of the old, narrower bounds.
  { name := "lifecycle_backfill_changes_bounds"
    cfg := { compact := true, backfill := true, backfillMatches := false }
    bounds := { windows := 2, attempts := 4, late := 1 } },
  -- A compaction that compares only the bounds of the stored windows: after a
  -- backfill replaced one of its sources, it commits a span built from the old
  -- source, without the sample that the backfill added.
  { name := "lifecycle_compact_stale_sources"
    cfg := { compact := true, backfill := true, checkDigests := false }
    bounds := { windows := 2, attempts := 4, late := 1 } },
  -- A replacement that does not advance the generation: a reader that compares
  -- generations cannot tell that the windows changed.
  { name := "lifecycle_replace_uncounted"
    cfg := { compact := true, countReplacements := false }
    bounds := { windows := 2, attempts := 3 } },
  -- Three windows, so that the archiver works on the third while the first two
  -- are compacted: a compaction changes the generation under an attempt, and
  -- the third window is alone in a bucket that the coverage does not complete.
  -- Four attempts, no fault, no crash, one claim.
  { name := "lifecycle_compact_three"
    cfg := { compact := true, retain := true }
    bounds := { windows := 3, attempts := 4, claims := 1 } },
  -- Two buckets, so that the search position of a compactor makes a difference:
  -- a pass can leave the first bucket behind it, take the second one, and wrap
  -- around. In every other instance one bucket at most is ever complete, and the
  -- position is always at the start. Six attempts (four publications, and two
  -- compactions or a retry), two faults, one crash, no claim, no retirement.
  { name := "lifecycle_compact_resume"
    cfg := { compact := true }
    bounds := { windows := 4, attempts := 6, faults := 2, crashes := 1 } },
  -- A backfill of a window that holds a late sample already: the first window
  -- is backfilled, both are compacted, the second gains a late sample, and the
  -- span is backfilled. Five attempts, two late samples, no fault, no crash, no
  -- claim, no retirement. ReplacementsKeepSamples says something about a
  -- backfill only here: in the other instances a backfilled window held no
  -- late sample before.
  { name := "lifecycle_backfill_span"
    cfg := { compact := true, backfill := true }
    bounds := { windows := 2, attempts := 5, late := 2 } },
  -- A backfill whose pack holds only the added samples: the late sample that
  -- the span held is lost.
  { name := "lifecycle_backfill_drops_stored"
    cfg := { compact := true, backfill := true, backfillKeepsStored := false }
    bounds := { windows := 2, attempts := 5, late := 2 } },
  -- Multipart upload as implemented, against the collector, crashes and Cold
  -- retention (VmtierPublication_Multipart.cfg): one window, two attempts, two
  -- faults (a failed request and a failed abort), one crash, two claims.
  { name := "lifecycle_multipart"
    cfg := { retain := true, multipart := true }
    bounds := { windows := 1, attempts := 2, claims := 2, faults := 2, crashes := 1 } },
  -- Multipart upload with compaction (VmtierPublication_MultipartCompact.cfg):
  -- two windows and their compaction, three attempts, one fault, one crash, one
  -- claim, no retirement.
  { name := "lifecycle_multipart_compact"
    cfg := { compact := true, multipart := true }
    bounds := { windows := 2, attempts := 3, claims := 1, faults := 1, crashes := 1 } },
  -- Parts uploaded without the record of the upload ID: from the first part
  -- the upload holds parts that no record names (VmtierPublication_MultipartUnrecorded.cfg).
  { name := "lifecycle_multipart_unrecorded"
    cfg := { multipart := true, recordUpload := false }
    bounds := { windows := 1, attempts := 1, claims := 1, crashes := 1 } },
  -- An upload ID recorded on a key that the collector has claimed: the claim
  -- returned no upload ID, so the collector deletes and forgets the key without
  -- an abort, and the parts that the attempt then uploads stay.
  { name := "lifecycle_multipart_record_claimed"
    cfg := { multipart := true, uploadNeedsPending := false }
    bounds := { windows := 1, attempts := 1, claims := 1, crashes := 1 } },
  -- A collector that deletes and forgets a claimed key without the abort of
  -- its recorded upload: the parts of the attempt stay.
  { name := "lifecycle_multipart_no_abort"
    cfg := { multipart := true, gcAborts := false }
    bounds := { windows := 1, attempts := 1, claims := 1, crashes := 1 } },
  -- A collector that deletes the object before it aborts the recorded upload:
  -- a completion between the two calls stores the object again, and the
  -- collector forgets the key.
  { name := "lifecycle_multipart_delete_first"
    cfg := { multipart := true, abortBeforeDelete := false }
    bounds := { windows := 1, attempts := 1, claims := 1 } },
  -- The lease as implemented: two windows, three attempts, two tokens, one
  -- fault (VmtierPublication.cfg and VmtierPublication_TwoWindows.cfg have the
  -- lease with two archivers).
  { name := "lifecycle_lease"
    cfg := { lease := true }
    bounds := { archivers := [1, 2], windows := 2, attempts := 3, faults := 1, tokens := 2 } },
  -- Compaction under the lease (VmtierPublication_Compact.cfg): two windows and
  -- their compaction, three attempts, two tokens, no fault.
  { name := "lifecycle_lease_compact"
    cfg := { compact := true, lease := true }
    bounds := { archivers := [1, 2], windows := 2, attempts := 3, tokens := 2 } },
  -- Publication without the lease check: a process whose lease another one
  -- took over publishes after its successor (VmtierPublication_NoFencing.cfg).
  -- The catalog stays consistent (VmtierPublication_NoFencingCatalog.cfg).
  { name := "lifecycle_lease_no_fencing"
    cfg := { lease := true, fencePublication := false }
    bounds := { archivers := [1, 2], windows := 2, attempts := 2, tokens := 2 } },
  -- Compaction without the lease check: a process whose lease another one took
  -- over compacts after its successor published
  -- (VmtierPublication_CompactNoFencing.cfg).
  { name := "lifecycle_lease_compact_no_fencing"
    cfg := { compact := true, lease := true, fenceReplacement := false }
    bounds := { archivers := [1, 2], windows := 2, attempts := 3, tokens := 2 } },
  -- An acquisition that takes the live lease of another process: two processes
  -- work under a lease at the same time. The lease check still refuses the
  -- first one, so the catalog properties hold.
  { name := "lifecycle_lease_steals"
    cfg := { lease := true, acquireRefusesHeld := false }
    bounds := { archivers := [1, 2], windows := 1, attempts := 1, tokens := 2 } },
  -- An acquisition that hands out the token of the expired lease again: two
  -- processes hold the same token.
  { name := "lifecycle_lease_reused_token"
    cfg := { lease := true, freshTokens := false }
    bounds := { archivers := [1, 2], windows := 1, attempts := 1, tokens := 2 } } ]

def instanceNamed (name : String) : Option Instance := instances.find? (·.name = name)

end Lifecycle.Check
