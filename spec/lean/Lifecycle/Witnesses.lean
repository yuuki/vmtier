import Lifecycle.Counterexamples

/-!
# No theorem is empty

A theorem of `Lifecycle/Theorems.lean` would say nothing if no state met its
conditions: no window published, no key claimed, no upload in flight. Each
theorem here names a run of the implementation in which the conditions of
one or more of them are met. The kernel evaluates the run.
-/

namespace Lifecycle

/-- A run of `cfg` whose last step is in the situation `W`. -/
def Shows (cfg : Config) (W : State → Action → State → Prop) : Prop :=
  cfg.Implementation ∧ ∃ s a s', Reachable cfg s ∧ step cfg s a = some s' ∧ W s a s'

theorem Shows.of {cfg : Config} (I : cfg.Implementation) (W : State → Action → State → Prop)
    [∀ s a s', Decidable (W s a s')] (as : List Action)
    (h : endsIn cfg (fun _ s a s' => decide (W s a s')) init as = true) : Shows cfg W := by
  obtain ⟨s, a, s', h1, h2, h3⟩ := endsIn_reachable .init h
  exact ⟨I, s, a, s', h1, h2, of_decide_eq_true h3⟩

/-- Everything but multipart uploads and the lease. -/
def full : Config := { compact := true, backfill := true, retain := true }

theorem full_implementation : full.Implementation := by constructor <;> rfl

theorem multipart_implementation : { full with multipart := true }.Implementation := by constructor <;> rfl

theorem lease_implementation : ({ compact := true, lease := true } : Config).Implementation := by constructor <;> rfl

/-- One archiver pass that publishes. -/
def pass : List Action :=
  [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok, .getData (.arch 1) .ok,
   .getIndex (.arch 1) .ok, .publish 1 .ok]

/-- S-OBJ-1, S-OBJ-2, S-OBJ-4, S-GC-1, S-COV-1: a window is published while the
collector holds a key and has deleted another one. -/
theorem collector_beside_published :
    Shows full fun _ _ s' => publishedKeys s' ≠ [] ∧ s'.gc.todo ≠ [] ∧ s'.gc.deleted ≠ [] :=
  .of full_implementation _
    (pass ++ [.archLoad 1 .ok, .record (.arch 1) .ok, .gcClaim 2 .ok, .gcDelete .ok]) (by decide +kernel)

/-- S-OBJ-3: an object that is neither published nor recorded, and a stray:
the archiver's upload landed after the collector deleted the key. -/
theorem stray_after_forget :
    Shows full fun _ _ s' => s'.objects 4 = .good ∧ 4 ∉ publishedKeys s' ∧ s'.ledger 4 = .none ∧ s'.ghost.strays 4 = true :=
  .of full_implementation _
    (pass ++ [.archLoad 1 .ok, .record (.arch 1) .ok, .gcClaim 2 .ok, .gcDelete .ok, .gcDelete .ok,
      .putData (.arch 1) .ok, .gcForget .ok]) (by decide +kernel)

/-- S-COV-3, S-OBJ-4: a retirement, and the collection of the retired object. -/
theorem retired_collected :
    Shows full fun s _ s' => s.objects 1 = .good ∧ s'.objects 1 = .absent ∧ s'.start = 1 ∧ s'.coverage = 2 :=
  .of full_implementation _ (pass ++ pass ++ [.retire, .gcClaim 3 .ok, .gcDelete .ok]) (by decide +kernel)

/-- S-COV-2, S-COV-3, S-COV-4: a compaction replaces two windows, one of which
holds a late sample that a backfill added. -/
theorem compaction_of_backfilled :
    Shows full fun s _ s' => s.windows.length = 2 ∧ s'.windows.length = 1 ∧ (∃ w ∈ s.windows, w.fill ≠ [])
      ∧ s'.generation = 4 :=
  .of full_implementation _
    (pass ++ pass ++
      [.compLoad 0 .ok, .bfLoad 0 1 .ok, .bfSelect .ok, .srcGet .bf .ok, .lateWrite 0, .srcGet .bf .ok, .record .bf .ok,
       .putData .bf .ok, .putIndex .bf .ok, .getData .bf .ok, .getIndex .bf .ok, .bfCommit .ok, .compSelect .ok,
       .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok, .srcGet .comp .ok, .record .comp .ok, .putData .comp .ok,
       .putIndex .comp .ok, .getData .comp .ok, .getIndex .comp .ok, .compCommit .ok]) (by decide +kernel)

/-- The requests of a multipart upload up to its last part. -/
def parts : List Action :=
  [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .mp (.arch 1) .create .ok, .mp (.arch 1) .record .ok,
   .mp (.arch 1) .part .ok, .mp (.arch 1) .part .ok]

/-- S-OBJ-5: a window is published while an upload of a crashed attempt still
holds parts. -/
theorem upload_left_by_crash :
    Shows { full with multipart := true } fun _ _ s' => s'.mpu 1 = some 2 ∧ s'.windows ≠ [] :=
  .of multipart_implementation _
    (parts ++ [.crash (.arch 1)] ++ parts ++
      [.mp (.arch 1) .complete .ok, .getData (.arch 1) .ok, .getIndex (.arch 1) .ok, .publish 1 .ok]) (by decide +kernel)

/-- S-OBJ-6: the collector aborts an upload with parts and forgets its key. -/
theorem upload_collected :
    Shows { full with multipart := true } fun _ _ s' => s'.ghost.reclaimed 1 = true ∧ s'.ghost.forgotten 1 = true :=
  .of multipart_implementation _
    (parts ++ [.gcClaim 1 .ok, .gcAbort .ok, .gcDelete .ok, .gcDelete .ok, .gcForget .ok]) (by decide +kernel)

/-- S-LEASE-1 to S-LEASE-4: an archiver loses its lease under an attempt, its
commit is refused, and its successor publishes with a newer token. -/
theorem fenced_predecessor :
    Shows { compact := true, lease := true } fun s a s' => commitOf s a s' = some (2, 2) ∧ s.ghost.maxToken = 1
      ∧ s'.ghost.fenced = 1 ∧ s'.ghost.granted = [(2, 2), (1, 1)] :=
  .of lease_implementation _
    ([.leaseAcquire 1 .ok] ++ pass ++
      [.archLoad 1 .ok, .record (.arch 1) .ok, .putData (.arch 1) .ok, .putIndex (.arch 1) .ok, .getData (.arch 1) .ok,
       .getIndex (.arch 1) .ok, .leaseExpire, .leaseAcquire 2 .ok, .publish 1 .ok, .archLoad 2 .ok, .record (.arch 2) .ok,
       .putData (.arch 2) .ok, .putIndex (.arch 2) .ok, .getData (.arch 2) .ok, .getIndex (.arch 2) .ok, .publish 2 .ok])
    (by decide +kernel)

/-- S-LEASE-1 for a run: the tokens of its commits. -/
theorem two_tokens :
    commitTokens { compact := true, lease := true } init
      ([.leaseAcquire 1 .ok] ++ pass ++ [.leaseRelease 1 .ok, .leaseAcquire 1 .ok] ++ pass) = [1, 2] := by
  decide +kernel

end Lifecycle
