module

public import Veil

/-!
# The life of an archive object, for any number of keys

This file is a relational abstraction of `specs/lifecycle.qnt`. The Quint
model is checked for a few keys, attempts and windows. This file asks Veil to
prove an inductive invariant for every number of keys, attempts and windows.

`README.md` in this directory says what is proved, what is trusted and what
is left out. `./check.sh` runs everything. `VmtierLifecycle/NoPendingCheck.lean`
and `VmtierLifecycle/NoReadBack.lean` are generated from this file by
`gen-variants.sh`. The lines marked `VARIANT` are the lines they change.

## Sorts

* `key`: an object key. Quint: the integers `1.to(2 * MAX_ATTEMPTS)`.
* `attempt`: one upload attempt of one archiver pass. Quint: the number
  `Arch.att`. An attempt owns a set of keys (`owns`). Quint gives an attempt
  two keys (`keysOf`: the index key and the payload key). Here an attempt owns
  any set of keys, the empty set and infinite sets included.
* `outcome`: how one call ends. Quint: the strings "ok", "fail", "lost",
  "torn" and "partial". "partial" is `torn_fail` here, because `partial` is a
  keyword of Lean.

## State and the Quint names

| Here               | `specs/lifecycle.qnt`                                    |
|--------------------|----------------------------------------------------------|
| `good k`           | `s.objects.get(k) == Good`                               |
| `bad k`            | `s.objects.get(k) == Bad`                                |
| neither            | `s.objects.get(k) == Absent`                             |
| `pending k`        | `s.ledger.get(k) == Pending`                             |
| `retired k`        | `s.ledger.get(k) == Retired`                             |
| `deleting k`       | `s.ledger.get(k) == Deleting`                            |
| none of the three  | `s.ledger.get(k) == NoRec`                               |
| `published k`      | `publishedKeys(s).contains(k)`                           |
| `window a`         | `s.windows` has a window whose `att` is `a`              |
| `forgotten k`      | `s.forgotten.contains(k)` (ghost)                        |
| `stray k`          | `s.strays.contains(k)` (ghost)                           |
| `gc_todo k`        | `s.gc.todo.contains(k)`                                  |
| `gc_deleted k`     | `s.gc.deleted.contains(k)`                               |
| `gc_failed k`      | `s.gc.failed.contains(k)`                                |
| `used k`           | `k <= 2 * s.attempts`: the key was given to an attempt   |
| `owns a k`         | `keysOf(a).contains(k)` for an attempt that was loaded   |
| `issued a`         | attempt `a` has called `archRecord` (any outcome)        |
| `rec_acked a`      | `archRecord` of `a` returned "ok": `pc` is past `ALoaded`|
| `live a`           | `a` has not ended: it is new, or its archiver's `pc != AIdle` |
| `sent k`           | the PUT of `k` was called (any outcome)                  |
| `acked k`          | the PUT of `k` returned success: `pc` is past that PUT   |
| `verified k`       | the read back of `k` passed: `pc` is past that read back |
| `claim_asked k`, `claim_returned k` | no state of Quint: the arguments of one `gc_claim` |

`sent`, `acked` and `verified` are facts of the attempt that owns the key.
The archiver's program counter is the conjunction of them over its keys.

## Steps and the Go code

| Here            | Quint                        | Go                                              |
|-----------------|------------------------------|-------------------------------------------------|
| `arch_take_key` | `archLoad`                   | `Archiver.RunPass`: a new attempt with fresh keys |
| `arch_record`   | `archRecord`                 | `uploadPack`: `RecordPendingObjects`            |
| `arch_put`      | `archPutData`, `archPutIndex`| `uploadPack`: one PUT                           |
| `arch_get`      | `archGetData`, `archGetIndex`| `uploadPack`: one read back and its comparison  |
| `arch_publish`  | `archPublish` that commits   | `publishStream`: `Repository.PublishWindow`     |
| `arch_stop`     | `archCrash`, every error, a refused publication | the pass ends or the process stops |
| `retire`        | `retire`                     | `Repository.RetireWindows`                      |
| `gc_claim`      | `gcClaim`                    | `Collector.RunPass`: `ClaimUnpublishedObjects`  |
| `gc_delete`     | `gcDelete`                   | `Collector.RunPass`: `Delete` of one claimed key |
| `gc_forget`     | `gcForget`                   | `Collector.RunPass`: `ForgetDeletedObjects`     |
| `gc_reset`      | `gcCrash`, `gcDefer`, the end of a pass | the collector's memory is dropped    |
-/

-- Veil does not trust the "unsat" answers of the solver for this model: it
-- rebuilds a Lean proof from the proof of cvc5 for every condition.
set_option veil.smt.trust false

veil module VmtierLifecycle

type key
type attempt
enum outcome = {ok, fail, lost, torn, torn_fail}

-- The object store.
relation good : key → Bool
relation bad : key → Bool

-- The catalog: the ledger of unpublished objects.
relation pending : key → Bool
relation retired : key → Bool
relation deleting : key → Bool

-- The catalog: the published windows and their keys.
relation published : key → Bool
relation window : attempt → Bool

-- Ghost state of the Quint model.
relation forgotten : key → Bool
relation stray : key → Bool

-- The archivers. Every attempt is one archiver pass; any number run at once.
relation used : key → Bool
relation owns : attempt → key → Bool
relation issued : attempt → Bool
relation rec_acked : attempt → Bool
relation live : attempt → Bool
relation sent : key → Bool
relation acked : key → Bool
relation verified : key → Bool

-- The collector's memory.
relation gc_todo : key → Bool
relation gc_deleted : key → Bool
relation gc_failed : key → Bool

-- The arguments of one claim. `gc_claim` gives them any value.
relation claim_asked : key → Bool
relation claim_returned : key → Bool

#gen_state

-- Quint `init`. No attempt exists: an attempt starts with `arch_take_key`.
after_init {
  good K := false
  bad K := false
  pending K := false
  retired K := false
  deleting K := false
  published K := false
  window A := false
  forgotten K := false
  stray K := false
  used K := false
  owns A K := false
  issued A := false
  rec_acked A := false
  live A := true
  sent K := false
  acked K := false
  verified K := false
  gc_todo K := false
  gc_deleted K := false
  gc_failed K := false
  claim_asked K := false
  claim_returned K := false
}

-- ---------------------------------------------------------------------------
-- The archiver

-- Quint `archLoad`: an attempt takes keys that no attempt had before
-- ("Retries use fresh attempt keys"). One step gives one key. An attempt
-- takes any number of keys before it records them.
action arch_take_key (a : attempt) (k : key) {
  require live a
  require ¬ issued a
  require ¬ used k
  used k := true
  owns a k := true
}

-- Quint `archRecord`: `RecordPendingObjects` records every key of the attempt
-- in one transaction. "fail" has no effect. Every outcome but "ok" ends the
-- attempt.
action arch_record (a : attempt) (o : outcome) {
  require live a
  require ¬ issued a
  require o = ok ∨ o = fail ∨ o = lost
  issued a := true
  if o ≠ fail then
    pending K := pending K || owns a K
  if o = ok then
    rec_acked a := true
  else
    live a := false
}

-- Quint `archPutData`, `archPutIndex` and `afterPut`: one PUT. "ok" and
-- "lost" store the right bytes, "torn" and `torn_fail` store wrong bytes,
-- "fail" stores nothing. "ok" and "torn" return success. An upload that lands
-- on a key that is claimed or forgotten is a stray.
-- An attempt sends the PUT of a key once. The keys are sent in any order.
action arch_put (a : attempt) (k : key) (o : outcome) {
  require live a
  require rec_acked a
  require owns a k
  require ¬ sent k
  sent k := true
  if o ≠ fail then
    if o = ok ∨ o = lost then
      good k := true
      bad k := false
    else
      good k := false
      bad k := true
    if deleting k ∨ forgotten k then
      stray k := true
  if o = ok ∨ o = torn then
    acked k := true
  else
    live a := false
}

-- Quint `archGetData`, `archGetIndex` and `readBackOk`: one read back. The
-- attempt continues only when the call returns and the object holds the
-- bytes that were uploaded.
action arch_get (a : attempt) (k : key) (o : outcome) {
  require live a
  require owns a k
  require acked k
  require o = ok ∨ o = fail
  if o = ok ∧ good k then -- VARIANT no_read_back: if o = ok then
    verified k := true
  else
    live a := false
}

-- Quint `archPublish` with "ok" or "lost" when `canPublish` holds:
-- `PublishWindow` commits. The archiver calls it when every read back passed.
-- The transaction requires every key to be pending and consumes the records.
-- The attempt ends with either outcome. A "fail" outcome and a refused
-- publication are `arch_stop`.
action arch_publish (a : attempt) {
  require live a
  require rec_acked a
  require ∀ K, owns a K → verified K
  require ∀ K, owns a K → pending K -- VARIANT no_pending_check: require true
  published K := published K || owns a K
  pending K := pending K && !(owns a K)
  window a := true
  live a := false
}

-- Quint `archCrash`, and the end of an attempt after any error.
action arch_stop (a : attempt) {
  require live a
  live a := false
}

-- ---------------------------------------------------------------------------
-- Cold retention

-- Quint `retire`: `RetireWindows` removes one window and records its keys as
-- retired, in one transaction. Here any published window can be retired, not
-- only the oldest.
action retire (a : attempt) {
  require window a
  window a := false
  published K := published K && !(owns a K)
  retired K := retired K || owns a K
}

-- ---------------------------------------------------------------------------
-- The collector

-- Quint `gcClaim`: `ClaimUnpublishedObjects`, one transaction.
-- The claim asks for any set of keys (`claim_asked`). It marks the pending
-- and the retired keys of that set as deleting. The collector then remembers
-- any set of keys that are deleting after the claim (`claim_returned`): the
-- new and the old claimed keys are "ok", no key is "lost". A claim that asks
-- for nothing is "fail". A claim never returns a published key. The order of
-- the records, their age and the size of a batch do not limit the claim.
action gc_claim {
  claim_asked K := *
  claim_returned K := *
  require ∀ K, claim_returned K → deleting K ∨ (claim_asked K ∧ (pending K ∨ retired K))
  require ∀ K, claim_returned K → ¬ published K
  gc_todo K := gc_todo K || claim_returned K
  deleting K := deleting K || (claim_asked K && (pending K || retired K))
  pending K := pending K && !(claim_asked K)
  retired K := retired K && !(claim_asked K)
}

-- Quint `gcDelete`: the collector deletes one key that it claimed. "ok" and
-- "lost" remove the object. Only "ok" counts the key as deleted.
action gc_delete (k : key) (o : outcome) {
  require gc_todo k
  require o = ok ∨ o = fail ∨ o = lost
  gc_todo k := false
  if o ≠ fail then
    good k := false
    bad k := false
  if o = ok then
    gc_deleted k := true
  else
    gc_failed k := true
}

-- Quint `gcForget` with "ok" or "lost": `ForgetDeletedObjects` removes the
-- records of the keys that the collector deleted and that are still deleting.
-- A "fail" outcome changes only the collector's memory: that is `gc_reset`.
action gc_forget {
  forgotten K := forgotten K || (gc_deleted K && deleting K)
  deleting K := deleting K && !(gc_deleted K)
}

-- Quint `gcCrash`, `gcDefer` and every error of the collector: the pass ends
-- and the collector forgets what it claimed. `gcDefer` changes only the order
-- of the records, which this model does not have.
action gc_reset {
  gc_todo K := false
  gc_deleted K := false
  gc_failed K := false
}

-- ---------------------------------------------------------------------------
-- Safety: the properties of specs/lifecycle.qnt

-- Quint `PublishedObjectsDurable`.
safety [published_objects_durable] published K → good K

-- Quint `PublishedKeysUnrecorded`.
safety [published_keys_unrecorded]
  published K → ¬ pending K ∧ ¬ retired K ∧ ¬ deleting K

-- Quint `CollectorSparesPublished`.
safety [collector_spares_published] gc_todo K → ¬ published K

-- Quint `StoredObjectsAccounted`.
safety [stored_objects_accounted]
  good K ∨ bad K → published K ∨ pending K ∨ retired K ∨ deleting K ∨ stray K

-- `published` is the set of the keys of the published windows, as
-- `publishedKeys` is in Quint.
safety [window_keys_published] window A ∧ owns A K → published K
safety [published_key_has_window] published K → ∃ a, window a ∧ owns a K

-- ---------------------------------------------------------------------------
-- Auxiliary invariants

-- An object has one state and a key has at most one ledger record.
invariant [object_one_state] ¬ (good K ∧ bad K)
invariant [ledger_one_record]
  ¬ (pending K ∧ retired K) ∧ ¬ (pending K ∧ deleting K) ∧ ¬ (retired K ∧ deleting K)

-- A key has at most one attempt, and that attempt took it.
invariant [one_owner] owns A K ∧ owns B K → A = B
invariant [owned_is_used] owns A K → used K

-- A key that no attempt took, or that its attempt has not recorded, is
-- untouched: nothing in the catalog, the store or any process knows it.
invariant [unused_untouched]
  ¬ used K →
    ¬ good K ∧ ¬ bad K ∧ ¬ pending K ∧ ¬ retired K ∧ ¬ deleting K ∧ ¬ published K ∧
    ¬ forgotten K ∧ ¬ sent K ∧ ¬ acked K ∧ ¬ verified K ∧ ¬ gc_todo K ∧ ¬ gc_deleted K
invariant [unrecorded_untouched]
  owns A K ∧ ¬ issued A →
    ¬ good K ∧ ¬ bad K ∧ ¬ pending K ∧ ¬ retired K ∧ ¬ deleting K ∧ ¬ published K ∧
    ¬ forgotten K ∧ ¬ sent K ∧ ¬ acked K ∧ ¬ verified K ∧ ¬ gc_todo K ∧ ¬ gc_deleted K

-- The order of an attempt's steps.
invariant [window_attempt_ended] window A → ¬ live A
invariant [rec_acked_is_issued] rec_acked A → issued A
invariant [acked_is_sent] acked K → sent K
invariant [verified_is_acked] verified K → acked K
invariant [published_is_sent] published K → sent K
invariant [retired_is_sent] retired K → sent K

-- The read back is the evidence for publication: a key that passed it and is
-- still pending holds the verified bytes. Only the collector removes an
-- object, and it removes only keys that are no longer pending.
invariant [verified_pending_good] verified K ∧ pending K → good K

-- A key of an attempt whose record was acknowledged stays known to the
-- catalog until the collector forgets it.
invariant [recorded_key_known]
  owns A K ∧ rec_acked A →
    pending K ∨ deleting K ∨ forgotten K ∨ published K ∨ retired K

-- The collector holds only keys that it claimed: they are deleting, or it
-- already forgot them.
invariant [todo_claimed] gc_todo K → deleting K ∨ forgotten K
invariant [deleted_claimed] gc_deleted K → deleting K ∨ forgotten K
invariant [forgotten_unrecorded]
  forgotten K → ¬ pending K ∧ ¬ retired K ∧ ¬ deleting K ∧ ¬ published K

-- A key that the collector deleted and has not forgotten has no object,
-- or a late upload put one there (a stray).
invariant [deleted_absent_or_stray]
  gc_deleted K ∧ deleting K → (¬ good K ∧ ¬ bad K) ∨ stray K

#gen_spec

-- The initial state exists.
sat trace [initial_state] { }

-- The model is not vacuous: an attempt can publish a key, and the collector
-- can delete the object of a retired window.
sat trace [can_publish] {
  arch_take_key
  arch_record
  arch_put
  arch_get
  arch_publish
  assert (∃ k, published k)
}

sat trace [can_collect_retired] {
  arch_take_key
  arch_record
  arch_put
  arch_get
  arch_publish
  retire
  gc_claim
  gc_delete
  gc_forget
  assert (∃ k, forgotten k ∧ sent k ∧ ¬ good k)
}

-- The two failures of the broken variants do not happen here. These are
-- bounded checks of two schedules; the proof below covers every schedule.
unsat trace [never_publishes_deleted_object] {
  arch_take_key
  arch_record
  arch_put
  arch_get
  gc_claim
  gc_delete
  arch_publish
  assert (∃ k, published k ∧ ¬ good k)
}

unsat trace [never_publishes_torn_object] {
  arch_take_key
  arch_record
  arch_put
  arch_get
  arch_publish
  assert (∃ k, published k ∧ bad k)
}

#check_invariants

-- `#gen_theorems` adds one Lean theorem for every verification condition
-- that `#check_invariants` proved: `initializer_<clause>` and
-- `<action>_<clause>`. With `veil.smt.trust false` their proofs are rebuilt
-- from the proofs of cvc5 and the Lean kernel checks them.
#gen_theorems

-- The audit. It fails the build unless every one of the 300 theorems exists
-- and depends on no axiom but the three standard axioms of Lean. A proof that
-- trusts the solver depends on `sorryAx`; `VmtierLifecycle/AuditControl.lean`
-- shows that this audit sees it.
open Lean Elab Command in
run_cmd do
  let steps := ["initializer", "arch_take_key", "arch_record", "arch_put", "arch_get",
    "arch_publish", "arch_stop", "retire", "gc_claim", "gc_delete", "gc_forget", "gc_reset"]
  let clauses := ["doesNotThrow", "published_objects_durable", "published_keys_unrecorded",
    "collector_spares_published", "stored_objects_accounted", "window_keys_published",
    "published_key_has_window", "object_one_state", "ledger_one_record", "one_owner",
    "owned_is_used", "unused_untouched", "unrecorded_untouched", "window_attempt_ended",
    "rec_acked_is_issued", "acked_is_sent", "verified_is_acked", "published_is_sent",
    "retired_is_sent", "verified_pending_good", "recorded_key_known", "todo_claimed",
    "deleted_claimed", "forgotten_unrecorded", "deleted_absent_or_stray"]
  let standard := [``propext, ``Classical.choice, ``Quot.sound]
  let env ← getEnv
  let mut count : Nat := 0
  for step in steps do
    for clause in clauses do
      let name := `VmtierLifecycle ++ Name.mkSimple s!"{step}_{clause}"
      let some info := env.find? name
        | throwError "audit: the theorem {name} does not exist"
      let .thmInfo _ := info
        | throwError "audit: {name} is not a theorem"
      let axioms : Array Name ← collectAxioms name
      for a in axioms do
        unless standard.contains a do
          throwError "audit: the theorem {name} depends on the axiom {a}"
      count := count + 1
  logInfo m!"audit: {count} theorems checked by the Lean kernel; axioms: only {standard}"

end VmtierLifecycle
