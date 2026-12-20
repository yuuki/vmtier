------------------------ MODULE VmtierPublicationImpl ------------------------
(***************************************************************************)
(* VmtierPublication with two steps of the Go code that it has no step     *)
(* for.                                                                    *)
(*                                                                         *)
(* Derived from VmtierPublication; the canonical module is not changed and *)
(* every step of it is a step here. Two steps are added, and nothing is    *)
(* removed or guarded. Both were found by trace validation: recorded runs  *)
(* of the code that the canonical model has no behavior for                *)
(* (spec/specular/README.md, differences D-1 and D-2).                     *)
(*                                                                         *)
(* D-1, BatchForget. The canonical collector holds one key: GcClaim,       *)
(* GcDelete and GcForget of a key follow each other, and to delete another *)
(* key the collector gives the first one up (GcAbandon). Collector.RunPass *)
(* (internal/archive/gc.go) claims a batch, deletes the object of every    *)
(* key of it, and then forgets all the keys that it deleted in one ledger  *)
(* call. A late PUT of a key that lands between its deletion and that call *)
(* leaves an object under a forgotten key. The canonical model reaches     *)
(* that state only when the collector deletes no other key in between.     *)
(* BatchForget lets the collector forget a key that it deleted earlier and *)
(* still holds as deleting, without deleting it again.                     *)
(*                                                                         *)
(* D-2, StaleStart. StartCompact and StartBackfill select the source       *)
(* windows and record the fresh key in one step. Compactor.RunPass and     *)
(* Backfiller.Run (internal/archive) select, read the source objects, and  *)
(* record the key afterwards. A retirement or a replacement in between     *)
(* leaves a recorded attempt whose expected digests name windows that the  *)
(* catalog no longer has. StaleStart records a key for an attempt that     *)
(* can no longer commit, and that garbage collection later claims.         *)
(*                                                                         *)
(* The canonical invariants and action properties are checked on this      *)
(* module too (VmtierPublicationImpl_*.cfg), with witnesses that reach     *)
(* both situations and negative controls that must still fail. So the      *)
(* added steps are shown to keep the properties within the bounds of those *)
(* configurations, and not for any larger instance.                        *)
(***************************************************************************)
EXTENDS VmtierPublication

VARIABLE deleted  \* keys that the collector deleted and has not forgotten

bvars == <<vars, deleted>>

\* Keys whose ledger record stops being "deleting" in this step.
Forgotten == {k \in Keys : ledger[k] = "deleting" /\ ledger'[k] # "deleting"}

\* A canonical step. A deletion adds its key to `deleted`.
CanonicalStep ==
    /\ Next
    /\ deleted' = (IF gc'.phase = "deleted" /\ gc.phase # "deleted"
                   THEN deleted \cup {gc'.key} ELSE deleted) \ Forgotten

\* ForgetDeletedObjects removes the record of a key that is still deleting,
\* as GcForget does, and changes nothing else.
ForgetEffect(k) ==
    /\ Collect
    /\ ledger[k] = "deleting"
    /\ gc.key # k
    /\ ledger' = [ledger EXCEPT ![k] = "none"]
    /\ ledgerUpload' = [ledgerUpload EXCEPT ![k] = FALSE]
    /\ UNCHANGED <<dbNow, lease, gen, coverage, windows, objects, mpu, nextAttempt,
                   lostReplies, local, granted, retention, fencing, gcvars>>

\* ForgetDeletedObjects for a key of the batch that was deleted earlier.
BatchForget(k) ==
    /\ k \in deleted
    /\ ForgetEffect(k)
    /\ deleted' = deleted \ {k}

\* A compactor or a backfiller records a fresh key with digests that it
\* selected earlier and that the catalog no longer has. Such an attempt can
\* never commit: a window that left the catalog does not return, because
\* keys are fresh. So one stale attempt stands for all of them: its expected
\* digest is its own key, which no window has (CompactCommit requires that
\* the key is unused), and its span is the first window. An attempt whose
\* digests still match is a StartCompact or a StartBackfill at the time of
\* the record.
StaleEffect(p, s) ==
    /\ Compact
    /\ mode[p] = "leader"
    /\ Idle(p)
    /\ nextAttempt < MaxAttempts
    /\ LET k == nextAttempt + 1
       IN /\ ledger[k] = "none" /\ \A x \in windows : x.key # k
          /\ ledger' = [ledger EXCEPT ![k] = "pending"]
          /\ stage' = [stage EXCEPT ![p] =
               [stream |-> s, idx |-> 0, end |-> 1, key |-> k,
                phase |-> "staged", expected |-> {k}]]
    /\ nextAttempt' = nextAttempt + 1
    /\ UNCHANGED <<dbNow, lease, gen, coverage, windows, objects, mpu, lostReplies,
                   mode, held, localGen, localCov, granted, ledgerUpload, retention, fencing, gcvars>>

StaleStart(p, s) == StaleEffect(p, s) /\ UNCHANGED deleted

ImplInit == Init /\ deleted = {}

ImplNext ==
    \/ CanonicalStep
    \/ \E k \in Keys : BatchForget(k)
    \/ \E p \in Archivers, s \in Streams : StaleStart(p, s)

ImplSpec == ImplInit /\ [][ImplNext]_bvars

\* Witness, expected to be violated: the batch step never forgets a key
\* that has an object. Its violation shows that a configuration reaches the
\* situation that the step was added for: a late PUT that landed between
\* the deletion of a key and its forgetting.
\* Witness, expected to be violated: no attempt is staged whose expected
\* digests differ from the windows of its span.
NeverStartsStale ==
    \A p \in Archivers :
        (stage[p].phase = "staged" /\ stage[p].expected # {}) =>
            stage[p].expected = {x.key : x \in {y \in windows :
                y.stream = stage[p].stream /\ y.idx >= stage[p].idx /\ y.end <= stage[p].end}}

NeverBatchForgetsStored ==
    [][\A k \in Keys : ~(BatchForget(k) /\ objects[k] # Absent)]_bvars

=============================================================================
