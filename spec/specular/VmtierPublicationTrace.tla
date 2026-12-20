----------------------- MODULE VmtierPublicationTrace -----------------------
(***************************************************************************)
(* Trace validation of the Go code against VmtierPublication.              *)
(*                                                                         *)
(* This module is derived from VmtierPublication and does not change it:   *)
(* it EXTENDS the canonical module (through VmtierPublicationImpl), takes  *)
(* its Init and Next as they are, and adds only what a recorded run of the *)
(* code observed. The canonical model has no step, variable or invariant   *)
(* fewer here. With Derived the two added steps of VmtierPublicationImpl   *)
(* are allowed too. spec/specular/README.md lists every difference and its *)
(* reason.                                                                 *)
(*                                                                         *)
(* A recorded run (internal/simtest/trace.go, written by the simulation    *)
(* tests of internal/archive) is a sequence of observations: after every   *)
(* call of the code, the catalog, the ledger, the store, and the lease.    *)
(* scripts/specular.py projects each onto the variables of the model       *)
(* (VmtierTraceData) and asks TLC for a behavior of the canonical Next     *)
(* whose projection passes through the observations in order.              *)
(*                                                                         *)
(* One call of the code can be several steps of the model (a claim of      *)
(* four keys is four GcClaim steps), and steps of the model that the code  *)
(* does not show (VerifyUpload, LoadStatus, StepDown) can be anywhere. So  *)
(* between two observations the model may take any number of steps, as     *)
(* long as every observed component holds its value of the observation     *)
(* before or of the observation after. The run is accepted when the last   *)
(* observation is reached: TraceUnfinished is then violated, and its       *)
(* counterexample is the behavior of the model that the run follows.       *)
(*                                                                         *)
(* The canonical invariants and action properties are checked on every     *)
(* state on the way, so a behavior that follows the run and breaks one is  *)
(* reported under the name of that property, never as "accepted".          *)
(***************************************************************************)
EXTENDS VmtierPublicationImpl, Sequences, VmtierTraceData

\* VmtierTraceData (generated) defines:
\*   Observations  the sequence of observations, the first is the empty state
\*   HasLease      TRUE when the run has the archiver lease (PostgreSQL)
\*   Starter       key -> the archiver whose process recorded the key
\*   Replaces      key -> TRUE when a compactor or a backfiller recorded it
\*   Upto          the observation that TraceUnfinished stops at
\*   Locate        TRUE to print the observations that are reached
\*   Derived       TRUE to allow the added steps of VmtierPublicationImpl
\*                 (differences D-1, D-2); FALSE checks against the
\*                 canonical steps alone

VARIABLES
    l,     \* the observation that the behavior has reached
    pend   \* the archiver that read the catalog state in the last step, or 0

tvars == <<bvars, l, pend>>

\* The run has one stream.
S == CHOOSE s \in Streams : TRUE

Last == Len(Observations)

\* Published spans without the columns that the code does not show as such.
WinProj == {<<x.idx, x.end, x.key>> : x \in windows}

OwnerIndex == IF lease.owner = NoOwner THEN 0 ELSE lease.owner

\* An observed object: "absent", "good" (the verified bytes), "corrupt", or
\* "present" for a key that the collector claimed, whose objects it deletes
\* one by one.
ObjIs(k, c) ==
    CASE c = "absent"  -> objects[k] = Absent
      [] c = "corrupt" -> objects[k] = Corrupt
      [] c = "good"    -> objects[k] \notin {Absent, Corrupt}
      [] c = "present" -> objects[k] # Absent

LeaseIs(o) ==
    HasLease => /\ OwnerIndex = o.owner
                /\ lease.token = o.token
                /\ Live = o.live

\* The state equals the observation.
Matches(o) ==
    /\ gen = o.gen
    /\ coverage[S] = o.cov
    /\ origin[S] = o.start
    /\ WinProj = o.windows
    /\ \A k \in Keys :
        /\ ledger[k] = o.ledger[k]
        /\ ledgerUpload[k] = o.upload[k]
        /\ mpu[k] = o.mpu[k]
        /\ ObjIs(k, o.obj[k])
    /\ LeaseIs(o)
    /\ HasLease => \A p \in Archivers : held[p] = o.held[p]
    \* The attempt that the process of each archiver has in progress.
    /\ \A p \in Archivers :
        IF o.active[p] = 0 THEN stage[p].phase = "none"
        ELSE stage[p].phase # "none" /\ stage[p].key = o.active[p]

Within(x, a, b) == (a <= x /\ x <= b) \/ (b <= x /\ x <= a)

\* Every observed component has its value of observation a or of b.
Between(a, b) ==
    /\ Within(gen, a.gen, b.gen)
    /\ Within(coverage[S], a.cov, b.cov)
    /\ Within(origin[S], a.start, b.start)
    /\ WinProj \subseteq (a.windows \cup b.windows)
    /\ \A k \in Keys :
        /\ ledger[k] \in {a.ledger[k], b.ledger[k]}
        /\ ledgerUpload[k] \in {a.upload[k], b.upload[k]}
        /\ mpu[k] \in {a.mpu[k], b.mpu[k]}
        /\ ObjIs(k, a.obj[k]) \/ ObjIs(k, b.obj[k])
    /\ LeaseIs(a) \/ LeaseIs(b)
    /\ HasLease => \A p \in Archivers : held[p] \in {a.held[p], b.held[p]}

\* What the run shows of an attempt in progress: the process that recorded
\* its key, and whether that process publishes or replaces.
StagesFollow ==
    \A p \in Archivers :
        stage[p].phase # "none" =>
            /\ Starter[stage[p].key] = p
            /\ Replaces[stage[p].key] <=> (stage[p].expected # {})

\* A run on the SQLite catalog has no lease: the directory lock gives one
\* owner process, whose archiver, compactor and backfiller are archivers of
\* the model with FencePublication = FALSE. Each becomes a leader before the
\* first call of the code that changes an observed variable, in the order
\* of their numbers and without a lost reply, and stays one.
LeadersFollow ==
    \/ HasLease
    \/ /\ l = 1
       /\ lostReplies = 0
       /\ \A p, q \in Archivers : (q < p /\ mode[p] = "leader") => mode[q] = "leader"
    \/ \A p \in Archivers : mode[p] = "leader"

\* With Locate, every step that reaches an observation prints its number:
\* a run that is not accepted is located from the largest one.
Reached(n) == Locate => PrintT(<<"reached", n>>)

\* The archivers whose step was a read of the catalog state (LoadStatus).
Readers == {p \in Archivers : /\ stage'[p] = stage[p]
                              /\ (localGen'[p] # localGen[p] \/ localCov'[p] # localCov[p])}

\* The model lets an idle archiver read the catalog state at any time. The
\* search takes only the reads that the same archiver's next attempt
\* follows at once: a later read is at least as new as the read of the
\* code. This leaves out behaviors of the model, never adds one, so an
\* accepted run is a behavior of the model; a run could be rejected for it,
\* and no recorded run was (docs/specular.md).
ReadsFollow ==
    /\ pend' = (IF Readers = {} THEN 0 ELSE CHOOSE p \in Readers : TRUE)
    /\ pend # 0 => (stage[pend].phase = "none" /\ stage'[pend].phase # "none")

TraceInit == ImplInit /\ l = 1 /\ pend = 0

\* The added step of VmtierPublicationImpl, for a key that the run shows
\* in the collector's list of deleted keys (the argument of its next
\* ForgetDeletedObjects call). The run shows that list, so the history
\* variable of VmtierPublicationImpl is not needed and stays empty.
ObservedBatchForget ==
    /\ Derived
    /\ \E k \in Observations[l].gcdel : ForgetEffect(k)

\* The other added step: a key recorded with digests selected earlier.
ObservedStaleStart ==
    /\ Derived
    /\ \E p \in Archivers : StaleEffect(p, S)

TraceNext ==
    /\ Next \/ ObservedBatchForget \/ ObservedStaleStart
    /\ UNCHANGED deleted
    /\ \/ /\ l' = l
          /\ Between(Observations[l], Observations[IF l < Last THEN l + 1 ELSE l])'
       \/ /\ l < Last
          /\ l' = l + 1
          \* Primed, l is the observation that this step reaches.
          /\ Matches(Observations[l])'
    /\ StagesFollow'
    /\ LeadersFollow'
    /\ ReadsFollow
    /\ l' # l => Reached(l')

TraceSpec == TraceInit /\ [][TraceNext]_tvars

\* Violated exactly when the behavior reaches observation Upto.
TraceUnfinished == l < Upto

=============================================================================
