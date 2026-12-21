----------------------- MODULE VmtierPublicationTrace -----------------------
(***************************************************************************)
(* Trace validation of the Go code against VmtierPublication.              *)
(*                                                                         *)
(* The search uses the canonical Init and Next directly. Selection of a   *)
(* replacement has no recorded key until RecordReplacement. Each batch    *)
(* belongs to one collector in these single-collector runs.               *)
(*                                                                         *)
(* A recorded run (internal/simtest/trace.go, written by the simulation    *)
(* tests of internal/archive) is a sequence of observations: after every   *)
(* call of the code, the catalog, the ledger, the store, and the lease.    *)
(* scripts/specular.py projects each onto the variables of the model       *)
(* (VmtierTraceData) and asks TLC for a behavior of the canonical Next     *)
(* whose projection passes through the observations in order.              *)
(*                                                                         *)
(* One call of the code can be several steps of the model (a retirement of *)
(* four windows is four Retire steps), and steps of the model that the code  *)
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
EXTENDS VmtierPublication, Sequences, VmtierTraceData

\* VmtierTraceData (generated) defines:
\*   Observations  the sequence of observations, the first is the empty state
\*   HasLease      TRUE when the run has the archiver lease (PostgreSQL)
\*   Starter       key -> the archiver whose process recorded the key
\*   Replaces      key -> TRUE when a compactor or a backfiller recorded it
\*   Upto          the observation that TraceUnfinished stops at
\*   Locate        TRUE to print the observations that are reached

VARIABLES
    l,     \* the observation that the behavior has reached
    pend   \* the archiver that read the catalog state in the last step, or 0

tvars == <<vars, l, pend>>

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
    \* Only complete pairs in the pending forget call leave the ledger.
    /\ o.gcdel \subseteq gc[1].deleted
    \* Until the key is recorded the projection cannot distinguish selection
    \* from idle. A selection may span several intervening observations.
    /\ \A p \in Archivers :
        stage[p].key = o.active[p]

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
        IF stage[p].phase = "selected"
        THEN \E k \in Keys : k > nextAttempt /\ Starter[k] = p /\ Replaces[k]
        ELSE stage[p].key # NoKey =>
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

\* Only StartAttempt uses the local snapshot. Selection reads windows
\* directly, so a selected plan must not act as a reason for LoadStatus.
\* As before, requiring an immediate start can exclude a behavior but
\* cannot add one. See the search restrictions in spec/specular/README.md.
ReadsFollow ==
    /\ pend' = (IF Readers = {} THEN 0 ELSE CHOOSE p \in Readers : TRUE)
    /\ pend # 0 => (stage[pend].phase = "none" /\ stage'[pend].phase = "staged")

TraceInit == Init /\ l = 1 /\ pend = 0

\* For a repeat claim the ledger may already say deleting. Search for
\* that claim when its effect is observed: a delete, abort or forget.
\* The trace configuration restricts Claimable before GcClaim enumerates
\* SUBSET Claimable. This is equivalent to testing every member of the
\* chosen batch afterwards. Keep the original eligibility test in Base.
Base == INSTANCE VmtierPublication WITH ledger <- ledger

TraceClaimable ==
    LET a == Observations[l]
        b == Observations[IF l < Last THEN l+1 ELSE l]
    IN {k \in Base!Claimable :
            \/ a.ledger[k] # b.ledger[k]
            \/ a.obj[k] # b.obj[k]
            \/ a.mpu[k] # b.mpu[k]
            \/ k \in b.gcdel}

TraceNext ==
    /\ Next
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
