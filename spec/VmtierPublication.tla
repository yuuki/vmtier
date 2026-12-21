-------------------------- MODULE VmtierPublication --------------------------
(***************************************************************************)
(* Archive publication and window compaction of vmtier with the PostgreSQL *)
(* catalog.                                                                *)
(*                                                                         *)
(* Archivers export a window, upload it under a fresh attempt key, read it *)
(* back, and publish it in one catalog transaction: the only visibility    *)
(* point (AGENTS.md, "Durability contract"). An archiver publishes and     *)
(* compacts only while it holds the archiver lease, and the transaction    *)
(* checks the lease owner, its fencing token and its expiry against the    *)
(* database clock.                                                         *)
(*                                                                         *)
(* The model is adversarial on purpose:                                    *)
(*   - the database clock advances at any time, so a lease can expire      *)
(*     while its holder still believes it is the leader (a paused or       *)
(*     partitioned process), and that stale holder can still try to        *)
(*     publish or compact;                                                 *)
(*   - a database reply can be lost (an ambiguous outcome): the archiver   *)
(*     does not learn whether its transaction committed, and may replay    *)
(*     the same publication or compaction;                                 *)
(*   - an upload can store wrong bytes, and any attempt can be abandoned,  *)
(*     leaving an unreferenced orphan object;                              *)
(*   - garbage collection claims, deletes and forgets the recorded keys of *)
(*     unpublished attempts at any time, racing every archiver step;       *)
(*   - Cold retention retires the oldest span of a stream at any time,     *)
(*     moving its key to the ledger for garbage collection;                *)
(*   - compaction merges contiguous committed windows into one span under  *)
(*     a fresh key, checking ExpectedDigests and retiring superseded keys; *)
(*   - an administrator's backfill replaces one committed window or span   *)
(*     under a fresh key through the same transaction, keeping its bounds. *)
(*                                                                         *)
(* Every attempt records its key in the catalog's object ledger before its *)
(* PUT; publication and compaction consume that pending record in their    *)
(* transaction, and garbage collection deletes only the objects of keys it *)
(* claimed.                                                                *)
(*                                                                         *)
(* Code this models (see spec/README.md for the full mapping):             *)
(*   AcquireLease, RenewLease, ReleaseLease internal/catalog/postgres_lease.go *)
(*   publishWindow, writePublication      internal/catalog/postgres.go      *)
(*   compactWindows, applyCompaction      internal/catalog/postgres_compact.go *)
(*   uploadPack (nonce key, PUT, read-back) internal/archive/pipeline.go    *)
(*   Compactor.RunPass                    internal/archive/compact.go       *)
(*   Backfiller.Run                       internal/archive/backfill.go      *)
(*   RecordPendingObjects, ClaimUnpublishedObjects, ForgetDeletedObjects    *)
(*                                        internal/catalog/postgres_pending.go *)
(*   Collector.RunPass                    internal/archive/gc.go            *)
(*   RetireWindows                        internal/catalog/postgres_pending.go *)
(*   RunPass, publishStream               internal/archive/sqlite.go        *)
(*   runArchiveLeadership                 cmd/vmtier/postgres_service.go    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Archivers,        \* archiver processes, each with its own lease owner ID
    Streams,          \* tenant/source streams
    NumWindows,       \* windows per stream to archive: indexes 0..NumWindows-1
    MaxAttempts,      \* bound on started attempts (each takes a fresh key)
    MaxTokens,        \* bound on lease acquisitions (fencing tokens)
    TTL,              \* lease TTL in database clock ticks
    MaxTime,          \* bound on the database clock
    MaxLostReplies,   \* bound on database replies that never arrive
    FreshKeys,        \* TRUE as in uploadPack: every attempt gets a new key
    ReadBack,         \* TRUE as in uploadPack: compare the stored bytes
    FencePublication, \* TRUE as in publishWindow/compactWindows: validate the lease
    CheckExpiry,      \* validate the lease deadline as well as owner and token
    CheckDigest,      \* compare the digest before acknowledging a publication replay
    Ledger,           \* TRUE as in uploadPack: record each key before its PUT
    CheckPending,     \* TRUE as in publishWindow/compactWindows: consume a pending record
    Collect,          \* TRUE when garbage collection runs
    Retain,           \* TRUE when Cold retention retires windows
    RecordRetired,    \* TRUE as in RetireWindows/compactWindows: record a retired key
    Compact,          \* TRUE when window compaction runs
    Backfill,         \* TRUE when an administrator's backfill replaces windows
    Multipart,        \* TRUE when attempts may use S3 multipart upload
    RecordUpload,     \* TRUE as in PutRecorded/RecordMultipartUpload: record upload ID before parts
    NoOwner,          \* model value: the lease row has no owner
    Absent,           \* model value: no object under a key
    Corrupt           \* model value: an object with wrong bytes

ASSUME NumWindows \in Nat \ {0} /\ MaxAttempts \in Nat /\ MaxTokens \in Nat
ASSUME TTL \in Nat \ {0} /\ MaxTime \in Nat /\ MaxLostReplies \in Nat
ASSUME {FreshKeys, ReadBack, FencePublication, Ledger, CheckPending, Collect, Retain, RecordRetired, Compact, Backfill, Multipart, RecordUpload} \subseteq BOOLEAN
ASSUME {CheckExpiry, CheckDigest} \subseteq BOOLEAN
ASSUME Retain => Ledger
ASSUME Compact => (Ledger /\ FreshKeys)
\* A backfill commits through the compaction transaction.
ASSUME Backfill => Compact
ASSUME Multipart => (Ledger /\ FreshKeys)
ASSUME (CheckPending \/ Collect) => Ledger

Indexes == 0..(NumWindows - 1)
Wins    == Streams \X Indexes
SpanVals == IF Compact
            THEN {<<s, lo, hi>> \in Streams \X Indexes \X (1..NumWindows) : lo < hi}
            ELSE {<<s, i, i + 1>> : s \in Streams, i \in Indexes}
MaxGen   == IF Compact THEN Cardinality(Wins) + MaxAttempts ELSE Cardinality(Wins)

\* uploadPack draws a random 128-bit nonce per attempt. Without it, a key
\* would be derived from the window alone, as in the ReusedKeys variant.
Keys == IF FreshKeys THEN 1..MaxAttempts ELSE Wins

Modes  == {"follower", "leader", "draining"}
Phases == {"none", "selected", "staged", "mpu_created", "mpu_recorded", "mpu_parts", "uploaded", "verified"}
MpuStates == {"none", "created", "parts"}
\* pending_objects: "none" (no row), "pending", "retired" or "deleting"
\* (claimed).
LedgerStates == {"none", "pending", "retired", "deleting"}

\* Placeholders of the same type as real keys, so that TLC compares like values.
NoKey   == IF FreshKeys THEN 0 ELSE <<NoOwner, 0>>
NoStage == [stream |-> NoOwner, idx |-> 0, end |-> 0, key |-> NoKey,
            phase |-> "none", expected |-> {}]

VARIABLES
    dbNow,        \* database clock_timestamp()
    lease,        \* archive_lease row
    gen,          \* catalog_state.generation
    coverage,     \* coverage.end_ms of each stream, as a window index
    windows,      \* committed windows/spans with their pack key (the digest)
    objects,      \* blob store: key -> stored value
    mpu,          \* S3 incomplete multipart upload state per key
    nextAttempt,  \* attempts started so far
    lostReplies,  \* database replies lost so far
    mode,         \* archiver role, as runPostgresArchiveLoop sees it
    held,         \* fencing token the archiver believes it holds (0: none)
    localGen,     \* generation of the archiver's last Status read
    localCov,     \* coverage of the archiver's last Status read
    stage,        \* the archiver's current attempt (publication or compaction)
    granted,      \* history: <<token, owner>> of every acquisition
    ledger,       \* pending_objects: state of each key
    ledgerUpload, \* pending_objects.upload_id recorded for each key
    origin,       \* coverage.start_ms of each stream, as a window index
    retired,      \* catalog_state.retired_windows (in base windows)
    gc,           \* each collector remembers its batch independently
    strays,       \* history: keys stored while not pending (late orphans)
    maxToken,     \* history: highest fencing token that committed a publish or compaction
    fencingBroken \* history: TRUE if a commit ever used a token < maxToken

vars == <<dbNow, lease, gen, coverage, windows, objects, mpu, nextAttempt,
          lostReplies, mode, held, localGen, localCov, stage, granted, ledger,
          ledgerUpload, origin, retired, gc, strays, maxToken, fencingBroken>>

gcvars == <<gc, strays>>
Collectors == {1}
TwoCollectors == {1, 2}
EmptyBatch == [todo |-> {}, deleted |-> {}, uploads |-> {}]

fencing   == <<maxToken, fencingBroken>>
retention == <<origin, retired>>
catalog   == <<lease, gen, coverage, windows, ledger, ledgerUpload, retention, fencing>>
local     == <<mode, held, localGen, localCov, stage>>

-----------------------------------------------------------------------------

LeaseRows == [owner : Archivers \cup {NoOwner}, token : 0..MaxTokens,
              expires : 0..(MaxTime + TTL)]

WindowRows == [stream : Streams, idx : Indexes, end : 1..NumWindows, key : Keys,
               token : 0..MaxTokens, gen : 1..MaxGen]

StageRows == {NoStage} \cup
             [stream : Streams, idx : Indexes, end : 1..NumWindows, key : {NoKey},
              phase : {"selected"}, expected : SUBSET Keys] \cup
             [stream : Streams, idx : Indexes, end : 1..NumWindows, key : Keys,
              phase : Phases \ {"none", "selected"}, expected : SUBSET Keys]

TypeOK ==
    /\ dbNow \in 0..MaxTime
    /\ lease \in LeaseRows
    /\ gen \in 0..MaxGen
    /\ coverage \in [Streams -> 0..NumWindows]
    /\ windows \subseteq WindowRows
    /\ \A x \in windows : x.idx < x.end
    /\ objects \in [Keys -> SpanVals \cup {Absent, Corrupt}]
    /\ mpu \in [Keys -> MpuStates]
    /\ nextAttempt \in 0..MaxAttempts
    /\ lostReplies \in 0..MaxLostReplies
    /\ mode \in [Archivers -> Modes]
    /\ held \in [Archivers -> 0..MaxTokens]
    /\ localGen \in [Archivers -> 0..MaxGen]
    /\ localCov \in [Archivers -> [Streams -> 0..NumWindows]]
    /\ stage \in [Archivers -> StageRows]
    /\ granted \subseteq (1..MaxTokens) \X Archivers
    /\ ledger \in [Keys -> LedgerStates]
    /\ ledgerUpload \in [Keys -> BOOLEAN]
    /\ origin \in [Streams -> 0..NumWindows]
    /\ retired \in 0..Cardinality(Wins)
    /\ gc \in [Collectors -> [todo : SUBSET Keys, deleted : SUBSET Keys, uploads : SUBSET Keys]]
    /\ strays \subseteq Keys
    /\ maxToken \in 0..MaxTokens
    /\ fencingBroken \in BOOLEAN

\* Database reply outcomes: whether the reply to the archiver is lost.
Replies == IF lostReplies < MaxLostReplies THEN BOOLEAN ELSE {FALSE}

CountLost(lost) == lostReplies' = lostReplies + (IF lost THEN 1 ELSE 0)

\* readLease: the lease is live while expires_at > clock_timestamp().
Live == lease.owner # NoOwner /\ lease.expires > dbNow

\* validateLease in publishWindow / compactWindows.
LeaseValid(p) == lease.owner = p /\ lease.token = held[p] /\ Live

\* The archiver has no attempt in progress.
Idle(p) == stage[p].phase = "none"

-----------------------------------------------------------------------------

Init ==
    /\ dbNow = 0
    /\ lease = [owner |-> NoOwner, token |-> 0, expires |-> 0]
    /\ gen = 0
    /\ coverage = [s \in Streams |-> 0]
    /\ windows = {}
    /\ objects = [k \in Keys |-> Absent]
    /\ mpu = [k \in Keys |-> "none"]
    /\ nextAttempt = 0
    /\ lostReplies = 0
    /\ mode = [p \in Archivers |-> "follower"]
    /\ held = [p \in Archivers |-> 0]
    /\ localGen = [p \in Archivers |-> 0]
    /\ localCov = [p \in Archivers |-> [s \in Streams |-> 0]]
    /\ stage = [p \in Archivers |-> NoStage]
    /\ granted = {}
    /\ ledger = [k \in Keys |-> "none"]
    /\ ledgerUpload = [k \in Keys |-> FALSE]
    /\ origin = [s \in Streams |-> 0]
    /\ retired = 0
    /\ gc = [c \in Collectors |-> EmptyBatch]
    /\ strays = {}
    /\ maxToken = 0
    /\ fencingBroken = FALSE

\* The database clock moves on. Nothing tells an archiver that its lease
\* expired: it finds out only when a renewal, publication or compaction is refused.
Tick ==
    /\ dbNow < MaxTime
    /\ dbNow' = dbNow + 1
    /\ UNCHANGED <<catalog, objects, mpu, nextAttempt, lostReplies, local, granted, gcvars>>

\* AcquireLease: take an unowned or expired lease with the next fencing token,
\* or return the live lease of the same owner without extending it (a retry
\* after a lost reply). A live lease of another owner refuses (ErrLeaseHeld).
Acquire(p) ==
    /\ mode[p] = "follower"
    /\ \/ (Live /\ lease.owner = p)
       \/ (~Live /\ lease.token < MaxTokens)
    /\ \E lost \in Replies :
        LET next == IF Live
                    THEN lease
                    ELSE [owner |-> p, token |-> lease.token + 1,
                          expires |-> dbNow + TTL]
        IN /\ lease' = next
           /\ granted' = granted \cup {<<next.token, p>>}
           /\ mode' = [mode EXCEPT ![p] = IF lost THEN "follower" ELSE "leader"]
           /\ held' = [held EXCEPT ![p] = IF lost THEN 0 ELSE next.token]
           /\ CountLost(lost)
    /\ UNCHANGED <<dbNow, gen, coverage, windows, objects, mpu, nextAttempt,
                   localGen, localCov, stage, ledger, ledgerUpload, retention, fencing, gcvars>>

\* RenewLease extends only a live acquisition. Any error, including a lost
\* reply to a renewal that did commit, makes runArchiveLeadership cancel and
\* drain its archive work.
Renew(p) ==
    /\ mode[p] = "leader"
    /\ \E lost \in Replies :
        LET ok == LeaseValid(p) IN
        /\ lease' = IF ok THEN [lease EXCEPT !.expires = dbNow + TTL] ELSE lease
        /\ mode' = IF ok /\ ~lost THEN mode ELSE [mode EXCEPT ![p] = "draining"]
        /\ CountLost(lost)
    /\ UNCHANGED <<dbNow, gen, coverage, windows, objects, mpu, nextAttempt, held,
                   localGen, localCov, stage, granted, ledger, ledgerUpload, retention, fencing, gcvars>>

\* The context of the leadership ends for another reason (shutdown, a renewal
\* timeout): the archive work is cancelled and drained.
StepDown(p) ==
    /\ mode[p] = "leader"
    /\ mode' = [mode EXCEPT ![p] = "draining"]
    /\ UNCHANGED <<dbNow, catalog, objects, mpu, nextAttempt, lostReplies, held,
                   localGen, localCov, stage, granted, gcvars>>

\* ReleaseLease after the worker drained. The fencing counter is kept. The
\* transaction may fail or time out; the lease then expires on its own.
Release(p) ==
    /\ mode[p] = "draining"
    /\ Idle(p)
    /\ \E applied \in BOOLEAN :
        LET mine == lease.token = held[p] /\ lease.owner \in {NoOwner, p} IN
        lease' = IF applied /\ mine
                 THEN [lease EXCEPT !.owner = NoOwner, !.expires = 0]
                 ELSE lease
    /\ mode' = [mode EXCEPT ![p] = "follower"]
    /\ held' = [held EXCEPT ![p] = 0]
    /\ UNCHANGED <<dbNow, gen, coverage, windows, objects, mpu, nextAttempt,
                   lostReplies, localGen, localCov, stage, granted, ledger,
                   ledgerUpload, retention, fencing, gcvars>>

\* RunPass starts with Status: one consistent read of the catalog.
LoadStatus(p) ==
    /\ mode[p] = "leader"
    /\ Idle(p)
    /\ localGen' = [localGen EXCEPT ![p] = gen]
    /\ localCov' = [localCov EXCEPT ![p] = coverage]
    /\ UNCHANGED <<dbNow, catalog, objects, mpu, nextAttempt, lostReplies, mode,
                   held, stage, granted, gcvars>>

\* publishStream: the next window of a stream after the coverage the archiver
\* last read. RecordPendingObjects records the key before its PUT.
StartAttempt(p, s) ==
    /\ mode[p] = "leader"
    /\ Idle(p)
    /\ localCov[p][s] < NumWindows
    /\ nextAttempt < MaxAttempts
    /\ LET i == localCov[p][s]
           k == IF FreshKeys THEN nextAttempt + 1 ELSE <<s, i>>
       IN /\ ~Ledger \/ (ledger[k] = "none" /\ \A x \in windows : x.key # k)
          /\ ledger' = IF Ledger THEN [ledger EXCEPT ![k] = "pending"] ELSE ledger
          /\ stage' = [stage EXCEPT ![p] =
                [stream |-> s, idx |-> i, end |-> i + 1, key |-> k,
                 phase |-> "staged", expected |-> {}]]
    /\ nextAttempt' = nextAttempt + 1
    /\ UNCHANGED <<dbNow, lease, gen, coverage, windows, objects, mpu, lostReplies,
                   mode, held, localGen, localCov, granted, ledgerUpload, retention, fencing, gcvars>>

\* Snapshot the source digests after successful reads. Retirement or another
\* replacement may invalidate them before RecordReplacement gets a fresh key.
SelectReplacement(p, s, lo, hi, digests) ==
    /\ mode[p] = "leader"
    /\ Idle(p)
    /\ nextAttempt < MaxAttempts
    /\ stage' = [stage EXCEPT ![p] =
          [stream |-> s, idx |-> lo, end |-> hi, key |-> NoKey,
           phase |-> "selected", expected |-> digests]]
    /\ UNCHANGED <<dbNow, catalog, objects, mpu, nextAttempt, lostReplies,
                   mode, held, localGen, localCov, granted, gcvars>>

StartCompact(p, s) ==
    /\ Compact
    /\ \E lo \in Indexes, hi \in 1..NumWindows :
        LET src == {x \in windows : x.stream = s /\ x.idx >= lo /\ x.end <= hi}
        IN /\ lo + 1 < hi
           /\ Cardinality(src) >= 2
           /\ \A i \in lo..(hi - 1) : \E x \in src : x.idx <= i /\ i < x.end
           /\ SelectReplacement(p, s, lo, hi, {x.key : x \in src})

StartBackfill(p, s) ==
    /\ Backfill
    /\ \E x \in windows :
        /\ x.stream = s
        /\ SelectReplacement(p, s, x.idx, x.end, {x.key})

\* Only CompactCommit compares the saved digests with the current catalog.
RecordReplacement(p) ==
    /\ stage[p].phase = "selected"
    /\ nextAttempt < MaxAttempts
    /\ LET k == nextAttempt + 1
       IN /\ ledger[k] = "none" /\ \A x \in windows : x.key # k
          /\ ledger' = [ledger EXCEPT ![k] = "pending"]
          /\ stage' = [stage EXCEPT ![p].key = k, ![p].phase = "staged"]
    /\ nextAttempt' = nextAttempt + 1
    /\ UNCHANGED <<dbNow, lease, gen, coverage, windows, objects, mpu, lostReplies,
                   mode, held, localGen, localCov, granted, ledgerUpload, retention, fencing, gcvars>>

\* blobs.Put (single PutObject) of the verified export or compacted pack.
Put(p) ==
    LET st == stage[p] IN
    /\ mode[p] \in {"leader", "draining"}
    /\ st.phase = "staged"
    /\ \E v \in {<<st.stream, st.idx, st.end>>, Corrupt} :
        objects' = [objects EXCEPT ![st.key] = v]
    /\ stage' = [stage EXCEPT ![p].phase = IF ReadBack THEN "uploaded" ELSE "verified"]
    /\ strays' = IF Ledger /\ ledger[st.key] # "pending" THEN strays \cup {st.key} ELSE strays
    /\ UNCHANGED <<dbNow, catalog, mpu, nextAttempt, lostReplies, mode, held,
                   localGen, localCov, granted, gc>>

\* CreateMultipartUpload starts a multipart upload with zero parts stored yet.
CreateMultipart(p) ==
    LET st == stage[p] IN
    /\ Multipart
    /\ mode[p] \in {"leader", "draining"}
    /\ st.phase = "staged"
    /\ mpu[st.key] = "none"
    /\ mpu' = [mpu EXCEPT ![st.key] = "created"]
    /\ stage' = [stage EXCEPT ![p].phase = IF RecordUpload THEN "mpu_created" ELSE "mpu_recorded"]
    /\ UNCHANGED <<dbNow, catalog, objects, nextAttempt, lostReplies, mode, held,
                   localGen, localCov, granted, gcvars>>

\* RecordMultipartUpload records upload_id in pending_objects before any part
\* is uploaded. If garbage collection already claimed the key, the call fails
\* with ErrUnrecordedObject and PutRecorded immediately aborts the upload.
RecordMultipart(p) ==
    LET st == stage[p]
        ok == ledger[st.key] = "pending" /\ ~ledgerUpload[st.key]
    IN
    /\ Multipart
    /\ RecordUpload
    /\ mode[p] \in {"leader", "draining"}
    /\ st.phase = "mpu_created"
    /\ IF ok
       THEN \E lost \in Replies :
            /\ ledgerUpload' = [ledgerUpload EXCEPT ![st.key] = TRUE]
            /\ stage' = [stage EXCEPT ![p] =
                            IF lost THEN NoStage ELSE [st EXCEPT !.phase = "mpu_recorded"]]
            /\ CountLost(lost)
            /\ UNCHANGED mpu
       ELSE /\ mpu' = [mpu EXCEPT ![st.key] = "none"]
            /\ stage' = [stage EXCEPT ![p] = NoStage]
            /\ UNCHANGED <<ledgerUpload, lostReplies>>
    /\ UNCHANGED <<dbNow, lease, gen, coverage, windows, objects, nextAttempt,
                   mode, held, localGen, localCov, granted, ledger,
                   retention, fencing, gcvars>>

\* UploadPart stores part bytes on S3 while the upload has not been aborted.
UploadParts(p) ==
    LET st == stage[p] IN
    /\ Multipart
    /\ mode[p] \in {"leader", "draining"}
    /\ st.phase = "mpu_recorded"
    /\ IF mpu[st.key] = "created"
       THEN /\ mpu' = [mpu EXCEPT ![st.key] = "parts"]
            /\ stage' = [stage EXCEPT ![p].phase = "mpu_parts"]
       ELSE /\ stage' = [stage EXCEPT ![p] = NoStage]
            /\ UNCHANGED mpu
    /\ UNCHANGED <<dbNow, catalog, objects, nextAttempt, lostReplies, mode, held,
                   localGen, localCov, granted, gcvars>>

\* CompleteMultipartUpload finalizes uploaded parts into an object.
\* S3 reply loss is independent of the database reply budget. A retry and
\* abort after successful completion find no upload. The client gives up,
\* leaving the stored object and recorded upload ID for the collector.
CompleteMultipart(p) ==
    LET st == stage[p] IN
    /\ Multipart
    /\ mode[p] \in {"leader", "draining"}
    /\ st.phase = "mpu_parts"
    /\ IF mpu[st.key] = "parts"
       THEN /\ \E v \in {<<st.stream, st.idx, st.end>>, Corrupt} :
                objects' = [objects EXCEPT ![st.key] = v]
            /\ mpu' = [mpu EXCEPT ![st.key] = "none"]
            /\ \E lost \in BOOLEAN :
                stage' = [stage EXCEPT ![p] =
                    IF lost THEN NoStage
                    ELSE [st EXCEPT !.phase = IF ReadBack THEN "uploaded" ELSE "verified"]]
            /\ strays' = IF Ledger /\ ledger[st.key] # "pending" THEN strays \cup {st.key} ELSE strays
       ELSE /\ stage' = [stage EXCEPT ![p] = NoStage]
            /\ UNCHANGED <<objects, mpu, strays>>
    /\ UNCHANGED <<dbNow, catalog, nextAttempt, lostReplies, mode, held,
                   localGen, localCov, granted, gc>>

\* AbortMultipartUpload on upload failure frees any uploaded parts immediately.
AbortMultipart(p) ==
    LET st == stage[p] IN
    /\ Multipart
    /\ st.phase \in {"mpu_created", "mpu_recorded", "mpu_parts"}
    /\ mpu' = [mpu EXCEPT ![st.key] = "none"]
    /\ stage' = [stage EXCEPT ![p] = NoStage]
    /\ UNCHANGED <<dbNow, catalog, objects, nextAttempt, lostReplies, mode, held,
                   localGen, localCov, granted, gcvars>>

\* blobs.Get and bytes.Equal (plus independent decode verification for compaction).
VerifyUpload(p) ==
    LET st == stage[p] IN
    /\ mode[p] \in {"leader", "draining"}
    /\ st.phase = "uploaded"
    /\ stage' = [stage EXCEPT ![p] =
            IF objects[st.key] = <<st.stream, st.idx, st.end>>
            THEN [st EXCEPT !.phase = "verified"]
            ELSE NoStage]
    /\ UNCHANGED <<dbNow, catalog, objects, mpu, nextAttempt, lostReplies, mode,
                   held, localGen, localCov, granted, gcvars>>

\* An attempt fails, times out, or crashes at any point without cleanup.
\* Its objects or incomplete multipart uploads stay for garbage collection.
Abandon(p) ==
    /\ ~Idle(p)
    /\ stage' = [stage EXCEPT ![p] = NoStage]
    /\ UNCHANGED <<dbNow, catalog, objects, mpu, nextAttempt, lostReplies, mode,
                   held, localGen, localCov, granted, gcvars>>

\* publishWindow: one transaction under the catalog_state row lock.
Publish(p) ==
    LET st       == stage[p]
        leaseOK  == ~FencePublication \/
                    (lease.owner = p /\ lease.token = held[p] /\ (~CheckExpiry \/ Live))
        existing == {x \in windows : x.stream = st.stream /\ x.idx <= st.idx /\ st.idx < x.end}
        replay   == existing # {} /\ \A x \in existing :
                       x.idx = st.idx /\ x.end = st.end /\ (~CheckDigest \/ x.key = st.key)
        keyUsed  == \E x \in windows : x.key = st.key
        pending  == ~CheckPending \/ ledger[st.key] = "pending"
        commit   == /\ leaseOK
                    /\ existing = {}
                    /\ gen = localGen[p]
                    /\ coverage[st.stream] = st.idx
                    /\ ~keyUsed
                    /\ pending
        row      == [stream |-> st.stream, idx |-> st.idx, end |-> st.end,
                     key |-> st.key, token |-> held[p], gen |-> gen + 1]
    IN
    /\ mode[p] \in {"leader", "draining"}
    /\ st.phase = "verified"
    /\ st.expected = {}
    /\ \E lost \in Replies :
        /\ windows' = IF commit THEN windows \cup {row} ELSE windows
        /\ coverage' = IF commit THEN [coverage EXCEPT ![st.stream] = st.end]
                       ELSE coverage
        /\ gen' = IF commit THEN gen + 1 ELSE gen
        /\ maxToken' = IF commit /\ held[p] > maxToken THEN held[p] ELSE maxToken
        /\ fencingBroken' = IF commit /\ held[p] < maxToken THEN TRUE ELSE fencingBroken
        /\ ledger' = IF commit /\ Ledger
                     THEN [ledger EXCEPT ![st.key] = "none"] ELSE ledger
        /\ ledgerUpload' = IF commit /\ Ledger
                           THEN [ledgerUpload EXCEPT ![st.key] = FALSE] ELSE ledgerUpload
        /\ CountLost(lost)
        /\ IF lost
           THEN UNCHANGED <<mode, localGen, localCov, stage>>
           ELSE IF commit \/ (leaseOK /\ replay)
           THEN /\ localGen' = [localGen EXCEPT ![p] = gen']
                /\ localCov' = [localCov EXCEPT ![p][st.stream] = st.end]
                /\ stage' = [stage EXCEPT ![p] = NoStage]
                /\ UNCHANGED mode
           ELSE /\ stage' = [stage EXCEPT ![p] = NoStage]
                /\ mode' = IF leaseOK THEN mode
                           ELSE [mode EXCEPT ![p] = "draining"]
                /\ UNCHANGED <<localGen, localCov>>
    /\ UNCHANGED <<dbNow, lease, objects, mpu, nextAttempt, held, granted, retention, gcvars>>

\* compactWindows: one transaction under the catalog_state row lock.
\* Checks lease, ExpectedDigests contiguity, pending key, replaces source
\* windows with one compacted span, moves superseded keys to retired, and
\* leaves coverage bounds unchanged. BackfillWindow commits through the same
\* transaction with one source window and the bounds of that window.
CompactCommit(p) ==
    LET st       == stage[p]
        leaseOK  == ~FencePublication \/
                    (lease.owner = p /\ lease.token = held[p] /\ (~CheckExpiry \/ Live))
        existing == {x \in windows : x.stream = st.stream /\ x.idx >= st.idx /\ x.idx < st.end}
        replay   == Cardinality(existing) = 1
                    /\ \A x \in existing : x.idx = st.idx /\ x.end = st.end /\ x.key = st.key
        matched  == /\ {x.key : x \in existing} = st.expected
                    /\ \A x \in existing : x.end <= st.end
                    /\ \A i \in st.idx..(st.end - 1) : \E x \in existing : x.idx <= i /\ i < x.end
        keyUsed  == \E x \in windows : x.key = st.key
        pending  == ~CheckPending \/ ledger[st.key] = "pending"
        commit   == leaseOK /\ matched /\ ~keyUsed /\ pending /\ gen < MaxGen
        row      == [stream |-> st.stream, idx |-> st.idx, end |-> st.end,
                     key |-> st.key, token |-> held[p], gen |-> gen + 1]
    IN
    /\ Compact
    /\ mode[p] \in {"leader", "draining"}
    /\ st.phase = "verified"
    /\ st.expected # {}
    /\ \E lost \in Replies :
        /\ windows' = IF commit THEN (windows \ existing) \cup {row} ELSE windows
        /\ gen' = IF commit THEN gen + 1 ELSE gen
        /\ maxToken' = IF commit /\ held[p] > maxToken THEN held[p] ELSE maxToken
        /\ fencingBroken' = IF commit /\ held[p] < maxToken THEN TRUE ELSE fencingBroken
        /\ ledger' = IF commit
                     THEN [k \in Keys |->
                             IF k = st.key THEN "none"
                             ELSE IF RecordRetired /\ (\E x \in existing : x.key = k) THEN "retired"
                             ELSE ledger[k]]
                     ELSE ledger
        /\ ledgerUpload' = IF commit
                           THEN [ledgerUpload EXCEPT ![st.key] = FALSE] ELSE ledgerUpload
        /\ CountLost(lost)
        /\ IF lost
           THEN UNCHANGED <<mode, localGen, localCov, stage>>
           ELSE IF commit \/ (leaseOK /\ replay)
           THEN /\ localGen' = [localGen EXCEPT ![p] = gen']
                /\ stage' = [stage EXCEPT ![p] = NoStage]
                /\ UNCHANGED <<mode, localCov>>
           ELSE /\ stage' = [stage EXCEPT ![p] = NoStage]
                /\ mode' = IF leaseOK THEN mode
                           ELSE [mode EXCEPT ![p] = "draining"]
                /\ UNCHANGED <<localGen, localCov>>
    /\ UNCHANGED <<dbNow, lease, coverage, objects, mpu, nextAttempt, held, granted, retention, gcvars>>

\* Claim a batch in one transaction. Age and ordering are abstracted away.
\* Deleting rows can be returned to another collector even before a crash.
Claimable == {k \in Keys :
    ledger[k] = "deleting" \/
    (ledger[k] \in {"pending", "retired"} /\ \A x \in windows : x.key # k)}

GcClaim(c) ==
    /\ gc[c] = EmptyBatch
    /\ \E batch \in (SUBSET Claimable) \ {{}} :
        /\ ledger' = [k \in Keys |-> IF k \in batch THEN "deleting" ELSE ledger[k]]
        /\ gc' = [gc EXCEPT ![c] = [todo |-> batch, deleted |-> {},
                    uploads |-> {k \in batch : ledgerUpload[k]}]]
    /\ UNCHANGED <<dbNow, lease, gen, coverage, windows, objects, mpu, nextAttempt,
                   lostReplies, local, granted, ledgerUpload, retention, fencing, strays>>

\* Use the upload ID remembered at claim, even if another pass forgot it.
GcAbort(c, k) ==
    /\ k \in gc[c].uploads
    /\ mpu' = [mpu EXCEPT ![k] = "none"]
    /\ gc' = [gc EXCEPT ![c].uploads = @ \ {k}]
    /\ UNCHANGED <<dbNow, catalog, objects, nextAttempt, lostReplies, local, granted, strays>>

\* Delete one object at a time. A late PUT can race the remaining deletes.
GcDelete(c, k) ==
    /\ objects' = [objects EXCEPT ![k] = Absent]
    /\ gc' = [gc EXCEPT ![c].todo = @ \ {k}, ![c].deleted = @ \cup {k}]
    /\ UNCHANGED <<dbNow, catalog, mpu, nextAttempt, lostReplies, local, granted, strays>>

\* Forget all successes together. Remaining keys represent failed or skipped
\* deletes and stay deleting for retry. A concurrent forget is idempotent.
GcForget(c) ==
    /\ gc[c].deleted # {}
    /\ LET done == {k \in gc[c].deleted : ledger[k] = "deleting"}
       IN /\ ledger' = [k \in Keys |-> IF k \in done THEN "none" ELSE ledger[k]]
          /\ ledgerUpload' = [k \in Keys |-> IF k \in done THEN FALSE ELSE ledgerUpload[k]]
    /\ gc' = [gc EXCEPT ![c] = EmptyBatch]
    /\ UNCHANGED <<dbNow, lease, gen, coverage, windows, objects, mpu, nextAttempt,
                   lostReplies, local, granted, retention, fencing, strays>>

\* A crash drops the whole batch from memory without changing the ledger.
GcAbandon(c) ==
    /\ gc[c] # EmptyBatch
    /\ gc' = [gc EXCEPT ![c] = EmptyBatch]
    /\ UNCHANGED <<dbNow, catalog, objects, mpu, nextAttempt, lostReplies, local,
                   granted, strays>>

GcStep(c) ==
    \/ GcClaim(c)
    \/ \E k \in gc[c].todo : IF k \in gc[c].uploads THEN GcAbort(c, k) ELSE GcDelete(c, k)
    \/ GcForget(c) \/ GcAbandon(c)

\* RetireWindows: one transaction removes the oldest span of a stream,
\* records its key as retired, and advances the stream's start past its end.
Retire(s) ==
    /\ Retain
    /\ \E x \in windows :
        /\ x.stream = s
        /\ x.idx = origin[s]
        /\ windows' = windows \ {x}
        /\ ledger' = IF RecordRetired THEN [ledger EXCEPT ![x.key] = "retired"]
                     ELSE ledger
        /\ origin' = [origin EXCEPT ![s] = x.end]
        /\ retired' = retired + (x.end - x.idx)
    /\ UNCHANGED <<dbNow, lease, gen, coverage, objects, mpu, nextAttempt,
                   lostReplies, local, granted, ledgerUpload, fencing, gcvars>>

Next ==
    \/ Tick
    \/ Collect /\ \E c \in Collectors : GcStep(c)
    \/ \E s \in Streams : Retire(s)
    \/ \E p \in Archivers :
        \/ Acquire(p) \/ Renew(p) \/ StepDown(p) \/ Release(p)
        \/ LoadStatus(p) \/ Put(p) \/ VerifyUpload(p) \/ Abandon(p)
        \/ CreateMultipart(p) \/ RecordMultipart(p) \/ UploadParts(p)
        \/ CompleteMultipart(p) \/ AbortMultipart(p)
        \/ Publish(p) \/ RecordReplacement(p) \/ CompactCommit(p)
        \/ \E s \in Streams : StartAttempt(p, s) \/ StartCompact(p, s) \/ StartBackfill(p, s)

Spec == Init /\ [][Next]_vars

\* Archivers and streams are interchangeable: TLC may check one state of each
\* class of permuted states.
Symmetry == Permutations(Archivers) \cup Permutations(Streams)

-----------------------------------------------------------------------------
(* Safety properties.                                                      *)

\* Coverage of every stream is partitioned contiguously from its start to its
\* coverage end by disjoint committed spans: no gap, no overlap, no coverage
\* without a committed window.
CoverageContiguous ==
    \A s \in Streams :
        /\ origin[s] <= coverage[s]
        /\ \A i \in Indexes :
               (origin[s] <= i /\ i < coverage[s])
               <=> (\E x \in windows : x.stream = s /\ x.idx <= i /\ i < x.end)
        /\ \A x, y \in windows :
               (x.stream = s /\ y.stream = s /\ x # y) => (x.end <= y.idx \/ y.end <= x.idx)

\* Generation bounds total base windows ever published (equality without compaction).
GenerationCounts ==
    LET basePresent == Cardinality({<<s, i>> \in Wins : origin[s] <= i /\ i < coverage[s]}) IN
    IF Compact THEN basePresent + retired <= gen ELSE gen = Cardinality(windows) + retired

\* Every reference in the catalog names an object that holds exactly the
\* verified window or compacted span. Orphans are allowed; dangling or corrupt
\* references not.
ReferencedObjectsVerified ==
    \A x \in windows : objects[x.key] = <<x.stream, x.idx, x.end>>

\* StartAttempt stages the next local index. A successful Publish response
\* advances local coverage, whereas LoadStatus only runs while idle and
\* CompactCommit never changes local coverage. A replay leaves gen unchanged.
ReplayAck(p) ==
    /\ stage[p].phase = "verified"
    /\ localCov'[p] # localCov[p]
    /\ gen' = gen

\* A new generation identifies a commit even if its reply was lost.
PublicationAuthorized ==
    [][/\ (gen' > gen =>
              /\ Live
              /\ \E x \in windows' : x.gen = gen' /\ x.token = lease.token)
       /\ \A p \in Archivers : ReplayAck(p) => LeaseValid(p)]_vars

ReplayMatchesDigest ==
    [][\A p \in Archivers :
        ReplayAck(p) =>
            \E x \in windows :
                /\ x.stream = stage[p].stream
                /\ x.idx = stage[p].idx
                /\ x.end = stage[p].end
                /\ x.key = stage[p].key]_vars

\* A publication or compaction never commits after one made with a newer
\* fencing token: a stale lease holder cannot mutate once a successor has,
\* even when compaction or retirement removes earlier rows from windows.
MonotoneFencing ==
    /\ ~fencingBroken
    /\ \A x, y \in windows : x.gen < y.gen => x.token <= y.token

\* A fencing token is handed to one owner only.
TokensUnique ==
    \A g, h \in granted : g[1] = h[1] => g[2] = h[2]

\* A published key has no ledger record: garbage collection can never claim
\* it, so it never deletes a published object.
PublishedKeysUnrecorded ==
    \A x \in windows : ledger[x.key] = "none" /\ ~ledgerUpload[x.key]

\* Every stored object is published, recorded in the ledger (so garbage
\* collection can delete it), or a late orphan of an upload that landed
\* after its key stopped being pending.
StoredObjectsAccounted ==
    Ledger =>
        \A k \in Keys :
            objects[k] # Absent =>
                \/ \E x \in windows : x.key = k
                \/ ledger[k] # "none"
                \/ k \in strays

\* Every incomplete multipart upload holding uploaded parts is durably recorded
\* with its upload ID in the ledger so garbage collection can abort it.
MultipartUploadsAccounted ==
    (Ledger /\ Multipart) =>
        \A k \in Keys :
            mpu[k] = "parts" => (ledger[k] # "none" /\ ledgerUpload[k])

\* Without compaction, published windows are append-only and immutable. With
\* compaction, every committed span stays unchanged, leaves by retirement, or
\* is replaced atomically by a strictly wider span covering it. A backfill
\* replaces a span atomically by one with the same bounds.
WindowsAppendOnly ==
    [][/\ \A s \in Streams : origin[s] <= origin'[s]
       /\ IF Compact
          THEN \A x \in windows :
                   \/ x \in windows'
                   \/ x.end <= origin'[x.stream]
                   \/ \E y \in windows' :
                          /\ y.stream = x.stream
                          /\ y.idx <= x.idx /\ x.end <= y.end
                          /\ \/ y.end - y.idx > x.end - x.idx
                             \/ Backfill /\ y.idx = x.idx /\ y.end = x.end
          ELSE \A x \in windows : x \in windows' \/ x.idx < origin'[x.stream]]_vars

\* Objects referenced by the catalog never change afterwards.
ReferencedObjectsImmutable ==
    [][\A x \in windows : objects'[x.key] = objects[x.key]]_vars

\* Witness, expected to be violated: no archiver stages a backfill of a
\* compacted span. Its violation shows that a configuration explores a
\* backfill after a compaction, so its passing properties are not vacuous
\* for that case.
NeverBackfillsCompactedSpan ==
    \A p \in Archivers :
        ~(Cardinality(stage[p].expected) = 1 /\ stage[p].end - stage[p].idx > 1)

=============================================================================
