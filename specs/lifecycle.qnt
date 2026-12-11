// -*- mode: Bluespec; -*-
/**
 * The life of an archive object: recorded, uploaded, read back, published,
 * retired, claimed, deleted and forgotten, against crashes, failed and lost
 * replies, bad uploads, retries and a collector that runs at any time.
 *
 * AGENTS.md: "export, verify (oracle and counts), PUT, read back and compare
 * bytes, then one catalog transaction, the only visibility point"; "a failed
 * attempt leaves at most unreferenced orphans and never advances coverage";
 * "Record every object key in the catalog's ledger before its PUT; publication
 * consumes the records, and garbage collection deletes only keys it claimed
 * from the ledger, never listed or published ones"; "Retries use fresh attempt
 * keys".
 *
 * Purpose. This is the test model of the write path. Every step is one call
 * of the Go code on the catalog or the object store, so a trace of this model
 * is a schedule that the Go tests replay against the code
 * (internal/archive/lifecycle_mbt_test.go), and a schedule that the simulation
 * tests run (lifecycle_dst_test.go) is a sequence of these steps that this
 * model must allow. spec/VmtierPublication.tla stays the model of the
 * PostgreSQL lease, the fencing token, multipart uploads, compaction and
 * backfill; this model has none of them. specs/coldread.qnt stays the model
 * of readers and of the timing of retired keys; here a key's age is only an
 * order, and the collector may claim a key however young it is, because
 * safety must not depend on the age (internal/catalog/pending.go).
 *
 * Steps and the code:
 *   archLoad      Archiver.RunPass: Repository.Status
 *   archRecord    uploadPack: RecordPendingObjects (both keys, one transaction)
 *   archPutData   uploadPack: the PUT of the payload object
 *   archPutIndex  uploadPack: the PUT of the index object
 *   archGetData   uploadPack: the read back of the payload and its comparison
 *   archGetIndex  uploadPack: the read back of the index and its comparison
 *   archPublish   publishStream: Repository.PublishWindow (one transaction)
 *   archCrash     the archiver's process stops; a new one starts from nothing
 *   retire        Repository.RetireWindows of the oldest window (one transaction)
 *   gcClaim       Collector.RunPass: ClaimUnpublishedObjects (one transaction)
 *   gcDelete      Collector.RunPass: Delete of the next claimed key
 *   gcForget      Collector.RunPass: ForgetDeletedObjects
 *   gcDefer       Collector.RunPass: DeferClaimedObjects
 *   gcCrash       the collector's process stops
 * The export from the source and its verification happen between archLoad and
 * archRecord. They touch neither the catalog nor the store, so the model has
 * no step for them.
 *
 * Outcomes. Every call ends in one of:
 *   ok       it took effect and returned success;
 *   fail     it had no effect and returned an error;
 *   lost     it took effect and returned an error (a lost reply);
 *   torn     a PUT stored wrong bytes and returned success;
 *   partial  a PUT stored wrong bytes and returned an error.
 * Every outcome but ok counts against MAX_FAULTS. An error ends the attempt or
 * the collector's pass; the next one starts from the catalog.
 *
 * Keys. Attempt a has the index key 2a-1 and the payload key 2a. Every attempt
 * has fresh keys. The collector claims and deletes in the catalog's order: by
 * the record's time, then by the key, and the index key sorts first as its
 * name does in the code ("….idx" before "….pack").
 *
 * Not modeled: empty windows (no objects), windows of several packs, several
 * streams, multipart uploads, compaction, backfill, the lease, readers.
 */
module lifecycle {
  const ARCHIVERS: Set[int]
  const NUM_WINDOWS: int
  // Bounds.
  const MAX_ATTEMPTS: int
  const MAX_CLAIMS: int
  const MAX_FAULTS: int
  const MAX_CRASHES: int
  // Collector.Batch: the keys of one claim.
  const BATCH: int

  // Switches that are true in the implementation.
  // uploadPack records both keys before the first PUT.
  const RECORD_BEFORE_PUT: bool
  // uploadPack reads both objects back and compares their bytes.
  const READ_BACK: bool
  // PublishWindow requires every key to be pending.
  const REQUIRE_PENDING: bool
  // PublishWindow removes the ledger records of the keys that it publishes.
  const CONSUME_PENDING: bool
  // PublishWindow requires the expected generation and the coverage end.
  const CHECK_GENERATION: bool
  // A claim moves the keys to deleting, so that they cannot be published.
  const CLAIM_MARKS: bool
  // A claim that would return a published key fails instead.
  const CLAIM_REFUSES_PUBLISHED: bool
  // The collector forgets only the keys whose objects it deleted.
  const FORGET_ONLY_DELETED: bool
  // A retirement records the keys of the window as retired.
  const RETIRE_RECORDS: bool

  type Obj = Absent | Good | Bad
  type Entry = NoRec | Pending | Retired | Deleting
  type APc = AIdle | ALoaded | ARecorded | APutData | APutIndex | AGotData | AGotIndex
  type GPc = GIdle | GDeleting | GForget | GDefer

  type Window = { idx: int, att: int }
  type Arch = { pc: APc, att: int, idx: int, gen: int }
  // retired: the claimed keys that were retired, for the witnesses.
  type Gc = { pc: GPc, todo: Set[int], rank: int -> int, deleted: Set[int], failed: Set[int], retired: Set[int] }
  type Last = { name: str, who: int, outcome: str, t: int }

  type State = {
    generation: int,
    coverage: int,            // the windows published, retired ones included
    start: int,               // the windows retired
    windows: Set[Window],
    objects: int -> Obj,
    ledger: int -> Entry,
    at: int -> int,           // the order of the ledger records' times
    seq: int,                 // the last time given to a ledger record
    attempts: int,
    arch: int -> Arch,
    gc: Gc,
    claims: int,
    faults: int,
    crashes: int,
    forgotten: Set[int],      // ghost: keys the collector forgot
    strays: Set[int],         // ghost: uploads that landed after their key was claimed
  }

  var s: State
  // The step taken, for the tests that replay a trace and for the witnesses.
  var last: Last

  def KEYS: Set[int] = 1.to(2 * MAX_ATTEMPTS)
  def idxKey(a: int): int = 2 * a - 1
  def dataKey(a: int): int = 2 * a
  def keysOf(a: int): Set[int] = Set(idxKey(a), dataKey(a))

  def publishedKeys(st: State): Set[int] = st.windows.map(w => keysOf(w.att)).flatten()

  def idleArch: Arch = { pc: AIdle, att: 0, idx: 0, gen: 0 }
  def idleGc: Gc = { pc: GIdle, todo: Set(), rank: KEYS.mapBy(_ => 0), deleted: Set(), failed: Set(), retired: Set() }

  def did(name: str, who: int, outcome: str, t: int): Last = { name: name, who: who, outcome: outcome, t: t }

  // An injected outcome is within the fault budget.
  def allowed(st: State, o: str, outcomes: Set[str]): bool =
    outcomes.contains(o) and (o == "ok" or st.faults < MAX_FAULTS)

  def charge(st: State, o: str): State = if (o == "ok") st else { ...st, faults: st.faults + 1 }

  def setArch(st: State, a: int, x: Arch): State = { ...st, arch: st.arch.set(a, x) }

  def setLedger(st: State, ks: Set[int], rec: Entry): State =
    { ...st, ledger: st.ledger.keys().mapBy(k => if (ks.contains(k)) rec else st.ledger.get(k)) }

  // Gives the records of keys the next time.
  def stamp(st: State, ks: Set[int]): State =
    { ...st, seq: st.seq + 1, at: st.at.keys().mapBy(k => if (ks.contains(k)) st.seq + 1 else st.at.get(k)) }

  // Only the order of the record times matters. This keeps the times dense:
  // the n-th oldest time is n, and a key without a record has time 0. It
  // changes no order, and keeps the reachable states few.
  def dense(st: State): State = {
    val recorded = KEYS.filter(k => st.ledger.get(k) != NoRec)
    val times = recorded.map(k => st.at.get(k))
    { ...st,
      seq: times.size(),
      at: KEYS.mapBy(k => if (recorded.contains(k)) times.filter(u => u <= st.at.get(k)).size() else 0) }
  }

  action init = all {
    s' = dense({
      generation: 0,
      coverage: 0,
      start: 0,
      windows: Set(),
      objects: KEYS.mapBy(_ => Absent),
      ledger: KEYS.mapBy(_ => NoRec),
      at: KEYS.mapBy(_ => 0),
      seq: 0,
      attempts: 0,
      arch: ARCHIVERS.mapBy(_ => idleArch),
      gc: idleGc,
      claims: 0,
      faults: 0,
      crashes: 0,
      forgotten: Set(),
      strays: Set(),
    }),
    last' = did("init", 0, "ok", 0),
  }

  // ---------------------------------------------------------------------------
  // The archiver

  // RunPass reads the generation and the coverage, and takes the next window.
  action archLoad(a: int, o: str): bool = all {
    s.arch.get(a).pc == AIdle,
    s.coverage < NUM_WINDOWS,
    s.attempts < MAX_ATTEMPTS,
    allowed(s, o, Set("ok", "fail")),
    s' = dense(if (o == "ok")
           setArch({ ...s, attempts: s.attempts + 1 }, a,
                   { pc: ALoaded, att: s.attempts + 1, idx: s.coverage, gen: s.generation })
         else charge(s, o)),
    last' = did("archLoad", a, o, 0),
  }

  // RecordPendingObjects: both keys of the attempt, in one transaction.
  action archRecord(a: int, o: str): bool = all {
    s.arch.get(a).pc == ALoaded,
    allowed(s, o, Set("ok", "fail", "lost")),
    val x = s.arch.get(a)
    val recorded = if (o != "fail" and RECORD_BEFORE_PUT) stamp(setLedger(s, keysOf(x.att), Pending), keysOf(x.att)) else s
    s' = dense(setArch(charge(recorded, o), a, if (o == "ok") { ...x, pc: ARecorded } else idleArch)),
    last' = did("archRecord", a, o, 0),
  }

  // One PUT. A key that is no longer pending when its upload lands is a
  // stray: an acknowledged late orphan that nothing references.
  def afterPut(st: State, k: int, o: str): State =
    if (o == "fail") st
    else {
      ...st,
      objects: st.objects.set(k, if (o == "ok" or o == "lost") Good else Bad),
      strays: if (st.ledger.get(k) == Deleting or st.forgotten.contains(k)) st.strays.union(Set(k)) else st.strays,
    }

  action archPutData(a: int, o: str): bool = all {
    s.arch.get(a).pc == ARecorded,
    allowed(s, o, Set("ok", "fail", "lost", "torn", "partial")),
    val x = s.arch.get(a)
    s' = dense(setArch(charge(afterPut(s, dataKey(x.att), o), o), a,
                 if (o == "ok" or o == "torn") { ...x, pc: APutData } else idleArch)),
    last' = did("archPutData", a, o, 0),
  }

  action archPutIndex(a: int, o: str): bool = all {
    s.arch.get(a).pc == APutData,
    allowed(s, o, Set("ok", "fail", "lost", "torn", "partial")),
    val x = s.arch.get(a)
    val acked = o == "ok" or o == "torn"
    val stored = afterPut(s, idxKey(x.att), o)
    // The variant records the keys only after both uploads returned.
    val recorded = if (acked and not(RECORD_BEFORE_PUT)) stamp(setLedger(stored, keysOf(x.att), Pending), keysOf(x.att)) else stored
    s' = dense(setArch(charge(recorded, o), a, if (acked) { ...x, pc: APutIndex } else idleArch)),
    last' = did("archPutIndex", a, o, 0),
  }

  // One read back: the attempt continues only when the object holds the
  // bytes that were uploaded.
  def readBackOk(st: State, k: int, o: str): bool =
    o == "ok" and (st.objects.get(k) == Good or not(READ_BACK))

  action archGetData(a: int, o: str): bool = all {
    s.arch.get(a).pc == APutIndex,
    allowed(s, o, Set("ok", "fail")),
    val x = s.arch.get(a)
    s' = dense(setArch(charge(s, o), a, if (readBackOk(s, dataKey(x.att), o)) { ...x, pc: AGotData } else idleArch)),
    last' = did("archGetData", a, o, 0),
  }

  action archGetIndex(a: int, o: str): bool = all {
    s.arch.get(a).pc == AGotData,
    allowed(s, o, Set("ok", "fail")),
    val x = s.arch.get(a)
    s' = dense(setArch(charge(s, o), a, if (readBackOk(s, idxKey(x.att), o)) { ...x, pc: AGotIndex } else idleArch)),
    last' = did("archGetIndex", a, o, 0),
  }

  // PublishWindow commits when no window of this index is published (a
  // committed window with other keys is an error), the generation and the
  // coverage end are the ones the pass read, and both keys are pending.
  def canPublish(st: State, x: Arch): bool = and {
    not(st.windows.exists(w => w.idx == x.idx)),
    CHECK_GENERATION implies (st.generation == x.gen and st.coverage == x.idx),
    // The variant accepts a record in any state, also a claimed one.
    keysOf(x.att).forall(k => if (REQUIRE_PENDING) st.ledger.get(k) == Pending else st.ledger.get(k) != NoRec),
  }

  action archPublish(a: int, o: str): bool = all {
    s.arch.get(a).pc == AGotIndex,
    allowed(s, o, Set("ok", "fail", "lost")),
    val x = s.arch.get(a)
    val commits = o != "fail" and canPublish(s, x)
    // A lost reply needs a commit to lose.
    all {
      o == "lost" implies commits,
      val committed = { ...s,
        windows: s.windows.union(Set({ idx: x.idx, att: x.att })),
        coverage: x.idx + 1,
        generation: s.generation + 1,
      }
      val after = if (not(commits)) s
                 else if (CONSUME_PENDING) setLedger(committed, keysOf(x.att), NoRec)
                 else committed
      s' = dense(setArch(charge(after, o), a, idleArch)),
      last' = did("archPublish", a, o, 0),
    },
  }

  action archCrash(a: int): bool = all {
    s.arch.get(a).pc != AIdle,
    s.crashes < MAX_CRASHES,
    s' = dense(setArch({ ...s, crashes: s.crashes + 1 }, a, idleArch)),
    last' = did("archCrash", a, "ok", 0),
  }

  // ---------------------------------------------------------------------------
  // Cold retention

  // RetireWindows removes the oldest window and records its keys as retired.
  action retire = all {
    s.start < s.coverage,
    s.windows.exists(w => w.idx == s.start),
    val ks = s.windows.filter(w => w.idx == s.start).map(w => keysOf(w.att)).flatten()
    val removed = { ...s, windows: s.windows.filter(w => w.idx != s.start), start: s.start + 1 }
    s' = dense(if (RETIRE_RECORDS) stamp(setLedger(removed, ks, Retired), ks) else removed),
    last' = did("retire", 0, "ok", 0),
  }

  // ---------------------------------------------------------------------------
  // The collector

  // The catalog's order of claims: the record's time, then the key.
  def rankOf(st: State, k: int): int = st.at.get(k) * (2 * MAX_ATTEMPTS + 1) + k

  // The keys a claim may take when it asks for records up to time t: every
  // key claimed earlier and not forgotten, and the pending and retired keys
  // that old.
  def eligible(st: State, t: int): Set[int] =
    KEYS.filter(k => st.ledger.get(k) == Deleting
      or ((st.ledger.get(k) == Pending or st.ledger.get(k) == Retired) and st.at.get(k) <= t))

  // The first BATCH of them.
  def claimed(st: State, t: int): Set[int] = {
    val e = eligible(st, t)
    e.filter(k => e.filter(j => rankOf(st, j) < rankOf(st, k)).size() < BATCH)
  }

  // The record times a claim can tell apart.
  def thresholds(st: State): Set[int] =
    KEYS.filter(k => st.ledger.get(k) == Pending or st.ledger.get(k) == Retired).map(k => st.at.get(k)).union(Set(0))

  action gcClaim(t: int, o: str): bool = all {
    s.gc.pc == GIdle,
    s.claims < MAX_CLAIMS,
    thresholds(s).contains(t),
    allowed(s, o, Set("ok", "fail", "lost")),
    val ks = claimed(s, t)
    val fresh = ks.filter(k => s.ledger.get(k) != Deleting)
    // The transaction rolls back rather than return a published key.
    val refused = CLAIM_REFUSES_PUBLISHED and ks.exists(k => publishedKeys(s).contains(k))
    val commits = o != "fail" and not(refused)
    all {
      o == "lost" implies commits,
      val marked = if (commits and CLAIM_MARKS) stamp(setLedger(s, fresh, Deleting), fresh) else s
      val pass = { pc: if (ks.size() == 0) GForget else GDeleting, todo: ks,
                   rank: KEYS.mapBy(k => if (ks.contains(k)) ks.filter(j => rankOf(s, j) <= rankOf(s, k)).size() else 0),
                   deleted: Set(), failed: Set(), retired: ks.filter(k => s.ledger.get(k) == Retired) }
      s' = dense({ ...charge(marked, o), claims: s.claims + 1, gc: if (o == "ok" and not(refused)) pass else idleGc }),
      last' = did("gcClaim", 0, o, t),
    },
  }

  // The collector deletes its claimed keys in the order of the claim.
  action gcDelete(o: str): bool = all {
    s.gc.pc == GDeleting,
    allowed(s, o, Set("ok", "fail", "lost")),
    val g = s.gc
    val k = g.todo.filter(j => g.todo.forall(i => g.rank.get(j) <= g.rank.get(i)))
    val todo = g.todo.exclude(k)
    s' = dense({ ...charge(s, o),
      objects: s.objects.keys().mapBy(j => if (k.contains(j) and o != "fail") Absent else s.objects.get(j)),
      gc: { ...g, todo: todo, pc: if (todo.size() == 0) GForget else GDeleting,
            deleted: if (o == "ok") g.deleted.union(k) else g.deleted,
            failed: if (o == "ok") g.failed else g.failed.union(k) },
    }),
    last' = did("gcDelete", 0, o, 0),
  }

  action gcForget(o: str): bool = all {
    s.gc.pc == GForget,
    allowed(s, o, Set("ok", "fail", "lost")),
    val g = s.gc
    val asked = if (FORGET_ONLY_DELETED) g.deleted else g.deleted.union(g.failed)
    val ks = asked.filter(k => s.ledger.get(k) == Deleting)
    val done = if (o == "fail") s else { ...setLedger(s, ks, NoRec), forgotten: s.forgotten.union(ks) }
    s' = dense({ ...charge(done, o), gc: if (o == "ok") { ...g, pc: GDefer } else idleGc }),
    last' = did("gcForget", 0, o, 0),
  }

  // DeferClaimedObjects moves the keys that were not deleted behind the
  // other claimed keys.
  action gcDefer(o: str): bool = all {
    s.gc.pc == GDefer,
    allowed(s, o, Set("ok", "fail", "lost")),
    val ks = s.gc.failed.filter(k => s.ledger.get(k) == Deleting)
    val done = if (o == "fail" or ks.size() == 0) s else stamp(s, ks)
    s' = dense({ ...charge(done, o), gc: idleGc }),
    last' = did("gcDefer", 0, o, 0),
  }

  action gcCrash = all {
    s.gc.pc != GIdle,
    s.crashes < MAX_CRASHES,
    s' = dense({ ...s, crashes: s.crashes + 1, gc: idleGc }),
    last' = did("gcCrash", 0, "ok", 0),
  }

  action step = any {
    nondet a = ARCHIVERS.oneOf()
    nondet o = Set("ok", "fail", "lost", "torn", "partial").oneOf()
    any {
      archLoad(a, o),
      archRecord(a, o),
      archPutData(a, o),
      archPutIndex(a, o),
      archGetData(a, o),
      archGetIndex(a, o),
      archPublish(a, o),
      archCrash(a),
    },
    retire,
    nondet o = Set("ok", "fail", "lost").oneOf()
    nondet t = 0.to(s.seq).oneOf()
    any {
      gcClaim(t, o),
      gcDelete(o),
      gcForget(o),
      gcDefer(o),
      gcCrash,
    },
  }

  // ---------------------------------------------------------------------------
  // Safety

  // A published window references objects that exist and hold the bytes that
  // were verified: no attempt publishes a damaged or missing object, and
  // neither the collector, a retry nor a crash damages a published one.
  val PublishedObjectsDurable =
    publishedKeys(s).forall(k => s.objects.get(k) == Good)

  // A published key has no ledger record, so no claim can return it.
  val PublishedKeysUnrecorded =
    publishedKeys(s).forall(k => s.ledger.get(k) == NoRec)

  // The collector never holds a published key for deletion.
  val CollectorSparesPublished =
    s.gc.todo.forall(k => not(publishedKeys(s).contains(k)))

  // The published windows are exactly the windows from the retained start to
  // the coverage end, one each: a failed attempt never advances coverage and
  // no window is published twice.
  val CoverageContiguous = and {
    0 <= s.start, s.start <= s.coverage, s.coverage <= NUM_WINDOWS,
    s.windows.map(w => w.idx) == s.start.to(s.coverage - 1),
    s.windows.size() == s.coverage - s.start,
  }

  // The generation counts the publications.
  val GenerationCounts = s.generation == s.coverage

  // Every stored object is published, recorded in the ledger, or a stray:
  // nothing else is left behind for which no process is responsible.
  val StoredObjectsAccounted =
    KEYS.forall(k => s.objects.get(k) != Absent implies
      (publishedKeys(s).contains(k) or s.ledger.get(k) != NoRec or s.strays.contains(k)))

  val Safety = and {
    PublishedObjectsDurable,
    PublishedKeysUnrecorded,
    CollectorSparesPublished,
    CoverageContiguous,
    GenerationCounts,
    StoredObjectsAccounted,
  }

  // ---------------------------------------------------------------------------
  // Witnesses: each claims a situation never happens; a counterexample shows
  // that it is reachable.

  val NeverFullyPublished = s.coverage < NUM_WINDOWS
  val NeverRetired = s.start == 0
  // The collector deleted the object of a key that a retirement recorded.
  val NeverCollectedRetired =
    not(last.name == "gcDelete" and last.outcome == "ok" and s.gc.retired.exists(k => s.gc.deleted.contains(k)))
  val NeverStray = s.strays.size() == 0
  // An upload that landed after the collector forgot its key: an object that
  // no record names any more. Only the age that a claim asks for prevents it.
  val NeverStrayAfterForget = s.strays.forall(k => not(s.forgotten.contains(k) and s.objects.get(k) != Absent))
  val NeverLostCommit = not(last.name == "archPublish" and last.outcome == "lost")
  // A publication refused although nothing was injected: a claimed key or a
  // stale generation.
  val NeverPublicationRefused =
    not(last.name == "archPublish" and last.outcome == "ok" and s.generation == 0 and s.attempts > 0
        and s.ledger.keys().exists(k => s.ledger.get(k) == Deleting))
  val NeverBadObject = KEYS.forall(k => s.objects.get(k) != Bad)
  // The collector claimed the keys of an attempt that has not uploaded yet.
  val NeverClaimedBeforeUpload =
    not(s.gc.pc == GDeleting and s.arch.keys().exists(a =>
      s.arch.get(a).pc == ARecorded and keysOf(s.arch.get(a).att).exists(k => s.gc.todo.contains(k))))
  // A defer that took effect: a claimed key whose deletion failed now has
  // the newest record time.
  val NeverDeferred =
    not(last.name == "gcDefer" and last.outcome != "fail" and s.seq > 0
        and KEYS.exists(k => s.ledger.get(k) == Deleting and s.at.get(k) == s.seq and s.objects.get(k) != Absent))
  val NeverForgotten = s.forgotten.size() == 0
  // A read back that ends the attempt although no failure was injected: it
  // found a damaged payload, or a damaged index.
  val NeverBadPayloadCaught =
    not(last.name == "archGetData" and last.outcome == "ok" and s.arch.get(last.who).pc == AIdle
        and KEYS.exists(k => k % 2 == 0 and s.objects.get(k) == Bad and s.ledger.get(k) == Pending))
  val NeverBadIndexCaught =
    not(last.name == "archGetIndex" and last.outcome == "ok" and s.arch.get(last.who).pc == AIdle
        and KEYS.exists(k => k % 2 == 1 and s.objects.get(k) == Bad and s.ledger.get(k) == Pending))
  // A claim that asks for no pending or retired key and still returns keys:
  // the ones that an earlier pass claimed and did not forget.
  val NeverReclaimed = not(last.name == "gcClaim" and last.outcome == "ok" and last.t == 0 and s.gc.todo.size() > 0)
  // A publication refused for its generation alone, after its window was
  // published by another archiver and retired: both objects are stored and
  // both keys are still pending.
  val NeverStalePublication =
    not(last.name == "archPublish" and last.outcome == "ok" and s.start > 0 and s.generation == s.start
        and 1.to(MAX_ATTEMPTS).exists(a => and {
          keysOf(a).forall(k => s.ledger.get(k) == Pending and s.objects.get(k) == Good),
          s.arch.keys().forall(i => s.arch.get(i).att != a),
        }))
}

// The implementation: one archiver at a time (the SQLite catalog has one owner
// process), two windows, three attempts, two faults, one crash and two claims
// of at most four keys.
module lifecycle_impl {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 2, MAX_FAULTS = 2, MAX_CRASHES = 1, BATCH = 4,
    RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
  ).*
}

// Two archivers that hold the same catalog state, as two PostgreSQL archivers
// do while a lease changes hands (the TLA+ model has the lease). Smaller
// bounds: two attempts, one fault, no crash, one claim.
module lifecycle_two_archivers {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 2, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 1, MAX_CRASHES = 0, BATCH = 4,
    RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
  ).*
}

// A claim of one key at a time, so that a pass ends between the two keys of
// an attempt.
module lifecycle_batch_one {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 3, MAX_FAULTS = 1, MAX_CRASHES = 1, BATCH = 1,
    RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
  ).*
}

// Variants: each removes one mechanism, and a property must catch it.

// Publication without the read back: a torn upload is published.
module lifecycle_no_read_back {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 1, MAX_CRASHES = 0, BATCH = 4,
    READ_BACK = false,
    RECORD_BEFORE_PUT = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
  ).*
}

// Keys recorded after their uploads: a crash in between leaves an object
// that no ledger record names.
module lifecycle_record_after_put {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 1, BATCH = 4,
    RECORD_BEFORE_PUT = false,
    READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
  ).*
}

// A claim that leaves its keys pending: the collector deletes the objects of
// an attempt that then publishes.
module lifecycle_claim_without_mark {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    CLAIM_MARKS = false,
    RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
  ).*
}

// Publication that accepts a ledger record in any state: an attempt whose
// keys the collector has claimed publishes, and the collector then deletes
// its objects.
module lifecycle_publish_claimed_keys {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    REQUIRE_PENDING = false,
    RECORD_BEFORE_PUT = true, READ_BACK = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
  ).*
}

// Publication that leaves the ledger records: the keys stay pending after
// they are published, and only the claim's own check keeps the collector
// from them.
module lifecycle_publish_keeps_records {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    REQUIRE_PENDING = true, CONSUME_PENDING = false,
    RECORD_BEFORE_PUT = true, READ_BACK = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
  ).*
}

// The same without the claim's check: the collector deletes published objects.
module lifecycle_publish_keeps_records_unchecked {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    REQUIRE_PENDING = true, CONSUME_PENDING = false, CLAIM_REFUSES_PUBLISHED = false,
    RECORD_BEFORE_PUT = true, READ_BACK = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
  ).*
}

// Publication without the generation and coverage check: an archiver that
// read the catalog before another one published and the window was retired
// publishes the window again.
module lifecycle_no_generation_check {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 2, MAX_ATTEMPTS = 2, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    CHECK_GENERATION = false,
    RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
  ).*
}

// A collector that forgets every claimed key, deleted or not: an object whose
// deletion failed stays without a record.
module lifecycle_forget_undeleted {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 1, MAX_CLAIMS = 1, MAX_FAULTS = 2, MAX_CRASHES = 0, BATCH = 4,
    FORGET_ONLY_DELETED = false,
    RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, RETIRE_RECORDS = true,
  ).*
}

// A retirement that records nothing: the objects of the retired window stay
// without a record.
module lifecycle_retire_unrecorded {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 1, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    RETIRE_RECORDS = false,
    RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true,
  ).*
}
