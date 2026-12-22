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
 * model must allow. spec/VmtierPublication.tla states the same subjects for
 * the PostgreSQL catalog with a clock; nothing was removed from it.
 * Compaction, backfill, multipart uploads and the archiver lease are in both
 * models: here with one step for every call of Compactor.RunPass and
 * Backfiller.Run on the catalog and the store, for every request of a
 * multipart upload, and for every call on the lease (see "The lease"). specs/coldread.qnt
 * stays the model of readers and of the timing of retired keys; here a key's
 * age is only an order, and the collector may claim a key however young it
 * is, because safety must not depend on the age (internal/catalog/pending.go).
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
 *   compLoad      Compactor.RunPass: Repository.Status
 *   compSelect    findCandidates: Repository.Select of the complete buckets,
 *                 from the compactor's search position on; and a second time,
 *                 of the part before the position (see "The search position")
 *   compGet       loadSourcePack: the read of the next source object (for
 *                 each source window in time order: its index, then its payload)
 *   compRecord, compPutData, compPutIndex, compGetData, compGetIndex
 *                 uploadPackReadBack for the compacted pack, as for an attempt
 *   compCommit    CompactWindows (one transaction)
 *   compCrash     the compactor's process stops, in a pass or between two
 *   lateWrite     an administrator writes a sample to the source for a
 *                 window that is already published (no call of vmtier)
 *   bfLoad        Backfiller.Run: Repository.Status and the range check
 *   bfSelect      storedWindows: Repository.Select of the range
 *   bfGet         loadSourceWindow: the read of the stored index, then payload
 *   bfRecord, bfPutData, bfPutIndex, bfGetData, bfGetIndex
 *                 uploadPackReadBack for the merged pack
 *   bfCommit      BackfillWindow (one transaction)
 *   bfCrash       the backfiller's process stops
 *   archMpCreate, archMpRecord, archMpPart, archMpComplete, archMpAbort
 *                 S3.putMultipart for the index object, in place of
 *                 archPutIndex when MULTIPART: CreateMultipartUpload,
 *                 RecordMultipartUpload (the catalog), UploadPart (twice),
 *                 CompleteMultipartUpload, and AbortMultipartUpload after an
 *                 error; compMp… and bfMp… are the same for a replacement
 *   gcAbort       Collector.RunPass: AbortMultipartUpload of the next claimed
 *                 key, when the claim returned an upload ID for it
 *   leaseAcquire  Postgres.AcquireLease (one transaction)
 *   leaseRenew    Postgres.RenewLease
 *   leaseRelease  Postgres.ReleaseLease
 *   leaseExpire   the database's clock passes the expiry (no call of vmtier)
 * The export from the source and its verification happen between archLoad and
 * archRecord, and for a backfill between the last bfGet and bfRecord. The
 * merge of a compaction happens between the last compGet and compRecord.
 * They touch neither the catalog nor the store, so the model has no step for
 * them. The attempt number, which stands for the random nonce of the keys, is
 * taken where the code draws the nonce: in the step before the record.
 *
 * Replacements. A compaction replaces the windows of one aligned bucket of
 * TARGET base windows by one span; a backfill replaces one stored window by
 * one of the same bounds that also holds the late samples of the source. Both
 * commit through one transaction (replaceWindows): it requires the stored
 * windows to be the ones that the pass read (their digests), consumes the
 * pending records of the new keys, records the superseded keys as retired,
 * and advances the generation. A pass never repeats a call: after a lost
 * reply it ends, and the next pass reads the catalog again. The model
 * therefore has no second call with the same digest; what it checks about a
 * lost reply is that the replacement counts once and that the next pass
 * finds nothing left to do (the witnesses NeverCompactionRerunAfterLostReply
 * and NeverBackfillRerunAfterLostReply).
 *
 * Samples. A window holds the samples of its base windows, which the model
 * leaves out, and the late samples that a backfill added: `fill` names the
 * base windows whose late sample the window holds. One late sample for each
 * base window is enough to tell a replacement that keeps the stored samples
 * from one that loses them.
 *
 * Outcomes. Every call ends in one of:
 *   ok       it took effect and returned success;
 *   fail     it had no effect and returned an error;
 *   lost     it took effect and returned an error (a lost reply);
 *   torn     a PUT stored wrong bytes and returned success;
 *   partial  a PUT stored wrong bytes and returned an error.
 *   slow     compSelect only: it had no effect and returned an error, after
 *            the failed reads of the search had taken Compactor.SpanTimeout.
 * Every outcome but ok counts against MAX_FAULTS. An error ends the attempt or
 * the collector's pass; the next one starts from the catalog. The exception is
 * a compSelect of a pass that makes two: the other one can still give a
 * candidate.
 *
 * The search position. A compactor keeps in memory where its next pass starts
 * to search (Compactor.resume): behind the last candidate that it tried,
 * whether that one was merged or not, so that a candidate that fails every
 * time does not keep MaxSpans from reaching the others. A pass reads the part
 * of the stream from the position on, and then the part before it, unless the
 * first part held more candidates than MaxSpans (one, here). It thus makes the
 * second Select when the first found nothing, when it failed, and also when it
 * found exactly one candidate, because the pass reports whether more are left.
 * A failed search that took too long ends at once, and the next pass starts at
 * the stream behind the one that failed: with one stream, at its start. The
 * position decides only the order of the work: no safety property may depend
 * on it. It is lost when the process stops, and each lease has a compactor of
 * its own (archiveWorkers in cmd/vmtier/serve.go), so it goes with the lease.
 *
 * Keys. Attempt a has the index key 2a-1 and the payload key 2a. Every attempt
 * has fresh keys (FRESH_KEYS; the variant lifecycle_reused_keys gives the
 * attempts of a window the same keys). The collector claims and deletes in the catalog's order: by
 * the record's time, then by the key, and the index key sorts first as its
 * name does in the code ("….idx" before "….pack").
 *
 * Multipart uploads. S3.PutRecorded uploads an object of at least the
 * configured threshold in parts. The model has it for one object of an
 * attempt, the index, and with two parts: the tests make the index that
 * large, and both objects go through the same code (putObject). An upload
 * that holds parts holds storage that no listing of objects shows, so the
 * catalog must know its upload ID: putMultipart records the ID in the ledger
 * record of the key before the first part, the record must be pending, and
 * the collector aborts the upload of a claimed key before it deletes the
 * object and forgets the key. A request of an upload that the collector
 * aborted fails (NoSuchUpload). After an error the client aborts its own
 * upload; a crash aborts nothing. Not modeled: a part that S3 accepts after
 * an abort because the two requests overlapped, and the retries of the SDK
 * (the tests give every request one attempt).
 *
 * Not modeled: empty windows (no objects), windows of several packs, several
 * streams, readers; the lease together with a collector, Cold retention, a
 * backfill or a process that stops; a compaction pass of several
 * spans (the tests set MaxSpans to 1) and its subdivision at the sample
 * limit; the search position among several streams (there is one stream, so a
 * search that took too long goes back to its start and not to the next
 * stream); a backfill of a range of several stored windows, a backfill whose
 * source disagrees with a stored sample, and a dry run. A backfill is asked
 * for the bounds of a window that is stored at that moment: a range that
 * cuts a span, or one outside the published range, which the code refuses
 * after its read of the catalog, is not a step here (a compaction or a
 * retirement between bfLoad and bfSelect gives the same calls). A pass that
 * ends without a call for a reason that the model has not (the time check of
 * a backfill, the compactor's own verification) has no step.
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
  // uploadPack gives every attempt new object keys (a random nonce). The
  // variant derives the keys from the window, so every attempt of a window
  // has the same ones (VmtierPublication_ReusedKeys.cfg). The variant needs
  // NUM_WINDOWS <= MAX_ATTEMPTS, so that the keys stay in KEYS, and has no
  // compaction and no backfill, whose keys still come from the attempt.
  const FRESH_KEYS: bool
  // RecordPendingObjects refuses a key that has a ledger record or that a
  // published window names ("object key is already recorded"). With fresh
  // keys the refusal never happens.
  const RECORD_REFUSES_KNOWN: bool
  // RetireWindows changes the catalog only. The variant also removes the
  // objects of the retired window in the same step.
  const RETIRE_KEEPS_OBJECTS: bool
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

  // The processes that replace published windows, and Cold retention.
  const COMPACT: bool
  const BACKFILL: bool
  const RETAIN: bool
  // Compactor.TargetWindow in base windows.
  const TARGET: int
  // Bound: the late samples that an administrator writes.
  const MAX_LATE: int
  // Switches of the replacement transaction that are true in the implementation.
  // CompactWindows requires the stored windows to have the expected digests.
  const CHECK_DIGESTS: bool
  // BackfillWindow requires exactly the stored window that the run read: its
  // bounds and its digest.
  const BACKFILL_MATCHES: bool
  // A replacement requires and consumes the pending records of its new keys.
  const REPLACE_CONSUMES: bool
  // A replacement records the superseded keys as retired.
  const REPLACE_RECORDS: bool
  // A replacement advances the generation.
  const COUNT_REPLACEMENTS: bool
  // The pack of a backfill holds the stored samples of its window and the
  // added ones (mergeBackfill, checkStoredKept).
  const BACKFILL_KEEPS_STORED: bool

  // Multipart uploads of the index object, and the switches of their
  // accounting that are true in the implementation.
  const MULTIPART: bool
  // putMultipart records the upload ID in the ledger before the first part.
  const RECORD_UPLOAD: bool
  // RecordMultipartUpload requires the record of the key to be pending.
  const UPLOAD_NEEDS_PENDING: bool
  // The collector aborts the recorded upload of a claimed key before it
  // deletes the object.
  const GC_ABORTS: bool
  // The abort comes before the deletion. The variant deletes first.
  const ABORT_BEFORE_DELETE: bool

  // The archiver lease of the PostgreSQL catalog and its fencing token, and
  // the switches that are true in the implementation.
  const LEASE: bool
  // Bound: the acquisitions that hand out a new token.
  const MAX_TOKENS: int
  // PublishWindow checks the lease and its token inside its transaction.
  const FENCE_PUBLICATION: bool
  // CompactWindows does the same.
  const FENCE_REPLACEMENT: bool
  // An acquisition of an unowned or expired lease takes the next token.
  const FRESH_TOKENS: bool
  // An acquisition refuses while another owner's lease is live.
  const ACQUIRE_REFUSES_HELD: bool

  type Obj = Absent | Good | Bad
  type Entry = NoRec | Pending | Retired | Deleting
  type APc = AIdle | ALoaded | ARecorded | APutData | APutIndex | AGotData | AGotIndex
  type GPc = GIdle | GDeleting | GForget | GDefer
  // The state of the multipart upload of an attempt's index, as its process
  // knows it: after the previous request. MFailed: a request failed and the
  // client's own abort is next.
  type MPc = MNo | MCreated | MRecorded | MPart1 | MParts | MFailed

  // The pcs of a compactor or a backfiller: the state after the previous call.
  type RPc = RIdle | RLoaded | RSelected | RStaged | RRecorded | RPutData | RPutIndex | RGotData | RGotIndex

  // A published window or compacted span of the base windows [lo, hi). Its
  // objects are the ones of attempt att, which stands for its digest. fill:
  // the base windows whose late sample it holds.
  type Window = { lo: int, hi: int, att: int, fill: Set[int] }
  // A pass of the compactor or a run of the backfiller. cov, st: the coverage
  // that the compactor read. [lo, hi): the span to replace. src: the stored
  // windows that the pass selected. n: the source objects read so far. att:
  // the attempt of the new pack. adds: the late samples that a backfill adds.
  // who, tok: the archiver whose lease the pass runs under, and its token.
  // from, wraps, onward: the compactor's search. from: the base window at which
  // the first Select starts, 0 when one Select covers all buckets. wraps: the
  // next Select is the second one, of the buckets before `from`; src then
  // holds what the first found. onward: the search position after the pass,
  // once it has a candidate.
  type Rep = { pc: RPc, cov: int, st: int, lo: int, hi: int, src: Set[Window], n: int, att: int, adds: Set[int], mp: MPc,
               who: int, tok: int, from: int, wraps: bool, onward: int }
  // tok: the token of the lease that the pass's view of the catalog carries.
  type Arch = { pc: APc, att: int, idx: int, gen: int, mp: MPc, tok: int }
  // The lease row: its owner (0: none), the last token handed out, and
  // whether the database's clock is before its expiry.
  type Lease = { owner: int, token: int, live: bool }
  // retired: the claimed keys that were retired, for the witnesses. uploads:
  // the claimed keys for which the claim returned an upload ID. aborted:
  // those whose upload this pass aborted.
  type Gc = { pc: GPc, todo: Set[int], rank: int -> int, deleted: Set[int], failed: Set[int], retired: Set[int],
              uploads: Set[int], aborted: Set[int] }
  // lo, hi: the range of a bfLoad, and the base window of a lateWrite.
  type Last = { name: str, who: int, outcome: str, t: int, lo: int, hi: int }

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
    comp: Rep,
    bf: Rep,
    resume: int -> int,       // the search position of each process's compactor, 0 at the start (process 0: without the lease)
    late: Set[int],           // the base windows for which the source holds a late sample
    replacements: int,        // ghost: the replacements committed
    lost: Set[int],           // ghost: attempts whose replacement committed and lost its reply
    mpu: int -> int,          // S3: the parts of the key's open multipart upload, -1 without one
    uploads: Set[int],        // the keys whose ledger record holds an upload ID
    reclaimed: Set[int],      // ghost: keys whose upload held parts when the collector aborted it
    lease: Lease,
    held: int -> int,         // the token that each archiver process holds, 0 without one
    draining: Set[int],       // the processes whose renewal failed: they start no pass, and release
    granted: Set[(int, int)], // ghost: every (token, owner) that an acquisition handed out
    maxToken: int,            // history: the newest token of a committed publication or compaction
    minToken: int,            // history: the oldest token of a commit, 0 before the first
    fencingBroken: bool,      // history: a commit came after one with a newer token
    unleased: bool,           // history: a commit was made outside the lease of its process
    leaseBroken: bool,        // history: a live lease was taken or changed, or an ended one came back
    fenced: int,              // ghost: commits that only the lease check refused
    fencedStale: bool,        // ghost: the lease check refused a commit after a commit with a newer token
    // History, for the properties about steps (see WindowsAppendOnly).
    appendOnlyBroken: bool,
    immutableBroken: bool,
    samplesLost: bool,
  }

  var s: State
  // The step taken, for the tests that replay a trace and for the witnesses.
  var last: Last

  def KEYS: Set[int] = 1.to(2 * MAX_ATTEMPTS)
  def idxKey(a: int): int = 2 * a - 1
  def dataKey(a: int): int = 2 * a
  def keysOf(a: int): Set[int] = Set(idxKey(a), dataKey(a))

  def publishedKeys(st: State): Set[int] = st.windows.map(w => keysOf(w.att)).flatten()
  // The published window that holds base window i, if any.
  def covering(st: State, i: int): Set[Window] = st.windows.filter(w => w.lo <= i and i < w.hi)

  def idleArch: Arch = { pc: AIdle, att: 0, idx: 0, gen: 0, mp: MNo, tok: 0 }
  def idleGc: Gc = { pc: GIdle, todo: Set(), rank: KEYS.mapBy(_ => 0), deleted: Set(), failed: Set(), retired: Set(),
                     uploads: Set(), aborted: Set() }

  def idleRep: Rep = { pc: RIdle, cov: 0, st: 0, lo: 0, hi: 0, src: Set(), n: 0, att: 0, adds: Set(), mp: MNo, who: 0, tok: 0,
                       from: 0, wraps: false, onward: 0 }

  def did(name: str, who: int, outcome: str, t: int): Last = { name: name, who: who, outcome: outcome, t: t, lo: 0, hi: 0 }
  def didAt(name: str, lo: int, hi: int, outcome: str): Last = { name: name, who: 0, outcome: outcome, t: 0, lo: lo, hi: hi }

  // An injected outcome is within the fault budget.
  def allowed(st: State, o: str, outcomes: Set[str]): bool =
    outcomes.contains(o) and (o == "ok" or st.faults < MAX_FAULTS)

  def charge(st: State, o: str): State = if (o == "ok") st else { ...st, faults: st.faults + 1 }

  def setArch(st: State, a: int, x: Arch): State = { ...st, arch: st.arch.set(a, x) }

  // The upload ID is a column of the ledger record: a claim keeps it, and it
  // goes with a record that is consumed, forgotten or written anew.
  def setLedger(st: State, ks: Set[int], rec: Entry): State =
    { ...st, ledger: st.ledger.keys().mapBy(k => if (ks.contains(k)) rec else st.ledger.get(k)),
      uploads: if (rec == Deleting) st.uploads else st.uploads.exclude(ks) }

  // Gives the records of keys the next time.
  def stamp(st: State, ks: Set[int]): State =
    { ...st, seq: st.seq + 1, at: st.at.keys().mapBy(k => if (ks.contains(k)) st.seq + 1 else st.at.get(k)) }

  // The buckets of the instance end here: the last of its complete ones.
  def bucketsEnd: int = (NUM_WINDOWS / TARGET) * TARGET

  // A search position that differs from the start of the order. At or before
  // the retained start nothing lies before the position, and behind the last
  // bucket that this instance can complete nothing lies behind it: in both
  // cases one Select covers every bucket, as from the start.
  def position(st: State, p: int): int = if (p <= st.start or p >= bucketsEnd) 0 else p

  // Only the order of the record times matters. This keeps the times dense:
  // the n-th oldest time is n, and a key without a record has time 0. It
  // changes no order, and keeps the reachable states few. The same for the
  // search positions that make no difference (position).
  def dense(st: State): State = {
    val recorded = KEYS.filter(k => st.ledger.get(k) != NoRec)
    val times = recorded.map(k => st.at.get(k))
    { ...st,
      seq: times.size(),
      at: KEYS.mapBy(k => if (recorded.contains(k)) times.filter(u => u <= st.at.get(k)).size() else 0),
      resume: st.resume.keys().mapBy(a => position(st, st.resume.get(a))) }
  }

  // ---------------------------------------------------------------------------
  // Properties about steps
  //
  // WindowsAppendOnly is a property of every step: `[][P]_vars` in
  // spec/VmtierPublication.tla. TLC checks invariants here, so every action
  // writes its next state through `stepTo`, which evaluates P on the step and
  // remembers a failure in a history variable. A reachable state has
  // appendOnlyBroken exactly when some step on the way to it broke P, so the
  // invariant `not(appendOnlyBroken)` holds if and only if every step from a
  // reachable state satisfies P: the same statement as the temporal one, for
  // this model's steps. While P holds the variable is constant, so it adds no
  // state. What it does not cover: an action that would not use `stepTo` (every
  // action below does, and init has no step), and the fields that a window
  // row has only in the TLA+ model (its generation and fencing token).

  // P: the retained start never moves back, and a published window stays,
  // is retired, is replaced by a wider span that covers it (compaction), or
  // is replaced by a window of the same bounds (backfill). The TLA+ model
  // allows the last only together with compaction, because its backfill
  // requires compaction; here an instance may have backfill alone.
  def keepsWindows(a: State, b: State): bool = and {
    a.start <= b.start,
    a.windows.forall(x => or {
      b.windows.contains(x),
      x.hi <= b.start,
      b.windows.exists(y => and {
        y.lo <= x.lo, x.hi <= y.hi,
        or {
          COMPACT and y.hi - y.lo > x.hi - x.lo,
          BACKFILL and y.lo == x.lo and y.hi == x.hi,
        },
      }),
    }),
  }

  // A late sample that a published window holds is still held after the
  // step, unless its base window is retired: no replacement loses a stored
  // sample.
  def keepsSamples(a: State, b: State): bool =
    a.windows.forall(x => x.fill.forall(i =>
      i < b.start or b.windows.exists(y => y.lo <= i and i < y.hi and y.fill.contains(i))))

  // The next state of a step from s.
  def stepTo(st: State): State = {
    val d = dense(st)
    { ...d,
      appendOnlyBroken: d.appendOnlyBroken or not(keepsWindows(s, d)),
      // S-OBJ-4: the object of a key that was published before the step is
      // the same after it.
      immutableBroken: d.immutableBroken or publishedKeys(s).exists(k => d.objects.get(k) != s.objects.get(k)),
      samplesLost: d.samplesLost or not(keepsSamples(s, d)) }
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
      comp: idleRep,
      bf: idleRep,
      resume: ARCHIVERS.union(Set(0)).mapBy(_ => 0),
      late: Set(),
      replacements: 0,
      lost: Set(),
      mpu: KEYS.mapBy(_ => -1),
      uploads: Set(),
      reclaimed: Set(),
      lease: { owner: 0, token: 0, live: false },
      held: ARCHIVERS.mapBy(_ => 0),
      draining: Set(),
      granted: Set(),
      maxToken: 0,
      minToken: 0,
      fencingBroken: false,
      unleased: false,
      leaseBroken: false,
      fenced: 0,
      fencedStale: false,
      appendOnlyBroken: false,
      immutableBroken: false,
      samplesLost: false,
    }),
    last' = did("init", 0, "ok", 0),
  }

  // ---------------------------------------------------------------------------
  // The archiver

  // ---------------------------------------------------------------------------
  // The lease (internal/catalog/postgres_lease.go)
  //
  // One row holds the owner, the fencing token and the expiry. The model has
  // no clock: `leaseExpire` is the moment at which the database's clock
  // passes the expiry, and nothing tells the holder. A process that holds a
  // token gives every pass a view of the catalog that carries the token
  // (Postgres.Fenced), and PublishWindow and CompactWindows commit only while
  // the row still has that owner and token and is live.
  //
  // The archivers are the processes that compete for the lease. A process
  // that stops is not modeled with the lease: a new process has a new owner
  // name, and what it finds is a lease that expires.

  def leaseValid(st: State, a: int, tok: int): bool =
    st.lease.live and st.lease.owner == a and st.lease.token == tok

  // The lease check of a commit; `fence` is the switch of its transaction.
  def fenceOk(st: State, fence: bool, a: int, tok: int): bool = not(LEASE) or not(fence) or leaseValid(st, a, tok)

  // A commit of the process a with the token tok. MonotoneFencing is a
  // property of the order of commits and CommitsUnderLease one of the row at
  // the commit; both are kept in history variables as WindowsAppendOnly is.
  // `unleased` reads the row itself, not `leaseValid`, so it does not depend
  // on the check that it is about.
  def committedWith(st: State, a: int, tok: int): State =
    if (not(LEASE)) st
    else { ...st, maxToken: if (tok > st.maxToken) tok else st.maxToken,
           minToken: if (st.minToken == 0 or tok < st.minToken) tok else st.minToken,
           fencingBroken: st.fencingBroken or tok < st.maxToken,
           unleased: st.unleased or not(st.lease.live) or st.lease.owner != a or st.lease.token != tok }

  // A commit that only the lease check refused.
  def refusedWith(st: State, tok: int): State =
    { ...st, fenced: st.fenced + 1, fencedStale: st.fencedStale or tok < st.maxToken }

  // A call of the process a changed the row from `before` to `after`.
  // LeaseExclusive is a property of that change: a live lease ends only by
  // its owner's release (the expiry is a step of its own), and a lease that
  // ended becomes live only with a newer token.
  def leaseChanged(st: State, a: int, after: Lease): State =
    val before = st.lease
    val released = after == { ...before, owner: 0, live: false } and before.owner == a
    val taken = before.live and after != before and not(released)
    val revived = not(before.live) and after.live and after.token <= before.token
    { ...st, lease: after, leaseBroken: st.leaseBroken or taken or revived }

  // AcquireLease: an unowned or expired lease gets the next token; the live
  // lease of the same owner is returned as it is (the retry after a lost
  // reply); a live lease of another owner refuses (ErrLeaseHeld).
  // A process acquires only when none of its passes is in flight:
  // runArchiveLeadership waits for its archive work to drain before the loop
  // returns to the acquisition.
  def drained(st: State, a: int): bool =
    st.arch.get(a).pc == AIdle and (st.comp.pc == RIdle or st.comp.who != a)

  action leaseAcquire(a: int, o: str): bool = all {
    LEASE,
    s.held.get(a) == 0,
    drained(s, a),
    allowed(s, o, Set("ok", "fail", "lost")),
    val refused = ACQUIRE_REFUSES_HELD and s.lease.live and s.lease.owner != a
    val same = s.lease.live and s.lease.owner == a
    val row = if (same or refused) s.lease
               else { owner: a, token: if (FRESH_TOKENS) s.lease.token + 1 else (if (s.lease.token == 0) 1 else s.lease.token), live: true }
    all {
      // A lost reply needs a lease to lose, and the tokens are bounded.
      o == "lost" implies not(refused),
      (o != "fail" and not(same) and not(refused)) implies s.lease.token < MAX_TOKENS,
      val granted = o != "fail" and not(refused)
      s' = stepTo({ ...leaseChanged(charge(s, o), a, if (granted) row else s.lease),
        granted: if (granted) s.granted.union(Set((row.token, a))) else s.granted,
        held: if (o == "ok" and not(refused)) s.held.set(a, row.token) else s.held }),
      last' = did("leaseAcquire", a, o, 0),
    },
  }

  // The database's clock passes the expiry of the lease.
  action leaseExpire: bool = all {
    LEASE,
    s.lease.live,
    s' = stepTo({ ...s, lease: { ...s.lease, live: false } }),
    last' = did("leaseExpire", 0, "ok", 0),
  }

  // RenewLease extends only a live acquisition of this owner and token. The
  // model has no expiry time, so a renewal changes nothing; what it decides
  // is whether the process goes on. After a refusal, an error or a lost
  // reply the process drains: it starts no pass, keeps its token and releases
  // it when its passes have ended (runArchiveLeadership).
  action leaseRenew(a: int, o: str): bool = all {
    LEASE,
    s.held.get(a) > 0,
    not(s.draining.contains(a)),
    allowed(s, o, Set("ok", "fail", "lost")),
    val valid = leaseValid(s, a, s.held.get(a))
    all {
      o == "lost" implies valid,
      s' = stepTo({ ...charge(s, o), draining: if (o == "ok" and valid) s.draining else s.draining.union(Set(a)) }),
      last' = did("leaseRenew", a, o, 0),
    },
  }

  // ReleaseLease gives the acquisition up and keeps the token counter. It
  // changes the row only when the row still has this token and this owner or
  // none. The process has no pass in flight, and holds no token afterwards
  // whatever the call returns.
  action leaseRelease(a: int, o: str): bool = all {
    LEASE,
    s.held.get(a) > 0,
    drained(s, a),
    allowed(s, o, Set("ok", "fail", "lost")),
    val mine = s.lease.token == s.held.get(a) and (s.lease.owner == a or s.lease.owner == 0)
    all {
      // A lost reply needs a release to lose: the catalog refuses the
      // release of a lease that is not this process's (ErrLeaseLost).
      o == "lost" implies mine,
      s' = stepTo({ ...leaseChanged(charge(s, o), a, if (o != "fail" and mine) { ...s.lease, owner: 0, live: false } else s.lease),
        held: s.held.set(a, 0),
        // The next lease has a compactor of its own.
        resume: s.resume.set(a, 0),
        draining: s.draining.exclude(Set(a)) }),
      last' = did("leaseRelease", a, o, 0),
    },
  }

  // RunPass reads the generation and the coverage, and takes the next window.
  action archLoad(a: int, o: str): bool = all {
    s.arch.get(a).pc == AIdle,
    LEASE implies (s.held.get(a) > 0 and not(s.draining.contains(a))),
    s.coverage < NUM_WINDOWS,
    s.attempts < MAX_ATTEMPTS,
    allowed(s, o, Set("ok", "fail")),
    s' = stepTo(if (o == "ok")
           setArch({ ...s, attempts: s.attempts + 1 }, a,
                   { pc: ALoaded, att: if (FRESH_KEYS) s.attempts + 1 else s.coverage + 1, idx: s.coverage, gen: s.generation, mp: MNo, tok: s.held.get(a) })
         else charge(s, o)),
    last' = did("archLoad", a, o, 0),
  }

  // RecordPendingObjects refuses the keys of attempt att: one of them has a
  // ledger record already, or a published window names it. The attempt ends.
  def recordRefused(st: State, att: int): bool =
    RECORD_REFUSES_KNOWN and keysOf(att).exists(k => st.ledger.get(k) != NoRec or publishedKeys(st).contains(k))

  // RecordPendingObjects: both keys of the attempt, in one transaction.
  action archRecord(a: int, o: str): bool = all {
    s.arch.get(a).pc == ALoaded,
    allowed(s, o, Set("ok", "fail", "lost")),
    val x = s.arch.get(a)
    val refused = recordRefused(s, x.att)
    all {
      // A lost reply needs a record to lose.
      o == "lost" implies not(refused),
      val recorded = if (o != "fail" and RECORD_BEFORE_PUT and not(refused)) stamp(setLedger(s, keysOf(x.att), Pending), keysOf(x.att)) else s
      s' = stepTo(setArch(charge(recorded, o), a, if (o == "ok" and not(refused)) { ...x, pc: ARecorded } else idleArch)),
      last' = did("archRecord", a, o, 0),
    },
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
    s' = stepTo(setArch(charge(afterPut(s, dataKey(x.att), o), o), a,
                 if (o == "ok" or o == "torn") { ...x, pc: APutData } else idleArch)),
    last' = did("archPutData", a, o, 0),
  }

  action archPutIndex(a: int, o: str): bool = all {
    not(MULTIPART),
    s.arch.get(a).pc == APutData,
    allowed(s, o, Set("ok", "fail", "lost", "torn", "partial")),
    val x = s.arch.get(a)
    val acked = o == "ok" or o == "torn"
    val stored = afterPut(s, idxKey(x.att), o)
    // The variant records the keys only after both uploads returned.
    val recorded = if (acked and not(RECORD_BEFORE_PUT)) stamp(setLedger(stored, keysOf(x.att), Pending), keysOf(x.att)) else stored
    s' = stepTo(setArch(charge(recorded, o), a, if (acked) { ...x, pc: APutIndex } else idleArch)),
    last' = did("archPutIndex", a, o, 0),
  }

  // ---------------------------------------------------------------------------
  // Multipart upload of the index object (S3.putMultipart)
  //
  // `call` names the request: "create", "record", "part", "complete" or
  // "abort". The process makes them in this order, the part twice, and after
  // a request that returned an error it makes the abort and ends its attempt.
  // A create that returned an error gave the client no upload ID, so no
  // abort follows it.

  def mpAt(mp: MPc, call: str): bool = or {
    call == "create" and mp == MNo,
    call == "record" and mp == MCreated,
    call == "part" and (mp == MRecorded or mp == MPart1),
    call == "complete" and mp == MParts,
    call == "abort" and mp == MFailed,
  }

  def mpOutcomes(call: str): Set[str] =
    if (call == "complete") Set("ok", "fail", "lost", "torn") else Set("ok", "fail", "lost")

  // Whether the request takes effect when it reaches its server.
  // RecordMultipartUpload requires a pending record without an upload ID (the
  // variant: any record). A part and the completion require the upload to
  // exist; the completion finds both parts, because only this process adds
  // them. An abort takes effect only on an upload that exists: S3 refuses the
  // abort of an upload that is gone (NoSuchUpload), and a refusal has no
  // reply to lose. A lost reply of that refusal is the outcome fail: no
  // effect and an error.
  def mpTakes(st: State, k: int, call: str): bool =
    if (call == "record")
      (if (UPLOAD_NEEDS_PENDING) st.ledger.get(k) == Pending else st.ledger.get(k) != NoRec) and not(st.uploads.contains(k))
    else if (call == "part") st.mpu.get(k) >= 0
    else if (call == "complete") st.mpu.get(k) == 2
    else if (call == "abort") st.mpu.get(k) >= 0
    else true

  def setMpu(st: State, k: int, n: int): State = { ...st, mpu: st.mpu.set(k, n) }

  // The state after the request, the upload state that the process knows
  // then, and whether its attempt ends (ends) or the upload is done (done).
  def mpCall(st: State, k: int, mp: MPc, call: str, o: str): { st: State, mp: MPc, ends: bool, done: bool } = {
    val takes = o != "fail" and mpTakes(st, k, call)
    val good = o == "ok" and takes
    if (call == "create")
      // The variant goes on to the parts without the record.
      { st: if (takes) setMpu(st, k, 0) else st, mp: if (RECORD_UPLOAD) MCreated else MRecorded, ends: not(good), done: false }
    else if (call == "record")
      { st: if (takes) { ...st, uploads: st.uploads.union(Set(k)) } else st, mp: if (good) MRecorded else MFailed, ends: false, done: false }
    else if (call == "part")
      { st: if (takes) setMpu(st, k, st.mpu.get(k) + 1) else st,
        mp: if (not(good)) MFailed else if (mp == MRecorded) MPart1 else MParts, ends: false, done: false }
    else if (call == "complete") {
      // The object exists and the upload is gone. torn: the object does not
      // hold the uploaded bytes, and the request returned success.
      val acked = takes and (o == "ok" or o == "torn")
      { st: if (takes) setMpu(afterPut(st, k, o), k, -1) else st, mp: if (acked) MNo else MFailed, ends: false, done: acked }
    } else
      // The attempt ends whatever the abort returns.
      { st: if (takes) setMpu(st, k, -1) else st, mp: MNo, ends: true, done: false }
  }

  // A lost reply and a damaged object need an effect.
  def mpAllowed(st: State, k: int, mp: MPc, call: str, o: str): bool = and {
    MULTIPART,
    mpAt(mp, call),
    allowed(st, o, mpOutcomes(call)),
    (o == "lost" or o == "torn") implies mpTakes(st, k, call),
  }

  action archMp(a: int, call: str, name: str, o: str): bool = all {
    s.arch.get(a).pc == APutData,
    mpAllowed(s, idxKey(s.arch.get(a).att), s.arch.get(a).mp, call, o),
    val x = s.arch.get(a)
    val r = mpCall(s, idxKey(x.att), x.mp, call, o)
    s' = stepTo(setArch(charge(r.st, o), a,
           if (r.ends) idleArch else if (r.done) { ...x, pc: APutIndex, mp: MNo } else { ...x, mp: r.mp })),
    last' = did(name, a, o, 0),
  }

  action archMpCreate(a: int, o: str): bool = archMp(a, "create", "archMpCreate", o)
  action archMpRecord(a: int, o: str): bool = archMp(a, "record", "archMpRecord", o)
  action archMpPart(a: int, o: str): bool = archMp(a, "part", "archMpPart", o)
  action archMpComplete(a: int, o: str): bool = archMp(a, "complete", "archMpComplete", o)
  action archMpAbort(a: int, o: str): bool = archMp(a, "abort", "archMpAbort", o)

  // One read back: the attempt continues only when the object holds the
  // bytes that were uploaded.
  def readBackOk(st: State, k: int, o: str): bool =
    o == "ok" and (st.objects.get(k) == Good or not(READ_BACK))

  action archGetData(a: int, o: str): bool = all {
    s.arch.get(a).pc == APutIndex,
    allowed(s, o, Set("ok", "fail")),
    val x = s.arch.get(a)
    s' = stepTo(setArch(charge(s, o), a, if (readBackOk(s, dataKey(x.att), o)) { ...x, pc: AGotData } else idleArch)),
    last' = did("archGetData", a, o, 0),
  }

  action archGetIndex(a: int, o: str): bool = all {
    s.arch.get(a).pc == AGotData,
    allowed(s, o, Set("ok", "fail")),
    val x = s.arch.get(a)
    s' = stepTo(setArch(charge(s, o), a, if (readBackOk(s, idxKey(x.att), o)) { ...x, pc: AGotIndex } else idleArch)),
    last' = did("archGetIndex", a, o, 0),
  }

  // PublishWindow commits when no window of this index is published (a
  // committed window with other keys is an error), the generation and the
  // coverage end are the ones the pass read, and both keys are pending.
  def canPublish(st: State, x: Arch): bool = and {
    covering(st, x.idx).size() == 0,
    CHECK_GENERATION implies (st.generation == x.gen and st.coverage == x.idx),
    // The variant accepts a record in any state, also a claimed one.
    keysOf(x.att).forall(k => if (REQUIRE_PENDING) st.ledger.get(k) == Pending else st.ledger.get(k) != NoRec),
  }

  action archPublish(a: int, o: str): bool = all {
    s.arch.get(a).pc == AGotIndex,
    allowed(s, o, Set("ok", "fail", "lost")),
    val x = s.arch.get(a)
    val leaseOk = fenceOk(s, FENCE_PUBLICATION, a, x.tok)
    val commits = o != "fail" and canPublish(s, x) and leaseOk
    // A lost reply needs a commit to lose.
    all {
      o == "lost" implies commits,
      val committed = { ...committedWith(s, a, x.tok),
        windows: s.windows.union(Set({ lo: x.idx, hi: x.idx + 1, att: x.att, fill: Set() })),
        coverage: x.idx + 1,
        generation: s.generation + 1,
      }
      val after = if (not(commits)) (if (o != "fail" and canPublish(s, x)) refusedWith(s, x.tok) else s)
                 else if (CONSUME_PENDING) setLedger(committed, keysOf(x.att), NoRec)
                 else committed
      s' = stepTo(setArch(charge(after, o), a, idleArch)),
      last' = did("archPublish", a, o, 0),
    },
  }

  action archCrash(a: int): bool = all {
    not(LEASE),
    s.arch.get(a).pc != AIdle,
    s.crashes < MAX_CRASHES,
    s' = stepTo(setArch({ ...s, crashes: s.crashes + 1 }, a, idleArch)),
    last' = did("archCrash", a, "ok", 0),
  }

  // ---------------------------------------------------------------------------
  // Cold retention

  // RetireWindows removes the oldest window or span and records its keys as
  // retired. The start moves to its end.
  action retire = all {
    RETAIN,
    s.start < s.coverage,
    s.windows.exists(w => w.lo == s.start),
    val oldest = s.windows.filter(w => w.lo == s.start)
    val ks = oldest.map(w => keysOf(w.att)).flatten()
    val removed = { ...s, windows: s.windows.exclude(oldest), start: oldest.fold(s.start, (e, w) => if (w.hi > e) w.hi else e) }
    val retired = if (RETIRE_RECORDS) stamp(setLedger(removed, ks, Retired), ks) else removed
    s' = stepTo(if (RETIRE_KEEPS_OBJECTS) retired
                else { ...retired, objects: retired.objects.keys().mapBy(k => if (ks.contains(k)) Absent else retired.objects.get(k)) }),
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
                   deleted: Set(), failed: Set(), retired: ks.filter(k => s.ledger.get(k) == Retired),
                   uploads: ks.filter(k => s.uploads.contains(k)), aborted: Set() }
      s' = stepTo({ ...charge(marked, o), claims: s.claims + 1, gc: if (o == "ok" and not(refused)) pass else idleGc }),
      last' = did("gcClaim", 0, o, t),
    },
  }

  // The next claimed key, in the order of the claim.
  def nextKey(g: Gc): Set[int] = g.todo.filter(j => g.todo.forall(i => g.rank.get(j) <= g.rank.get(i)))

  // The next key has a recorded upload, and the collector has made neither
  // of its two calls for the key (deleteClaimed): the first call is next.
  // `aborted` holds the keys whose first call succeeded.
  def firstCall(g: Gc): Set[int] =
    if (GC_ABORTS) nextKey(g).filter(k => g.uploads.contains(k) and not(g.aborted.contains(k))) else Set()
  // The second call of such a key is next.
  def secondCall(g: Gc): Set[int] =
    if (GC_ABORTS) nextKey(g).filter(k => g.uploads.contains(k) and g.aborted.contains(k)) else Set()

  // AbortMultipartUpload of the next key's recorded upload. An upload that
  // is gone already (completed, or aborted by its client) is no error. After
  // an error the key waits for the next pass. The abort is the first call for
  // the key and the deletion the second; the variant has the other order.
  action gcAbort(o: str): bool = all {
    s.gc.pc == GDeleting,
    (if (ABORT_BEFORE_DELETE) firstCall(s.gc) else secondCall(s.gc)).size() > 0,
    allowed(s, o, Set("ok", "fail", "lost")),
    // A lost reply needs an upload to abort, as mpTakes says: the abort of
    // an upload that is gone is refused, and the client sees the refusal.
    o == "lost" implies nextKey(s.gc).exists(j => s.mpu.get(j) >= 0),
    val g = s.gc
    val k = nextKey(g)
    // The key leaves the pass after its second call, and after an error.
    val leaves = o != "ok" or not(ABORT_BEFORE_DELETE)
    val todo = if (leaves) g.todo.exclude(k) else g.todo
    val held = k.filter(j => s.mpu.get(j) > 0)
    s' = stepTo({ ...charge(s, o),
      mpu: s.mpu.keys().mapBy(j => if (k.contains(j) and o != "fail") -1 else s.mpu.get(j)),
      reclaimed: if (o != "fail") s.reclaimed.union(held) else s.reclaimed,
      gc: { ...g, todo: todo, pc: if (todo.size() == 0) GForget else GDeleting,
            aborted: if (o == "ok") g.aborted.union(k) else g.aborted,
            deleted: if (o == "ok" and not(ABORT_BEFORE_DELETE)) g.deleted.union(k) else g.deleted,
            failed: if (o == "ok") g.failed else g.failed.union(k) },
    }),
    last' = did("gcAbort", 0, o, 0),
  }

  // The collector deletes its claimed keys in the order of the claim.
  action gcDelete(o: str): bool = all {
    s.gc.pc == GDeleting,
    (if (ABORT_BEFORE_DELETE) firstCall(s.gc) else secondCall(s.gc)).size() == 0,
    allowed(s, o, Set("ok", "fail", "lost")),
    val g = s.gc
    val k = nextKey(g)
    // In the variant the deletion is the first call of a key with a recorded
    // upload: the key stays in the pass for its abort.
    val stays = o == "ok" and firstCall(g).size() > 0
    val todo = if (stays) g.todo else g.todo.exclude(k)
    s' = stepTo({ ...charge(s, o),
      objects: s.objects.keys().mapBy(j => if (k.contains(j) and o != "fail") Absent else s.objects.get(j)),
      gc: { ...g, todo: todo, pc: if (todo.size() == 0) GForget else GDeleting,
            aborted: if (stays) g.aborted.union(k) else g.aborted,
            deleted: if (o == "ok" and not(stays)) g.deleted.union(k) else g.deleted,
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
    s' = stepTo({ ...charge(done, o), gc: if (o == "ok") { ...g, pc: GDefer } else idleGc }),
    last' = did("gcForget", 0, o, 0),
  }

  // DeferClaimedObjects moves the keys that were not deleted behind the
  // other claimed keys.
  action gcDefer(o: str): bool = all {
    s.gc.pc == GDefer,
    allowed(s, o, Set("ok", "fail", "lost")),
    val ks = s.gc.failed.filter(k => s.ledger.get(k) == Deleting)
    val done = if (o == "fail" or ks.size() == 0) s else stamp(s, ks)
    s' = stepTo({ ...charge(done, o), gc: idleGc }),
    last' = did("gcDefer", 0, o, 0),
  }

  action gcCrash = all {
    s.gc.pc != GIdle,
    s.crashes < MAX_CRASHES,
    s' = stepTo({ ...s, crashes: s.crashes + 1, gc: idleGc }),
    last' = did("gcCrash", 0, "ok", 0),
  }

  // ---------------------------------------------------------------------------
  // Replacements: the compactor and the backfiller
  //
  // Both stage one pack with uploadPackReadBack, as an attempt of the
  // archiver does, and commit through replaceWindows. c is true for the
  // compactor and false for the backfiller.

  def rep(st: State, c: bool): Rep = if (c) st.comp else st.bf
  // A pass of the compactor that ends here has tried its candidate: the
  // search position moves (RunPass: setResume), whether the span was merged or
  // not. The steps that end a pass otherwise do not use setRep: a search
  // without a candidate, a lost lease and a crash.
  def setRep(st: State, c: bool, x: Rep): State =
    if (not(c)) { ...st, bf: x }
    else { ...st, comp: x, resume: if (x.pc == RIdle) st.resume.set(st.comp.who, st.comp.onward) else st.resume }

  // The source windows of a pass in time order: the number of those before w.
  def before(x: Rep, w: Window): int = x.src.filter(v => v.lo < w.lo).size()

  // The key of the next source object that the pass reads: for each source
  // window its index, then its payload.
  def sourceKey(x: Rep): Set[int] =
    x.src.filter(w => before(x, w) == x.n / 2).map(w => if (x.n % 2 == 0) idxKey(w.att) else dataKey(w.att))

  // One read of a source object. The pass continues only when the object
  // holds the published bytes: loadSourcePack compares the length and the
  // checksum with the catalog's. `adds` are the late samples that the new
  // pack will add; a backfill that has read its window and has nothing to add
  // ends without a further call. The last read takes the attempt number.
  action repGet(c: bool, name: str, o: str): bool = all {
    rep(s, c).pc == RSelected,
    allowed(s, o, Set("ok", "fail")),
    val x = rep(s, c)
    val good = o == "ok" and sourceKey(x).forall(k => s.objects.get(k) == Good)
    val isLast = x.n + 1 == 2 * x.src.size()
    val adds = if (c) Set() else s.late.filter(i => x.lo <= i and i < x.hi).exclude(x.src.map(w => w.fill).flatten())
    val stages = good and isLast and (c or adds.size() > 0)
    all {
      stages implies s.attempts < MAX_ATTEMPTS,
      s' = stepTo(setRep(if (stages) { ...s, attempts: s.attempts + 1 } else charge(s, o), c,
             if (stages) { ...x, pc: RStaged, n: x.n + 1, att: s.attempts + 1, adds: adds }
             else if (good and not(isLast)) { ...x, n: x.n + 1 }
             else idleRep)),
      last' = did(name, 0, o, 0),
    },
  }

  action repRecord(c: bool, name: str, o: str): bool = all {
    rep(s, c).pc == RStaged,
    allowed(s, o, Set("ok", "fail", "lost")),
    val x = rep(s, c)
    val refused = recordRefused(s, x.att)
    all {
      o == "lost" implies not(refused),
      val recorded = if (o != "fail" and RECORD_BEFORE_PUT and not(refused)) stamp(setLedger(s, keysOf(x.att), Pending), keysOf(x.att)) else s
      s' = stepTo(setRep(charge(recorded, o), c, if (o == "ok" and not(refused)) { ...x, pc: RRecorded } else idleRep)),
      last' = did(name, 0, o, 0),
    },
  }

  action repPutData(c: bool, name: str, o: str): bool = all {
    rep(s, c).pc == RRecorded,
    allowed(s, o, Set("ok", "fail", "lost", "torn", "partial")),
    val x = rep(s, c)
    s' = stepTo(setRep(charge(afterPut(s, dataKey(x.att), o), o), c,
           if (o == "ok" or o == "torn") { ...x, pc: RPutData } else idleRep)),
    last' = did(name, 0, o, 0),
  }

  action repPutIndex(c: bool, name: str, o: str): bool = all {
    not(MULTIPART),
    rep(s, c).pc == RPutData,
    allowed(s, o, Set("ok", "fail", "lost", "torn", "partial")),
    val x = rep(s, c)
    val acked = o == "ok" or o == "torn"
    val stored = afterPut(s, idxKey(x.att), o)
    val recorded = if (acked and not(RECORD_BEFORE_PUT)) stamp(setLedger(stored, keysOf(x.att), Pending), keysOf(x.att)) else stored
    s' = stepTo(setRep(charge(recorded, o), c, if (acked) { ...x, pc: RPutIndex } else idleRep)),
    last' = did(name, 0, o, 0),
  }

  // The multipart upload of the new pack's index, as archMp.
  action repMp(c: bool, call: str, name: str, o: str): bool = all {
    rep(s, c).pc == RPutData,
    mpAllowed(s, idxKey(rep(s, c).att), rep(s, c).mp, call, o),
    val x = rep(s, c)
    val r = mpCall(s, idxKey(x.att), x.mp, call, o)
    s' = stepTo(setRep(charge(r.st, o), c,
           if (r.ends) idleRep else if (r.done) { ...x, pc: RPutIndex, mp: MNo } else { ...x, mp: r.mp })),
    last' = did(name, 0, o, 0),
  }

  action repGetData(c: bool, name: str, o: str): bool = all {
    rep(s, c).pc == RPutIndex,
    allowed(s, o, Set("ok", "fail")),
    val x = rep(s, c)
    s' = stepTo(setRep(charge(s, o), c, if (readBackOk(s, dataKey(x.att), o)) { ...x, pc: RGotData } else idleRep)),
    last' = did(name, 0, o, 0),
  }

  action repGetIndex(c: bool, name: str, o: str): bool = all {
    rep(s, c).pc == RGotData,
    allowed(s, o, Set("ok", "fail")),
    val x = rep(s, c)
    s' = stepTo(setRep(charge(s, o), c, if (readBackOk(s, idxKey(x.att), o)) { ...x, pc: RGotIndex } else idleRep)),
    last' = did(name, 0, o, 0),
  }

  // The stored windows that start in [lo, hi): the rows that replaceWindows
  // reads.
  def storedIn(st: State, lo: int, hi: int): Set[Window] = st.windows.filter(w => lo <= w.lo and w.lo < hi)

  // The bounds of a set of windows, as numbers.
  def boundsOf(ws: Set[Window]): Set[int] = ws.map(w => w.lo * (NUM_WINDOWS + 1) + w.hi)

  // replaceWindows requires the new keys to be pending (useSQLiteObjectKey,
  // as a publication does).
  def canReplace(st: State, att: int): bool =
    not(REPLACE_CONSUMES) or
    keysOf(att).forall(k => if (REQUIRE_PENDING) st.ledger.get(k) == Pending else st.ledger.get(k) != NoRec)

  // The committed transaction: the stored windows `existing` leave, w enters,
  // the records of its keys are consumed, the superseded keys are recorded
  // as retired with one record time, and the generation advances.
  def replaced(st: State, existing: Set[Window], w: Window): State = {
    val old = existing.map(x => keysOf(x.att)).flatten()
    val switched = { ...st,
      windows: st.windows.exclude(existing).union(Set(w)),
      generation: if (COUNT_REPLACEMENTS) st.generation + 1 else st.generation,
      replacements: st.replacements + 1,
    }
    val consumed = if (REPLACE_CONSUMES and CONSUME_PENDING) setLedger(switched, keysOf(w.att), NoRec) else switched
    if (REPLACE_RECORDS) stamp(setLedger(consumed, old, Retired), old) else consumed
  }

  def noteLost(st: State, att: int, o: str): State = if (o == "lost") { ...st, lost: st.lost.union(Set(att)) } else st

  // ---------------------------------------------------------------------------
  // The compactor

  // findStreamCandidates makes no Select when the coverage that it read
  // holds no complete bucket.
  def selectable(cov: int, st: int): bool = (cov / TARGET) * TARGET > (st / TARGET) * TARGET

  // RunPass reads the coverage. Without a complete bucket the pass ends.
  // With the lease, the pass runs under the lease of the archiver process a
  // that holds a token (a is 0 without the lease).
  action compLoad(a: int, o: str): bool = all {
    COMPACT,
    s.comp.pc == RIdle,
    if (LEASE) ARCHIVERS.contains(a) and s.held.get(a) > 0 and not(s.draining.contains(a)) else a == 0,
    allowed(s, o, Set("ok", "fail")),
    s' = stepTo(if (o == "ok" and selectable(s.coverage, s.start))
           { ...s, comp: { ...idleRep, pc: RLoaded, cov: s.coverage, st: s.start, who: a, tok: if (LEASE) s.held.get(a) else 0,
                           // Behind the last complete bucket there is nothing
                           // to read: the pass begins with the second part,
                           // which is then the whole.
                           from: if (s.resume.get(a) < (s.coverage / TARGET) * TARGET) s.resume.get(a) else 0 } }
         else charge(s, o)),
    last' = did("compLoad", a, o, 0),
  }

  // The windows of bucket b that a pass with the coverage x.cov and the
  // start x.st takes: those that lie in the bucket, in a bucket that the
  // coverage completes, and not before the start (collectBucketCandidates).
  def bucketWindows(st: State, x: Rep, b: int): Set[Window] =
    st.windows.filter(w => and {
      w.lo >= x.st, w.lo / TARGET == b, w.hi <= (b + 1) * TARGET,
      (b + 1) * TARGET <= (x.cov / TARGET) * TARGET,
    })

  // The buckets that the pass's next Select covers. The position is the end of
  // a bucket, so it cuts none.
  def inPart(x: Rep, b: int): bool = if (x.wraps) b * TARGET < x.from else b * TARGET >= x.from

  // Select returns the stored windows. The pass takes the first bucket that
  // holds at least two of them; a bucket that is one span already is left.
  // After the first of two Selects the pass keeps what it found and makes the
  // second, unless it knows that more than one bucket is left. A failed Select
  // leaves the candidate of the other one.
  action compSelect(o: str): bool = all {
    s.comp.pc == RLoaded,
    allowed(s, o, Set("ok", "fail", "slow")),
    val x = s.comp
    val buckets = if (o == "ok") 0.to(NUM_WINDOWS / TARGET).filter(b => inPart(x, b) and bucketWindows(s, x, b).size() >= 2) else Set()
    val first = buckets.filter(b => buckets.forall(other => b <= other)).map(b => bucketWindows(s, x, b)).flatten()
    val src = if (x.src.size() > 0) x.src else first
    val more = buckets.size() >= (if (x.src.size() > 0) 1 else 2)
    val hi = src.fold(0, (m, w) => if (w.hi > m) w.hi else m)
    s' = stepTo(
           if (x.from > 0 and not(x.wraps) and not(more) and o != "slow")
             { ...charge(s, o), comp: { ...x, wraps: true, src: src } }
           else if (src.size() > 0)
             { ...charge(s, o), comp: { ...x, pc: RSelected, src: src, n: 0,
               lo: src.fold(NUM_WINDOWS, (m, w) => if (w.lo < m) w.lo else m), hi: hi,
               onward: if (o == "slow") 0 else hi } }
           // Nothing to try: the position stays, or a slow search resets it.
           else { ...charge(s, o), comp: idleRep, resume: if (o == "slow") s.resume.set(x.who, 0) else s.resume }),
    last' = did("compSelect", 0, o, 0),
  }

  action compGet(o: str): bool = repGet(true, "compGet", o)
  action compRecord(o: str): bool = repRecord(true, "compRecord", o)
  action compPutData(o: str): bool = repPutData(true, "compPutData", o)
  action compPutIndex(o: str): bool = repPutIndex(true, "compPutIndex", o)
  action compMpCreate(o: str): bool = repMp(true, "create", "compMpCreate", o)
  action compMpRecord(o: str): bool = repMp(true, "record", "compMpRecord", o)
  action compMpPart(o: str): bool = repMp(true, "part", "compMpPart", o)
  action compMpComplete(o: str): bool = repMp(true, "complete", "compMpComplete", o)
  action compMpAbort(o: str): bool = repMp(true, "abort", "compMpAbort", o)
  action compGetData(o: str): bool = repGetData(true, "compGetData", o)
  action compGetIndex(o: str): bool = repGetIndex(true, "compGetIndex", o)
  // The process stops, and the search position is lost. Between two passes
  // the step changes nothing else, so it is a step only when there is one.
  action compCrash: bool = all {
    s.comp.pc != RIdle or s.resume.get(s.comp.who) != 0,
    s.crashes < MAX_CRASHES,
    s' = stepTo({ ...s, crashes: s.crashes + 1, comp: idleRep, resume: s.resume.set(s.comp.who, 0) }),
    last' = did("compCrash", 0, "ok", 0),
  }

  // CompactWindows commits when the stored windows of the span are the ones
  // that the pass selected (checkCompactionMatch: the same number of rows,
  // contiguous over the span, with the expected digests) and the new keys are
  // pending. The new span holds the samples that the pass read.
  action compCommit(o: str): bool = all {
    s.comp.pc == RGotIndex,
    allowed(s, o, Set("ok", "fail", "lost")),
    val x = s.comp
    val existing = storedIn(s, x.lo, x.hi)
    // The variant compares the bounds only.
    val matched = if (CHECK_DIGESTS) existing == x.src else boundsOf(existing) == boundsOf(x.src)
    val wouldCommit = o != "fail" and matched and canReplace(s, x.att)
    val leaseOk = fenceOk(s, FENCE_REPLACEMENT, x.who, x.tok)
    val commits = wouldCommit and leaseOk
    all {
      o == "lost" implies commits,
      val w = { lo: x.lo, hi: x.hi, att: x.att, fill: x.src.map(v => v.fill).flatten() }
      val after = if (commits) noteLost(replaced(committedWith(s, x.who, x.tok), existing, w), x.att, o)
                  else if (wouldCommit) refusedWith(s, x.tok) else s
      // A lost lease (ErrLeaseLost, which the transaction checks first) stops
      // the pass before it moves its search position.
      s' = stepTo(if (o != "fail" and not(leaseOk)) { ...charge(after, o), comp: idleRep } else setRep(charge(after, o), true, idleRep)),
      last' = did("compCommit", 0, o, 0),
    },
  }

  // ---------------------------------------------------------------------------
  // The backfiller

  // An administrator writes a sample to the source for base window i, after
  // the window was published (ADR 0023). vmtier makes no call. No attempt of
  // an archiver for that window is in flight: an attempt compares its export
  // with the source after its read back, so a write under it ends it without
  // the publication call. That needs a second archiver whose attempt is
  // stale, and the model leaves it out (a recorded run of the code showed
  // it; docs/verification.md).
  action lateWrite(i: int): bool = all {
    BACKFILL,
    s.late.size() < MAX_LATE,
    not(s.late.contains(i)),
    s.start <= i, i < s.coverage,
    s.arch.keys().forall(a => s.arch.get(a).pc == AIdle or s.arch.get(a).idx != i),
    s' = stepTo({ ...s, late: s.late.union(Set(i)) }),
    last' = didAt("lateWrite", i, i + 1, "ok"),
  }

  // Run reads the catalog and checks the range. The administrator names the
  // bounds of a window that is stored now, so the range check passes.
  action bfLoad(lo: int, hi: int, o: str): bool = all {
    BACKFILL,
    s.bf.pc == RIdle,
    s.windows.exists(w => w.lo == lo and w.hi == hi),
    allowed(s, o, Set("ok", "fail")),
    s' = stepTo(if (o == "ok") { ...s, bf: { ...idleRep, pc: RLoaded, lo: lo, hi: hi } } else charge(s, o)),
    last' = didAt("bfLoad", lo, hi, o),
  }

  // storedWindows: the stored windows of the range must partition it. A
  // window that a compaction merged into a wider span, or that was retired,
  // ends the run.
  action bfSelect(o: str): bool = all {
    s.bf.pc == RLoaded,
    allowed(s, o, Set("ok", "fail")),
    val x = s.bf
    val src = s.windows.filter(w => w.lo == x.lo and w.hi == x.hi)
    s' = stepTo({ ...charge(s, o), bf: if (o == "ok" and src.size() == 1) { ...x, pc: RSelected, src: src, n: 0 } else idleRep }),
    last' = did("bfSelect", 0, o, 0),
  }

  action bfGet(o: str): bool = repGet(false, "bfGet", o)
  action bfRecord(o: str): bool = repRecord(false, "bfRecord", o)
  action bfPutData(o: str): bool = repPutData(false, "bfPutData", o)
  action bfPutIndex(o: str): bool = repPutIndex(false, "bfPutIndex", o)
  action bfMpCreate(o: str): bool = repMp(false, "create", "bfMpCreate", o)
  action bfMpRecord(o: str): bool = repMp(false, "record", "bfMpRecord", o)
  action bfMpPart(o: str): bool = repMp(false, "part", "bfMpPart", o)
  action bfMpComplete(o: str): bool = repMp(false, "complete", "bfMpComplete", o)
  action bfMpAbort(o: str): bool = repMp(false, "abort", "bfMpAbort", o)
  action bfGetData(o: str): bool = repGetData(false, "bfGetData", o)
  action bfGetIndex(o: str): bool = repGetIndex(false, "bfGetIndex", o)
  action bfCrash: bool = all {
    s.bf.pc != RIdle,
    s.crashes < MAX_CRASHES,
    s' = stepTo({ ...s, crashes: s.crashes + 1, bf: idleRep }),
    last' = did("bfCrash", 0, "ok", 0),
  }

  // BackfillWindow commits when exactly one stored window starts in the
  // range, with the bounds of the range and the digest that the run read
  // (checkBackfillMatch), and the new keys are pending. The new window has
  // the same bounds and holds the stored samples and the added ones.
  action bfCommit(o: str): bool = all {
    s.bf.pc == RGotIndex,
    allowed(s, o, Set("ok", "fail", "lost")),
    val x = s.bf
    val existing = storedIn(s, x.lo, x.hi)
    // The variant accepts any single stored window that starts in the range.
    val matched = if (BACKFILL_MATCHES) existing == x.src else existing.size() == 1
    val commits = o != "fail" and matched and canReplace(s, x.att)
    all {
      o == "lost" implies commits,
      // The variant builds the pack from the added samples alone.
      val stored = if (BACKFILL_KEEPS_STORED) x.src.map(v => v.fill).flatten() else Set()
      val w = { lo: x.lo, hi: x.hi, att: x.att, fill: stored.union(x.adds) }
      val after = if (commits) noteLost(replaced(s, existing, w), x.att, o) else s
      s' = stepTo({ ...charge(after, o), bf: idleRep }),
      last' = did("bfCommit", 0, o, 0),
    },
  }

  action compStep = {
    nondet o = Set("ok", "fail", "lost", "torn", "partial").oneOf()
    nondet who = ARCHIVERS.union(Set(0)).oneOf()
    any {
      compLoad(who, o),
      compSelect(o),
      compSelect("slow"),
      compGet(o),
      compRecord(o),
      compPutData(o),
      compPutIndex(o),
      all { MULTIPART, any { compMpCreate(o), compMpRecord(o), compMpPart(o), compMpComplete(o), compMpAbort(o) } },
      compGetData(o),
      compGetIndex(o),
      compCommit(o),
      compCrash,
    }
  }

  action bfStep = {
    nondet o = Set("ok", "fail", "lost", "torn", "partial").oneOf()
    nondet lo = 0.to(NUM_WINDOWS - 1).oneOf()
    nondet hi = 1.to(NUM_WINDOWS).oneOf()
    any {
      lateWrite(lo),
      bfLoad(lo, hi, o),
      bfSelect(o),
      bfGet(o),
      bfRecord(o),
      bfPutData(o),
      bfPutIndex(o),
      all { MULTIPART, any { bfMpCreate(o), bfMpRecord(o), bfMpPart(o), bfMpComplete(o), bfMpAbort(o) } },
      bfGetData(o),
      bfGetIndex(o),
      bfCommit(o),
      bfCrash,
    }
  }

  action step = any {
    nondet a = ARCHIVERS.oneOf()
    nondet o = Set("ok", "fail", "lost", "torn", "partial").oneOf()
    any {
      archLoad(a, o),
      archRecord(a, o),
      archPutData(a, o),
      archPutIndex(a, o),
      all { MULTIPART, any { archMpCreate(a, o), archMpRecord(a, o), archMpPart(a, o), archMpComplete(a, o), archMpAbort(a, o) } },
      archGetData(a, o),
      archGetIndex(a, o),
      archPublish(a, o),
      archCrash(a),
      all { LEASE, any { leaseAcquire(a, o), leaseRenew(a, o), leaseRelease(a, o) } },
    },
    all { LEASE, leaseExpire },
    retire,
    nondet o = Set("ok", "fail", "lost").oneOf()
    nondet t = 0.to(s.seq).oneOf()
    any {
      gcClaim(t, o),
      all { MULTIPART, gcAbort(o) },
      gcDelete(o),
      gcForget(o),
      gcDefer(o),
      gcCrash,
    },
    // The constant comes first, so that an instance without the process does
    // not pay for the choice of its arguments in every state.
    all { COMPACT, compStep },
    all { BACKFILL, bfStep },
  }

  // ---------------------------------------------------------------------------
  // Sampling
  //
  // The random simulator gives every enabled alternative of `step` the same
  // weight. An execution that reaches a backfill of a compacted span needs
  // about thirty-five calls that succeed, with no retirement in between;
  // 200,000 samples of `step` did not find one. scripts/spectrace.py therefore
  // samples the kept traces and the traces of the replacement instances with
  // `sampleStep`: seven times out of eight it takes a step of `progress`,
  // which holds the calls that succeed and are useful and a few chosen
  // faults (a lost commit, a failed record, a damaged upload, a retirement
  // under a compaction). Every execution of `sampleStep` is an execution of
  // `step`, so the traces are traces of the model. TLC checks `step`.
  action progress = any {
    // The lease: an acquisition, and at one such step in four an expiry, a
    // renewal or a release.
    nondet a = ARCHIVERS.oneOf()
    nondet l = 0.to(3).oneOf()
    all { LEASE, any {
      leaseAcquire(a, "ok"),
      all { l == 0, any { leaseExpire, leaseRenew(a, "ok"), leaseRelease(a, "ok"), leaseAcquire(a, "lost") } },
    } },
    nondet a = ARCHIVERS.oneOf()
    any {
      archLoad(a, "ok"), archRecord(a, "ok"), archPutData(a, "ok"), archPutIndex(a, "ok"),
      archGetData(a, "ok"), archGetIndex(a, "ok"), archPublish(a, "ok"),
      all { MULTIPART, any {
        archMpCreate(a, "ok"), archMpRecord(a, "ok"), archMpPart(a, "ok"), archMpComplete(a, "ok"), archMpAbort(a, "ok"),
        // A part that fails, so that the client aborts its upload; a
        // completion that damages the object or loses its reply.
        archMpPart(a, "fail"), archMpComplete(a, "torn"), archMpComplete(a, "lost"),
        // A creation that loses its reply, and an abort that fails: the
        // upload stays.
        archMpCreate(a, "lost"), archMpAbort(a, "fail"),
      } },
    },
    any {
      // A pass that would find a bucket to merge.
      all { not(LEASE), s.comp.pc == RIdle, selectable(s.coverage, s.start), s.windows.size() >= 2, compLoad(0, "ok") },
      nondet who = ARCHIVERS.oneOf()
      all { LEASE, s.comp.pc == RIdle, selectable(s.coverage, s.start), s.windows.size() >= 2, compLoad(who, "ok") },
      compSelect("ok"), compGet("ok"), compRecord("ok"), compPutData("ok"), compPutIndex("ok"),
      compGetData("ok"), compGetIndex("ok"), compCommit("ok"),
      // A commit that loses its reply, and the pass that follows it; a
      // record that fails and an upload that is damaged.
      compRecord("fail"), compPutData("torn"),
      all { MULTIPART, any { compMpCreate("ok"), compMpRecord("ok"), compMpPart("ok"), compMpComplete("ok"), compMpAbort("ok") } },
      compCommit("lost"),
      all { not(LEASE), s.lost.size() > 0, compLoad(0, "ok") },
      // With several buckets: a source that cannot be read, so that a pass
      // leaves its bucket behind the search position, and a Select of a
      // resumed pass that fails.
      all { bucketsEnd > TARGET, any {
        all { s.comp.n == 0, compGet("fail") },
        all { s.comp.from > 0, any { compSelect("fail"), compSelect("slow") } },
      } },
    },
    nondet lo = 0.to(NUM_WINDOWS - 1).oneOf()
    nondet hi = 1.to(NUM_WINDOWS).oneOf()
    any {
      lateWrite(lo),
      // A run for a window that lacks a late sample of the source.
      all {
        s.late.exists(i => lo <= i and i < hi and not(covering(s, i).exists(w => w.fill.contains(i)))),
        bfLoad(lo, hi, "ok"),
      },
      bfSelect("ok"), bfGet("ok"), bfRecord("ok"), bfPutData("ok"), bfPutIndex("ok"),
      bfGetData("ok"), bfGetIndex("ok"), bfCommit("ok"),
      all { MULTIPART, any { bfMpCreate("ok"), bfMpRecord("ok"), bfMpPart("ok"), bfMpComplete("ok"), bfMpAbort("ok") } },
      bfCommit("lost"),
      all { s.lost.size() > 0, bfLoad(lo, hi, "ok") },
    },
    // The collector, when a retired or superseded key waits for it.
    nondet t = 0.to(s.seq).oneOf()
    any {
      all { KEYS.exists(k => s.ledger.get(k) == Retired), gcClaim(t, "ok") },
      // A claim of a key whose recorded upload no process works on.
      all { MULTIPART, s.uploads.size() > 0, s.arch.keys().forall(a => s.arch.get(a).pc == AIdle), gcClaim(t, "ok") },
      // A claim under an upload in flight, at one such step in four: the
      // record of the upload ID or a request of the upload is then refused.
      nondet q = 0.to(3).oneOf()
      all { MULTIPART, q == 0, s.arch.keys().exists(a => s.arch.get(a).pc == APutData), gcClaim(t, "ok") },
      all { MULTIPART, gcAbort("ok") },
      // An abort of the collector that fails, at one such step in four, and
      // the claim of the pass after it.
      nondet q2 = 0.to(3).oneOf()
      all { MULTIPART, q2 == 0, gcAbort("fail") },
      all { MULTIPART, s.gc.pc == GIdle, KEYS.exists(k => s.ledger.get(k) == Deleting and s.uploads.contains(k)), gcClaim(0, "ok") },
      gcDelete("ok"), gcForget("ok"), gcDefer("ok"),
    },
    // A retirement under a pass that has selected its sources and read none,
    // at one such step in eight: more often, and few sampled passes commit.
    nondet r = 0.to(7).oneOf()
    all { r == 0, s.comp.pc == RSelected, s.comp.n == 0, retire },
  }

  action sampleStep = any { step, progress, progress, progress, progress, progress, progress, progress }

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

  // The published windows and spans partition the base windows from the
  // retained start to the coverage end: no gap and no overlap. A failed
  // attempt never advances coverage and no window is published twice.
  val CoverageContiguous = and {
    0 <= s.start, s.start <= s.coverage, s.coverage <= NUM_WINDOWS,
    s.windows.forall(w => w.lo < w.hi and s.start <= w.lo and w.hi <= s.coverage),
    0.to(NUM_WINDOWS - 1).forall(i => covering(s, i).size() == (if (s.start <= i and i < s.coverage) 1 else 0)),
  }

  // The generation counts the publications and the replacements: every
  // committed compaction or backfill once, also when its reply was lost.
  // (The TLA+ model states only a lower bound when compaction runs.)
  val GenerationCounts = s.generation == s.coverage + s.replacements

  // S-COV-3. See "Properties about steps".
  val WindowsAppendOnly = not(s.appendOnlyBroken)

  // S-OBJ-4. An object never changes once the catalog references it: no
  // step changes the object of a key that was published before the step
  // (`[][\A x \in windows : objects'[x.key] = objects[x.key]]_vars` in TLA+).
  // It is a history variable for the same reason as WindowsAppendOnly.
  // PublishedObjectsDurable implies it for a key that stays published; this
  // adds the step in which a key leaves the catalog.
  val ReferencedObjectsImmutable = not(s.immutableBroken)

  // No replacement loses a stored sample: a compaction keeps the samples of
  // the windows that it replaces, and a backfill only adds.
  val ReplacementsKeepSamples = not(s.samplesLost)

  // Every stored object is published, recorded in the ledger, or a stray:
  // nothing else is left behind for which no process is responsible.
  val StoredObjectsAccounted =
    KEYS.forall(k => s.objects.get(k) != Absent implies
      (publishedKeys(s).contains(k) or s.ledger.get(k) != NoRec or s.strays.contains(k)))

  // S-OBJ-5. An incomplete multipart upload that holds parts is one that the
  // collector will abort: its key has a ledger record, and the record holds
  // the upload ID. (An upload without a part holds no storage; the witness
  // NeverEmptyUploadLeft shows that one can stay.)
  val MultipartUploadsAccounted =
    KEYS.forall(k => s.mpu.get(k) > 0 implies (s.ledger.get(k) != NoRec and s.uploads.contains(k)))

  // S-OBJ-6. The collector leaves no object of an upload that it collected:
  // the index of an attempt whose key it forgot is absent. The abort comes
  // before the deletion, so a completion cannot store the object after the
  // collector deleted it. (A single PUT has no such guard: an upload that
  // lands after its key was forgotten stays, see NeverStrayAfterForget; the
  // age that a claim asks for is what prevents it.)
  val CollectedUploadsLeaveNothing =
    MULTIPART implies KEYS.forall(k => (k % 2 == 1 and s.forgotten.contains(k)) implies s.objects.get(k) == Absent)

  // S-LEASE-1. No publication or compaction commits after one that was made
  // with a newer fencing token. See "Properties about steps": the history
  // variable holds exactly when some commit on the way broke the order.
  val MonotoneFencing = not(s.fencingBroken)

  // S-LEASE-2. A fencing token is handed to one owner only.
  val TokensUnique = s.granted.forall(g => s.granted.forall(h => g._1 == h._1 implies g._2 == h._2))

  // S-LEASE-3. Every publication and compaction commits while the lease row
  // is live and names the committing process and the token of its pass.
  val CommitsUnderLease = not(s.unleased)

  // S-LEASE-4. A live lease ends only by its owner's release or by its
  // expiry, and a lease that ended becomes live only with a newer token.
  val LeaseExclusive = not(s.leaseBroken)

  // What holds also without the lease check (VmtierPublication_NoFencingCatalog.cfg).
  val CatalogConsistent = and {
    PublishedObjectsDurable,
    PublishedKeysUnrecorded,
    CoverageContiguous,
    GenerationCounts,
    StoredObjectsAccounted,
    WindowsAppendOnly,
    ReferencedObjectsImmutable,
  }

  val Safety = and {
    PublishedObjectsDurable,
    PublishedKeysUnrecorded,
    CollectorSparesPublished,
    CoverageContiguous,
    GenerationCounts,
    StoredObjectsAccounted,
    WindowsAppendOnly,
    ReferencedObjectsImmutable,
    ReplacementsKeepSamples,
    MultipartUploadsAccounted,
    CollectedUploadsLeaveNothing,
    MonotoneFencing,
    TokensUnique,
    CommitsUnderLease,
    LeaseExclusive,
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
  // A payload upload that returned an error: the attempt ends with it and
  // makes no further call. (The kept trace of this witness is the one that
  // detects an uploadPack which ignores the error of the PUT.)
  val NeverPayloadPutError =
    not(last.name == "archPutData" and last.outcome != "ok" and last.outcome != "torn"
        and s.arch.get(last.who).pc == AIdle)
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
  // --- Replacements

  // A compaction committed: a span of several base windows is published.
  val NeverCompacted = not(last.name == "compCommit" and last.outcome == "ok" and s.windows.exists(w => w.hi - w.lo > 1))
  // A backfill committed and its window holds a late sample.
  val NeverBackfilled = not(last.name == "bfCommit" and last.outcome == "ok" and s.windows.exists(w => w.fill.size() > 0))
  // A backfill of a compacted span is staged (the witness of the TLA+ model).
  val NeverBackfillsCompactedSpan = not(s.bf.pc == RStaged and s.bf.hi - s.bf.lo > 1)
  // A compaction that committed and lost its reply.
  val NeverLostCompaction = not(last.name == "compCommit" and last.outcome == "lost")
  // After such a compaction, the next pass reads the catalog and finds
  // nothing to compact: the replacement is not made a second time.
  val NeverCompactionRerunAfterLostReply =
    not(last.name == "compSelect" and last.outcome == "ok" and s.comp.pc == RIdle
        and s.windows.exists(w => s.lost.contains(w.att) and w.hi - w.lo > 1))
  // After a backfill that committed and lost its reply, the next run reads
  // the new window and finds nothing to add.
  val NeverBackfillRerunAfterLostReply =
    not(last.name == "bfGet" and last.outcome == "ok" and s.bf.pc == RIdle
        and s.windows.exists(w => s.lost.contains(w.att) and w.fill.size() > 0))
  // A compaction refused although nothing was injected, because a backfill
  // replaced one of its source windows after the pass selected them. The
  // collector made no claim, so the new keys are pending: only the
  // comparison of the digests refuses the commit.
  val NeverStaleCompactionRefused =
    not(last.name == "compCommit" and last.outcome == "ok" and s.replacements == 1
        and s.windows.exists(w => w.hi - w.lo == 1 and w.fill.size() > 0)
        and s.claims == 0)
  // A backfill refused although nothing was injected, because a compaction
  // merged its window into a span after the run selected it. The window is
  // the first of the span, so that the span starts in the backfill's range:
  // with no claim of the collector, only the comparison of the bounds and of
  // the digest refuses it.
  val NeverStaleBackfillRefused =
    not(last.name == "bfCommit" and last.outcome == "ok" and s.replacements == 1
        and s.windows.exists(w => w.hi - w.lo > 1 and w.fill.size() == 0)
        and s.late.contains(0)
        and s.claims == 0)
  // The collector deleted the object of a superseded key: nothing is
  // retired, so the retired key came from a replacement.
  val NeverCollectedSuperseded =
    not(last.name == "gcDelete" and last.outcome == "ok" and s.start == 0 and s.replacements > 0
        and s.gc.retired.exists(k => s.gc.deleted.contains(k)))
  // A compacted span was retired: with compaction alone, a replacement
  // happened and both base windows left in one retirement.
  val NeverRetiredSpan = not(last.name == "retire" and not(BACKFILL) and s.replacements > 0 and s.start == 2)
  // A pass found a source object missing: its window was retired and the
  // collector deleted the object after the pass selected the window.
  // A backfill committed for a window that held a late sample already: the
  // new pack must hold that sample too.
  val NeverBackfilledFilledWindow =
    not(last.name == "bfCommit" and last.outcome == "ok" and s.windows.exists(w => w.fill.size() > 1))
  // A publication refused although nothing was injected and no key was
  // claimed: a compaction advanced the generation after the archiver's pass
  // read it.
  val NeverPublicationRefusedByCompaction =
    not(last.name == "archPublish" and last.outcome == "ok" and s.claims == 0 and s.replacements > 0
        and s.coverage < NUM_WINDOWS and s.attempts > s.coverage + s.replacements and s.faults == 0 and s.crashes == 0
        and s.arch.keys().forall(a => s.arch.get(a).pc == AIdle) and s.comp.pc == RIdle)
  // A backfill of a span committed the late sample of its second base
  // window: the export of every base window of the span is in the pack.
  val NeverBackfilledSecondWindowOfSpan =
    not(last.name == "bfCommit" and last.outcome == "ok" and s.windows.exists(w => w.hi - w.lo > 1 and w.fill.contains(1)))
  // The read back of a compacted pack found a damaged upload and ended the
  // pass, with nothing injected into the read itself.
  val NeverCompactionReadBackCaught =
    not(last.name == "compGetData" and last.outcome == "ok" and s.comp.pc == RIdle
        and KEYS.exists(k => s.objects.get(k) == Bad and s.ledger.get(k) == Pending))
  // The record of the keys of a compacted pack failed: the pass ends before
  // any upload.
  val NeverCompactionRecordError =
    not(last.name == "compRecord" and last.outcome == "fail" and s.comp.pc == RIdle)
  // --- The search position

  // A resumed pass merged a later bucket while an earlier one still holds its
  // windows: the first pass of a compactor takes the earlier one.
  val NeverCompactedLaterBucketFirst =
    not(last.name == "compCommit" and last.outcome == "ok" and s.start == 0
        and s.windows.exists(w => w.hi - w.lo > 1 and w.lo >= TARGET)
        and s.windows.filter(w => w.hi <= TARGET).size() >= 2)
  // The second Select of a resumed pass gave the candidate: the pass wrapped
  // around. The bucket behind the position is one span already, so the first
  // Select found nothing.
  val NeverCompactionWrapped =
    not(last.name == "compSelect" and last.outcome == "ok" and s.comp.pc == RSelected and s.comp.lo < s.comp.from
        and s.windows.exists(w => w.lo == s.comp.from and w.hi - w.lo > 1))
  // The same after a first Select that failed: the bucket behind the position
  // still holds its windows.
  val NeverCompactionWrappedAfterError =
    not(last.name == "compSelect" and last.outcome == "ok" and s.comp.pc == RSelected and s.comp.lo < s.comp.from
        and bucketWindows(s, s.comp, s.comp.from / TARGET).size() >= 2)
  // The second Select took too long and failed: the pass tries the candidate
  // of the first, and the next pass starts from the beginning.
  val NeverSearchTimedOutWithCandidate =
    not(last.name == "compSelect" and last.outcome == "slow" and s.comp.pc == RSelected)
  // --- Multipart uploads

  // A window whose index went through a multipart upload is published.
  val NeverMultipartPublished = not(MULTIPART and last.name == "archPublish" and last.outcome == "ok" and s.coverage > 0)
  // The client aborted its own upload after a request of the upload or the
  // record of its upload ID returned an error.
  val NeverClientAborted =
    not(last.name == "archMpAbort" and last.outcome == "ok" and s.crashes == 0 and s.claims == 0 and s.arch.get(last.who).pc == AIdle)
  // The collector aborted an upload that held parts: its process had stopped,
  // its own abort had failed, or the claim came while the upload was in
  // flight.
  val NeverCollectorAbortedParts = s.reclaimed.size() == 0
  // The collector's abort of an upload that holds parts failed: the key is
  // not deleted and not forgotten.
  val NeverCollectorAbortFailed =
    not(last.name == "gcAbort" and last.outcome == "fail" and KEYS.exists(k => s.mpu.get(k) > 0 and s.gc.failed.contains(k)))
  // The collector's abort found no upload, and the key goes on to its
  // deletion: the upload had completed, so S3 refused the abort
  // (NoSuchUpload), which is no error (ADR 0018). Seed 357 of the weekly
  // model-based test had a lost reply of this abort, which the model then
  // allowed and the code cannot see (ADR 0026).
  val NeverCollectorAbortFoundNoUpload =
    not(last.name == "gcAbort" and last.outcome == "ok"
        and KEYS.exists(k => s.gc.aborted.contains(k) and s.gc.todo.contains(k) and s.objects.get(k) != Absent))
  // A later pass aborted an upload with parts that an earlier pass had
  // claimed: the key was deferred with its upload ID.
  val NeverAbortedOnSecondPass =
    not(last.name == "gcAbort" and last.outcome == "ok" and s.claims == 2 and s.crashes == 0
        and s.gc.aborted.exists(k => s.reclaimed.contains(k)) and s.forgotten.size() == 0)
  // The catalog refused to record an upload ID, with nothing injected: the
  // collector had claimed the key.
  val NeverUploadRecordRefused =
    not(last.name == "archMpRecord" and last.outcome == "ok" and s.arch.get(last.who).mp == MFailed)
  // S3 refused a part or the completion, with nothing injected: the
  // collector had aborted the upload.
  val NeverUploadRefusedAfterCollectorAbort =
    not((last.name == "archMpPart" or last.name == "archMpComplete") and last.outcome == "ok"
        and s.arch.get(last.who).mp == MFailed)
  // A completion that lost its reply: the object is stored, and the attempt
  // ends with an abort that finds no upload.
  val NeverLostCompletion = not(last.name == "archMpComplete" and last.outcome == "lost")
  // An upload without parts that no process works on and that no ledger
  // record names: the reply of its creation was lost, its record and its
  // abort failed, or its process stopped before the record. Nothing in
  // vmtier aborts it (docs/verification.md).
  val NeverEmptyUploadLeft =
    not(KEYS.exists(k => s.mpu.get(k) == 0 and not(s.uploads.contains(k)))
        and s.arch.keys().forall(a => s.arch.get(a).pc == AIdle) and s.comp.pc == RIdle and s.bf.pc == RIdle)
  // A compaction whose index went through a multipart upload committed.
  val NeverMultipartCompacted =
    not(MULTIPART and last.name == "compCommit" and last.outcome == "ok" and s.windows.exists(w => w.hi - w.lo > 1))
  // --- The lease

  // A publication that only the lease check refused: the generation and the
  // coverage that its archiver read were current, and its lease had expired
  // or had changed hands. (`fenced` counts every such refusal of the run; the
  // other conjuncts make this publication the refused one.)
  val NeverPublicationFenced = not(last.name == "archPublish" and last.outcome == "ok" and s.fenced > 0 and s.replacements == 0
                                   and s.comp.pc == RIdle and s.attempts == s.coverage + 1)
  // The same with a lease that expired and that no other process took over:
  // only the expiry tells the row from a valid one.
  val NeverExpiredLeaseRefused = not(last.name == "archPublish" and last.outcome == "ok" and s.fenced > 0 and s.replacements == 0
                                     and s.comp.pc == RIdle and s.attempts == s.coverage + 1 and s.held.get(last.who) > 0
                                     and not(s.lease.live) and s.lease.owner == last.who and s.lease.token == s.held.get(last.who))
  // A compaction that only the lease check refused (the instance has no
  // fault, so no other refusal reaches this state).
  val NeverCompactionFenced = not(last.name == "compCommit" and last.outcome == "ok" and s.fenced > 0 and s.replacements == 0)
  // A second process took the lease over after it expired.
  val NeverTakenOver = not(last.name == "leaseAcquire" and last.outcome == "ok" and s.lease.token == 2 and s.held.get(last.who) == 2)
  // An acquisition refused because another process holds a live lease.
  val NeverLeaseHeld = not(last.name == "leaseAcquire" and last.outcome == "ok" and s.held.get(last.who) == 0 and s.lease.live)
  // A renewal refused: the lease had expired or changed hands, and the
  // process drains.
  val NeverRenewRefused = not(last.name == "leaseRenew" and last.outcome == "ok" and s.draining.contains(last.who))
  // A renewal failed or its reply was lost while the lease was still valid:
  // the process drains and then releases a row that is its own.
  val NeverDrainsValidLease = not(last.name == "leaseRenew" and last.outcome != "ok" and s.lease.live and s.lease.owner == last.who
                                  and s.draining.contains(last.who))
  // The lease check refused a process after its successor committed: the
  // case that S-LEASE-1 is about.
  val NeverFencedAfterSuccessor = not(last.name == "archPublish" and last.outcome == "ok" and s.fencedStale)
  // A release that cleared the row.
  val NeverReleased = not(last.name == "leaseRelease" and last.outcome == "ok" and s.lease.owner == 0 and s.lease.token > 0)
  // A release by a process whose lease another process had taken over: the
  // row stays as it is.
  val NeverStaleRelease = not(last.name == "leaseRelease" and last.outcome == "ok" and s.lease.live and s.lease.owner != last.who)
  // Windows published under two tokens: the second holder went on where the
  // first stopped.
  val NeverPublishedUnderTwoTokens = not(last.name == "archPublish" and last.outcome == "ok" and s.maxToken == 2 and s.minToken == 1 and s.coverage == 2
                                         and s.arch.get(last.who).pc == AIdle and s.fenced == 0 and s.faults == 0 and s.attempts == 2
                                         and s.held.get(last.who) == 2 and s.generation == 2)
  val NeverSourceGone =
    not(last.name == "compGet" and last.outcome == "ok" and s.comp.pc == RIdle and s.replacements == 0 and s.start > 0)
}

// The implementation: one archiver at a time (the SQLite catalog has one owner
// process), two windows, three attempts, two faults, one crash and two claims
// of at most four keys.
module lifecycle_impl {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 2, MAX_FAULTS = 2, MAX_CRASHES = 1, BATCH = 4,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Two archivers that hold the same catalog state, as two PostgreSQL archivers
// do while a lease changes hands (the TLA+ model has the lease). Smaller
// bounds: two attempts, one fault, no crash, one claim.
module lifecycle_two_archivers {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 2, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 1, MAX_CRASHES = 0, BATCH = 4,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Keys derived from the window instead of a fresh nonce, and a record that
// does not refuse a known key (VmtierPublication_ReusedKeys.cfg has no
// ledger): two archivers take the same window, one publishes it, and the
// upload of the other overwrites the published objects. No collector and no
// retention, so that this is the only way to the violation. The Go mutant
// reuse-attempt-keys keeps the refusal of the catalog: there the second
// attempt of a window fails at its record.
module lifecycle_reused_keys {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 2, MAX_ATTEMPTS = 2, MAX_CLAIMS = 0, MAX_FAULTS = 1, MAX_CRASHES = 0, BATCH = 4,
    FRESH_KEYS = false, RECORD_REFUSES_KNOWN = false, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A retirement that removes the objects of its window in the same step: no
// published object is ever damaged, so PublishedObjectsDurable holds, and
// the objects change in the step in which their keys leave the catalog.
module lifecycle_retire_deletes_objects {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 2, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 1, MAX_CRASHES = 0, BATCH = 4,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = false, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A claim of one key at a time, so that a pass ends between the two keys of
// an attempt.
module lifecycle_batch_one {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 3, MAX_FAULTS = 1, MAX_CRASHES = 1, BATCH = 1,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Variants: each removes one mechanism, and a property must catch it.

// Publication without the read back: a torn upload is published.
module lifecycle_no_read_back {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 1, MAX_CRASHES = 0, BATCH = 4,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true,
    READ_BACK = false,
    RECORD_BEFORE_PUT = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Keys recorded after their uploads: a crash in between leaves an object
// that no ledger record names.
module lifecycle_record_after_put {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 1, BATCH = 4,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true,
    RECORD_BEFORE_PUT = false,
    READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A claim that leaves its keys pending: the collector deletes the objects of
// an attempt that then publishes.
module lifecycle_claim_without_mark {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    CLAIM_MARKS = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Publication that accepts a ledger record in any state: an attempt whose
// keys the collector has claimed publishes, and the collector then deletes
// its objects.
module lifecycle_publish_claimed_keys {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    REQUIRE_PENDING = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Publication that leaves the ledger records: the keys stay pending after
// they are published, and only the claim's own check keeps the collector
// from them.
module lifecycle_publish_keeps_records {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    REQUIRE_PENDING = true, CONSUME_PENDING = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// The same without the claim's check: the collector deletes published objects.
module lifecycle_publish_keeps_records_unchecked {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    REQUIRE_PENDING = true, CONSUME_PENDING = false, CLAIM_REFUSES_PUBLISHED = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Publication without the generation and coverage check: an archiver that
// read the catalog before another one published and the window was retired
// publishes the window again.
module lifecycle_no_generation_check {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 2, MAX_ATTEMPTS = 2, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    CHECK_GENERATION = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A collector that forgets every claimed key, deleted or not: an object whose
// deletion failed stays without a record.
module lifecycle_forget_undeleted {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 1, MAX_CLAIMS = 1, MAX_FAULTS = 2, MAX_CRASHES = 0, BATCH = 4,
    FORGET_ONLY_DELETED = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, RETIRE_RECORDS = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A retirement that records nothing: the objects of the retired window stay
// without a record.
module lifecycle_retire_unrecorded {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 1, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    RETIRE_RECORDS = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// ---------------------------------------------------------------------------
// Replacements: compaction and backfill. Separate small instances, so that
// lifecycle_impl keeps its size.

// Compaction as implemented: two windows that one pass merges into one span,
// against the archiver, Cold retention and the collector. Three attempts (two
// publications and one compaction, or a retry instead), one fault, one crash,
// one claim. The witnesses are checked on this instance.
module lifecycle_compact {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 1, MAX_FAULTS = 1, MAX_CRASHES = 1, BATCH = 4,
    COMPACT = true, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// The same with two faults, so that a damaged upload and a lost reply fit in
// one execution. Safety only: a witness costs a search of the whole instance.
module lifecycle_compact_two_faults {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 1, MAX_FAULTS = 2, MAX_CRASHES = 1, BATCH = 4,
    COMPACT = true, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Backfill as implemented: one window, one late sample, three attempts (the
// publication, a backfill and a retry), two faults, one crash, one claim.
module lifecycle_backfill {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 3, MAX_CLAIMS = 1, MAX_FAULTS = 2, MAX_CRASHES = 1, BATCH = 4,
    COMPACT = false, BACKFILL = true, RETAIN = true, TARGET = 2, MAX_LATE = 1,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Both: two publications, their compaction and a backfill, in any order that
// four attempts allow, so that a backfill replaces a compacted span and each
// of the two finds the other's replacement at its commit. No fault, no
// crash, one claim; Cold retention is off to bound the instance, as in
// VmtierPublication_BackfillSpan.cfg.
module lifecycle_replace {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 4, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = true, RETAIN = false, TARGET = 2, MAX_LATE = 1,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Variants of the replacement transaction: each removes one mechanism, and a
// property must catch it.

// A compaction that does not record the superseded keys: the objects of the
// two source windows stay without a record (VmtierPublication_CompactUnrecorded.cfg).
module lifecycle_compact_unrecorded {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    REPLACE_RECORDS = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A backfill that does not record the superseded keys: the objects of the
// replaced window stay without a record (VmtierPublication_BackfillUnrecorded.cfg).
module lifecycle_backfill_unrecorded {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = false, BACKFILL = true, RETAIN = false, TARGET = 2, MAX_LATE = 1,
    REPLACE_RECORDS = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A replacement that neither requires nor consumes the pending records of its
// new keys: the keys of the compacted span stay pending after they are
// published.
module lifecycle_replace_keeps_records {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    REPLACE_CONSUMES = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A backfill that accepts any stored window that starts in its range: after
// a compaction merged its window into a span, it replaces the span by a
// window of the old, narrower bounds.
module lifecycle_backfill_changes_bounds {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 4, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = true, RETAIN = false, TARGET = 2, MAX_LATE = 1,
    BACKFILL_MATCHES = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A compaction that compares only the bounds of the stored windows: after a
// backfill replaced one of its sources, it commits a span built from the old
// source, without the sample that the backfill added.
module lifecycle_compact_stale_sources {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 4, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = true, RETAIN = false, TARGET = 2, MAX_LATE = 1,
    CHECK_DIGESTS = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A replacement that does not advance the generation: a reader that compares
// generations cannot tell that the windows changed.
module lifecycle_replace_uncounted {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    COUNT_REPLACEMENTS = false, BACKFILL_KEEPS_STORED = true,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Three windows, so that the archiver works on the third while the first two
// are compacted: a compaction changes the generation under an attempt, and
// the third window is alone in a bucket that the coverage does not complete.
// Four attempts, no fault, no crash, one claim.
module lifecycle_compact_three {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 3, MAX_ATTEMPTS = 4, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Two buckets, so that the search position of a compactor makes a difference:
// a pass can leave the first bucket behind it, take the second one, and wrap
// around. In every other instance one bucket at most is ever complete, and the
// position is always at the start. Six attempts (four publications, and two
// compactions or a retry), two faults, one crash, no claim, no retirement.
module lifecycle_compact_resume {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 4, MAX_ATTEMPTS = 6, MAX_CLAIMS = 0, MAX_FAULTS = 2, MAX_CRASHES = 1, BATCH = 4,
    COMPACT = true, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A backfill of a window that holds a late sample already: the first window
// is backfilled, both are compacted, the second gains a late sample, and the
// span is backfilled. Five attempts, two late samples, no fault, no crash, no
// claim, no retirement. ReplacementsKeepSamples says something about a
// backfill only here: in the other instances a backfilled window held no
// late sample before.
module lifecycle_backfill_span {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 5, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = true, RETAIN = false, TARGET = 2, MAX_LATE = 2,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A backfill whose pack holds only the added samples: the late sample that
// the span held is lost.
module lifecycle_backfill_drops_stored {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 5, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = true, RETAIN = false, TARGET = 2, MAX_LATE = 2,
    BACKFILL_KEEPS_STORED = false,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// ---------------------------------------------------------------------------
// Multipart uploads of the index object.

// Multipart upload as implemented, against the collector, crashes and Cold
// retention (VmtierPublication_Multipart.cfg): one window, two attempts, two
// faults (a failed request and a failed abort), one crash, two claims.
module lifecycle_multipart {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 2, MAX_CLAIMS = 2, MAX_FAULTS = 2, MAX_CRASHES = 1, BATCH = 4,
    COMPACT = false, BACKFILL = false, RETAIN = true, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = true, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Multipart upload with compaction (VmtierPublication_MultipartCompact.cfg):
// two windows and their compaction, three attempts, one fault, one crash, one
// claim, no retirement.
module lifecycle_multipart_compact {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 1, MAX_FAULTS = 1, MAX_CRASHES = 1, BATCH = 4,
    COMPACT = true, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = true, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Parts uploaded without the record of the upload ID: from the first part
// the upload holds parts that no record names (VmtierPublication_MultipartUnrecorded.cfg).
module lifecycle_multipart_unrecorded {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 1, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 1, BATCH = 4,
    COMPACT = false, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = true, RECORD_UPLOAD = false, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// An upload ID recorded on a key that the collector has claimed: the claim
// returned no upload ID, so the collector deletes and forgets the key without
// an abort, and the parts that the attempt then uploads stay.
module lifecycle_multipart_record_claimed {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 1, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 1, BATCH = 4,
    COMPACT = false, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = true, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = false, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A collector that deletes and forgets a claimed key without the abort of
// its recorded upload: the parts of the attempt stay.
module lifecycle_multipart_no_abort {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 1, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 1, BATCH = 4,
    COMPACT = false, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = true, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = false, ABORT_BEFORE_DELETE = true,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// A collector that deletes the object before it aborts the recorded upload:
// a completion between the two calls stores the object again, and the
// collector forgets the key.
module lifecycle_multipart_delete_first {
  import lifecycle(
    ARCHIVERS = Set(1), NUM_WINDOWS = 1, MAX_ATTEMPTS = 1, MAX_CLAIMS = 1, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = false, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = true, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = false,
    LEASE = false, MAX_TOKENS = 0, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// ---------------------------------------------------------------------------
// The archiver lease and its fencing token (the PostgreSQL catalog). Two
// processes compete for the lease; no collector, no Cold retention and no
// process that stops.

// The lease as implemented: two windows, three attempts, two tokens, one
// fault (VmtierPublication.cfg and VmtierPublication_TwoWindows.cfg have the
// lease with two archivers).
module lifecycle_lease {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 0, MAX_FAULTS = 1, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = false, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = true, MAX_TOKENS = 2, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Compaction under the lease (VmtierPublication_Compact.cfg): two windows and
// their compaction, three attempts, two tokens, no fault.
module lifecycle_lease_compact {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = true, MAX_TOKENS = 2, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Publication without the lease check: a process whose lease another one
// took over publishes after its successor (VmtierPublication_NoFencing.cfg).
// The catalog stays consistent (VmtierPublication_NoFencingCatalog.cfg).
module lifecycle_lease_no_fencing {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 2, MAX_ATTEMPTS = 2, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = false, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = true, MAX_TOKENS = 2, FENCE_PUBLICATION = false, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// Compaction without the lease check: a process whose lease another one took
// over compacts after its successor published
// (VmtierPublication_CompactNoFencing.cfg).
module lifecycle_lease_compact_no_fencing {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 2, MAX_ATTEMPTS = 3, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = true, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = true, MAX_TOKENS = 2, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = false, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = true,
  ).*
}

// An acquisition that takes the live lease of another process: two processes
// work under a lease at the same time. The lease check still refuses the
// first one, so the catalog properties hold.
module lifecycle_lease_steals {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 1, MAX_ATTEMPTS = 1, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = false, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = true, MAX_TOKENS = 2, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = true, ACQUIRE_REFUSES_HELD = false,
  ).*
}

// An acquisition that hands out the token of the expired lease again: two
// processes hold the same token.
module lifecycle_lease_reused_token {
  import lifecycle(
    ARCHIVERS = Set(1, 2), NUM_WINDOWS = 1, MAX_ATTEMPTS = 1, MAX_CLAIMS = 0, MAX_FAULTS = 0, MAX_CRASHES = 0, BATCH = 4,
    COMPACT = false, BACKFILL = false, RETAIN = false, TARGET = 2, MAX_LATE = 0,
    FRESH_KEYS = true, RECORD_REFUSES_KNOWN = true, RETIRE_KEEPS_OBJECTS = true, RECORD_BEFORE_PUT = true, READ_BACK = true, REQUIRE_PENDING = true, CONSUME_PENDING = true, CHECK_GENERATION = true,
    CLAIM_MARKS = true, CLAIM_REFUSES_PUBLISHED = true, FORGET_ONLY_DELETED = true, RETIRE_RECORDS = true,
    CHECK_DIGESTS = true, BACKFILL_MATCHES = true, REPLACE_CONSUMES = true, REPLACE_RECORDS = true, COUNT_REPLACEMENTS = true, BACKFILL_KEEPS_STORED = true,
    MULTIPART = false, RECORD_UPLOAD = true, UPLOAD_NEEDS_PENDING = true, GC_ABORTS = true, ABORT_BEFORE_DELETE = true,
    LEASE = true, MAX_TOKENS = 2, FENCE_PUBLICATION = true, FENCE_REPLACEMENT = true, FRESH_TOKENS = false, ACQUIRE_REFUSES_HELD = true,
  ).*
}
