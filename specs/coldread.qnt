// -*- mode: Bluespec; -*-
/**
 * Cold reads against publication, Cold retention and garbage collection.
 *
 * A query selects a plan from the catalog (Reader.selectPacks:
 * Reader.CatalogStatus, then Repository.Select in one read snapshot), then
 * reads the plan's objects from the cache or the store, verifying each
 * checksum, until its deadline (the gateway's 30-second request cap).
 * Meanwhile archivers publish new windows, Cold retention retires the oldest
 * window of a stream (RetireWindows) and records its key in the object
 * ledger as retired, and garbage collection claims retired keys once they
 * reached their minimum age by the catalog's clock, deletes their objects and
 * forgets them (Collector.RunPass, ClaimUnpublishedObjects).
 *
 * AGENTS.md: "Missing, corrupt or timed-out Cold data is an error, never an
 * empty result; check catalog availability on every query, even with a warm
 * cache" and "Caches hold only immutable, checksum-verified bytes".
 * ADR 0007: "A query holding a plan selected before the retirement reads for
 * at most the gateway's 30-second request cap, far below that age."
 *
 * This model takes the publication protocol as given: spec/VmtierPublication.tla
 * checks that each publication is atomic, that coverage stays contiguous, and
 * that every published key names an immutable object holding exactly its
 * verified window (CoverageContiguous, ReferencedObjectsVerified,
 * ReferencedObjectsImmutable). Here a publication is one step that adds the
 * next window of a stream under a fresh key whose object is stored. Failed
 * attempts and their pending keys are not represented: no plan references
 * them, and the TLA+ model checks that collecting them never touches a
 * published object.
 *
 * Atomicity. Each step is one catalog transaction, one object request, or one
 * event:
 *   publish, gcClaim, gcForget, settle  one catalog transaction each;
 *   retireBegin, retireCommit  RetireWindows: the transaction reads the clock
 *               and records the keys, then commits. On PostgreSQL, queries keep
 *               selecting the window until the commit, which can come much
 *               later (a synchronous standby, a stalled process), so the two
 *               are separate steps, and publication waits for the commit (the
 *               catalog state row lock). On SQLite no query runs in between:
 *               its behaviors are a subset. The implementation writes the keys
 *               unsettled and settles them in a later transaction (after the
 *               commit, or in the next claim); the variant ages them from the
 *               time read inside the transaction, as the code did before. A
 *               retirement that rolls back is omitted: no property can tell it
 *               from one that never began;
 *   plan        Repository.Select: one read snapshot (REPEATABLE READ on
 *               PostgreSQL, one read transaction on SQLite). The variants
 *               without a snapshot split it into two reads, in the code's order
 *               (coverage, then windows) or the reverse;
 *   fetch       one plan object read: a cache hit, or a GET, its checksum
 *               check and cachePut. A GET is atomic with respect to deletion:
 *               a GET that overlaps a deletion either returns the stored bytes
 *               or fails, and both are covered;
 *   gcDelete    one DeleteObject;
 *   fault       an object lost or corrupted outside vmtier (a lifecycle rule,
 *               another catalog's retention, bit rot);
 *   catalogFault  a window row lost or shortened outside vmtier while its
 *               stream's coverage stays (a manual change of the database, a
 *               damaged index that hides the row), in the coldread_damaged_*
 *               instances only;
 *   tick, jump  the clocks advancing.
 * Time is discrete. The gateway measures its deadline on its own monotonic
 * clock (now); the catalog ages ledger records on its own wall clock
 * (now + skew). Both advance at the same rate; `jump` moves the catalog's
 * clock forward relative to the gateway's (an NTP step, a suspended gateway
 * host) and is a fault outside the stated assumption.
 *
 * Objects: 0 is absent, a key's own number is the verified content of that
 * key, and -1 is corrupt content. Keys are 1..KEYS; a key names one window.
 */
module coldread {
  const SOURCES: Set[str]
  const NUM_WINDOWS: int
  const QUERIES: Set[int]
  // The gateway's request cap (MaxRequestDuration), in ticks.
  const REQUEST_CAP: int
  // catalog.MinRetiredObjectAge, in ticks.
  const MIN_RETIRED_AGE: int
  // service.orphan_gc_min_age of the process that collects, in ticks. A
  // replica without cold_retention may run with a small one.
  const GC_MIN_AGE: int
  // Bounds.
  const MAX_TIME: int
  const MAX_RUNS: int
  const MAX_CLOCK_JUMP: int
  const MAX_STORAGE_FAULTS: int

  // Switches that are true in the implementation.
  // ClaimUnpublishedObjects ages retired keys by max(minAge, MinRetiredObjectAge).
  const CATALOG_FLOOR: bool
  // Select reads coverage and windows from one snapshot.
  const SNAPSHOT_SELECT: bool
  // Every query plans from the catalog; it fails when the catalog is unavailable.
  const PLAN_EVERY_QUERY: bool
  // Search checks its context once more after reading the last object.
  const CHECK_FINISH_DEADLINE: bool
  // A successful read can finish with a plan selected before retirement.
  const ALLOW_RETIRED_FINISH: bool
  // A missing object fails the query.
  const MISSING_IS_ERROR: bool
  // Reads compare checksums before using or caching bytes.
  const VERIFY_CHECKSUMS: bool
  // A retired key's age starts after the retirement commits.
  const AGE_FROM_COMMIT: bool
  // Without a snapshot: Select reads the coverage before the windows.
  const COVERAGE_FIRST: bool
  // Window compaction merges contiguous uncompacted windows into one span.
  const COMPACT: bool
  // An administrator's backfill replaces one published window or span with a
  // pack of the same bounds that holds its samples and added ones (ADR 0023).
  const BACKFILL: bool
  // Select fails when the windows it read leave a part of the query's range
  // inside a stream's [start, coverage) uncovered (ADR 0037).
  const CHECK_COVERAGE: bool
  // Bound of the window rows lost or shortened outside vmtier. With 0 the
  // catalog is what the TLA+ model checks (CatalogContiguous).
  const MAX_CATALOG_FAULTS: int

  type Ref = { src: str, idx: int, end: int, key: int }
  type Got = { key: int, bytes: int }
  type LedgerRec = NoRec | Unsettled | Retired(int) | Deleting

  type QPhase = QIdle | Planning | PlanHalf | Reading | QOk | QFailed(str)

  type Query = {
    phase: QPhase,
    lo: int,
    hi: int,
    begin: int,
    deadline: int,
    finishedAt: int,         // ghost: clock at success, fixed until reset
    plan: Set[Ref],
    planCov: str -> int,
    planStart: str -> int,
    got: Set[Got],
    covAtBegin: str -> int,   // ghost: the coverage when the query began
    fromCatalog: bool,        // ghost: the plan came from an available catalog
    runs: int,
  }

  type Snapshot = { valid: bool, windows: Set[Ref], cov: str -> int, start: str -> int }

  type State = {
    now: int,
    skew: int,
    catalogUp: bool,
    coverage: str -> int,     // coverage.end_ms, as a window index
    start: str -> int,        // coverage.start_ms, as a window index
    windows: Set[Ref],        // published windows and compacted spans
    nextKey: int,
    objects: int -> int,
    ledger: int -> LedgerRec,
    gcKey: int,               // the key the collector claimed, 0 when idle
    gcDeleted: bool,          // the collector deleted gcKey's object
    cache: int -> int,
    faults: int,
    faulted: Set[int],
    catalogFaults: int,
    lastPlan: Snapshot,       // the last plan, for the variant that reuses it
    retiring: Ref,            // the window of an open retirement transaction (key 0: none)
    compacting: Set[Ref],     // source windows of an open compaction transaction
    compactNew: Ref,          // replacement span of an open compaction transaction (key 0: none)
    retireAt: int,            // the catalog time that transaction read
    plannedRetiring: bool,    // ghost: a plan held a window being retired
    q: int -> Query,
  }

  var s: State
  var lastStep: str

  def KEYS: Set[int] = 1.to(SOURCES.size() * NUM_WINDOWS + (if (COMPACT) 1 else 0) + (if (BACKFILL) 1 else 0))
  def INDEXES: Set[int] = 0.to(NUM_WINDOWS - 1)

  def dbNow(st: State): int = st.now + st.skew

  def noRef: Ref = { src: "", idx: 0, end: 0, key: 0 }

  def retiredAge: int = if (CATALOG_FLOOR and MIN_RETIRED_AGE > GC_MIN_AGE) MIN_RETIRED_AGE else GC_MIN_AGE

  def inRange(qr: Query, r: Ref): bool = qr.lo < r.end and r.idx <= qr.hi

  def emptyQuery(runs: int): Query = {
    phase: QIdle, lo: 0, hi: 0, begin: 0, deadline: 0, finishedAt: -1, plan: Set(),
    planCov: SOURCES.mapBy(_ => 0), planStart: SOURCES.mapBy(_ => 0), got: Set(),
    covAtBegin: SOURCES.mapBy(_ => 0), fromCatalog: false, runs: runs,
  }

  def setQuery(st: State, i: int, qr: Query): State = { ...st, q: st.q.set(i, qr) }

  def failQuery(st: State, i: int, why: str): State =
    setQuery(st, i, { ...st.q.get(i), phase: QFailed(why) })

  def live(st: State, i: int): bool = st.now < st.q.get(i).deadline

  def fetchedKeys(qr: Query): Set[int] = qr.got.map(g => g.key)

  def addGot(st: State, i: int, k: int, bytes: int): State =
    setQuery(st, i, { ...st.q.get(i), got: st.q.get(i).got.union(Set({ key: k, bytes: bytes })) })

  action init = all {
    s' = {
      now: 0,
      skew: 0,
      catalogUp: true,
      coverage: SOURCES.mapBy(_ => 0),
      start: SOURCES.mapBy(_ => 0),
      windows: Set(),
      nextKey: 1,
      objects: KEYS.mapBy(_ => 0),
      ledger: KEYS.mapBy(_ => NoRec),
      gcKey: 0,
      gcDeleted: false,
      cache: KEYS.mapBy(_ => 0),
      faults: 0,
      faulted: Set(),
      catalogFaults: 0,
      lastPlan: { valid: false, windows: Set(), cov: SOURCES.mapBy(_ => 0), start: SOURCES.mapBy(_ => 0) },
      retiring: noRef,
      compacting: Set(),
      compactNew: noRef,
      retireAt: 0,
      plannedRetiring: false,
      q: QUERIES.mapBy(_ => emptyQuery(0)),
    },
    lastStep' = "init",
  }

  // ---------------------------------------------------------------------------
  // Environment: clocks, catalog availability, storage faults, cache eviction

  action tick = all {
    s.now < MAX_TIME,
    s' = { ...s, now: s.now + 1 },
    lastStep' = "tick",
  }

  action jump = all {
    s.skew < MAX_CLOCK_JUMP,
    s' = { ...s, skew: s.skew + 1 },
    lastStep' = "clock-jump",
  }

  action catalogFlip = all {
    s' = { ...s, catalogUp: not(s.catalogUp) },
    lastStep' = if (s.catalogUp) "catalog-down" else "catalog-up",
  }

  action storageFault(k: int): bool = all {
    s.faults < MAX_STORAGE_FAULTS,
    s.objects.get(k) != 0,
    nondet v = Set(0, -1).oneOf()
    all {
      s' = { ...s, objects: s.objects.set(k, v), faults: s.faults + 1, faulted: s.faulted.union(Set(k)) },
      lastStep' = "storage-fault",
    },
  }

  // A window row disappears, or a compacted span ends earlier, while the
  // coverage of its stream stays. No replacement or retirement transaction is
  // open: it would hold the catalog's lock and its own copy of the row.
  action catalogFault(r: Ref): bool = all {
    s.catalogFaults < MAX_CATALOG_FAULTS,
    s.retiring.key == 0,
    s.compactNew.key == 0,
    s.windows.contains(r),
    nondet cut = INDEXES.oneOf()
    all {
      r.idx <= cut and cut < r.end,
      val rest = if (cut == r.idx) Set() else Set({ ...r, end: cut })
      s' = { ...s, windows: s.windows.exclude(Set(r)).union(rest), catalogFaults: s.catalogFaults + 1 },
      lastStep' = "catalog-fault",
    },
  }

  action evict(k: int): bool = all {
    s.cache.get(k) != 0,
    s' = { ...s, cache: s.cache.set(k, 0) },
    lastStep' = "evict",
  }

  // ---------------------------------------------------------------------------
  // Catalog writers: publication, retirement, garbage collection

  // One publication transaction makes the next window of a stream visible.
  action publish(src: str): bool = all {
    s.catalogUp,
    s.retiring.key == 0,
    s.compactNew.key == 0,
    s.coverage.get(src) < NUM_WINDOWS,
    val k = s.nextKey
    val idx = s.coverage.get(src)
    all {
      s' = { ...s,
        windows: s.windows.union(Set({ src: src, idx: idx, end: idx + 1, key: k })),
        coverage: s.coverage.set(src, idx + 1),
        nextKey: k + 1,
        objects: s.objects.set(k, k),
      },
      lastStep' = "publish",
    },
  }

  // RetireWindows begins: it takes the catalog state lock, reads the catalog's
  // clock and records the oldest span of a stream. The retention boundary
  // decides when; the model lets it happen at any time.
  action retireBegin(r: Ref): bool = all {
    s.catalogUp,
    s.retiring.key == 0,
    s.compactNew.key == 0,
    s.windows.contains(r),
    r.idx == s.start.get(r.src),
    // Only the variant reads the time inside the transaction.
    s' = { ...s, retiring: r, retireAt: if (AGE_FROM_COMMIT) 0 else dbNow(s) },
    lastStep' = "retire-begin",
  }

  // The retirement commits: the span leaves the catalog and its key enters
  // the ledger, unsettled, or (the variant) aged from the time read above.
  action retireCommit = all {
    s.catalogUp,
    s.retiring.key != 0,
    val r = s.retiring
    all {
      s' = { ...s,
        windows: s.windows.exclude(Set(r)),
        start: s.start.set(r.src, r.end),
        ledger: s.ledger.set(r.key, if (AGE_FROM_COMMIT) Unsettled else Retired(s.retireAt)),
        retiring: noRef,
      },
      lastStep' = "retire-commit",
    },
  }

  // CompactWindows begins: takes the catalog state lock to replace all
  // uncompacted windows of src with one verified compacted span under a fresh
  // key. Queries keep selecting the source windows until compactCommit.
  action compactBegin(src: str): bool = {
    val srcs = s.windows.filter(r => r.src == src)
    all {
      COMPACT,
      s.catalogUp,
      s.retiring.key == 0,
      s.compactNew.key == 0,
      s.start.get(src) == 0,
      s.coverage.get(src) == NUM_WINDOWS,
      srcs.size() >= 2,
      val k = s.nextKey
      all {
        s' = { ...s,
          nextKey: k + 1,
          objects: s.objects.set(k, k),
          compacting: srcs,
          compactNew: { src: src, idx: 0, end: NUM_WINDOWS, key: k },
          retireAt: if (AGE_FROM_COMMIT) 0 else dbNow(s),
        },
        lastStep' = "compact-begin",
      },
    }
  }

  // BackfillWindow begins: the same transaction as CompactWindows, replacing
  // one published window or span r with a verified pack of the same bounds
  // under a fresh key. Queries keep selecting r until compactCommit.
  action backfillBegin(r: Ref): bool = all {
    BACKFILL,
    s.catalogUp,
    s.retiring.key == 0,
    s.compactNew.key == 0,
    s.windows.contains(r),
    SOURCES.forall(src => s.coverage.get(src) == NUM_WINDOWS),
    s.nextKey <= KEYS.size(),
    val k = s.nextKey
    all {
      s' = { ...s,
        nextKey: k + 1,
        objects: s.objects.set(k, k),
        compacting: Set(r),
        compactNew: { ...r, key: k },
        retireAt: if (AGE_FROM_COMMIT) 0 else dbNow(s),
      },
      lastStep' = "backfill-begin",
    },
  }

  // CompactWindows commits: source windows leave the catalog, the compacted
  // span becomes visible, and superseded keys enter the ledger as unsettled
  // retired keys (or aged from compactBegin in the broken variant).
  action compactCommit = all {
    s.catalogUp,
    s.compactNew.key != 0,
    val rec = if (AGE_FROM_COMMIT) Unsettled else Retired(s.retireAt)
    val nextLedger = s.compacting.fold(s.ledger, (acc, r) => acc.set(r.key, rec))
    all {
      s' = { ...s,
        windows: s.windows.exclude(s.compacting).union(Set(s.compactNew)),
        ledger: nextLedger,
        compacting: Set(),
        compactNew: noRef,
      },
      lastStep' = "compact-commit",
    },
  }

  // settleRetiredObjects, after the retirement's commit or in a later claim:
  // the key's age starts now.
  action settle(k: int): bool = all {
    s.catalogUp,
    s.ledger.get(k) == Unsettled,
    s' = { ...s, ledger: s.ledger.set(k, Retired(dbNow(s))) },
    lastStep' = "settle",
  }

  // ClaimUnpublishedObjects: a retired key old enough by the catalog's clock,
  // or a key claimed earlier and not forgotten.
  action gcClaim(k: int): bool = all {
    s.catalogUp,
    s.gcKey == 0,
    match s.ledger.get(k) {
      | Retired(t) => dbNow(s) - t >= retiredAge
      | Deleting => true
      | Unsettled => false
      | NoRec => false
    },
    s' = { ...s, ledger: s.ledger.set(k, Deleting), gcKey: k, gcDeleted: false },
    lastStep' = "gc-claim",
  }

  // Store.Delete of the claimed key, from the collector's memory.
  action gcDelete = all {
    s.gcKey != 0,
    not(s.gcDeleted),
    s' = { ...s, objects: s.objects.set(s.gcKey, 0), gcDeleted: true },
    lastStep' = "gc-delete",
  }

  // ForgetDeletedObjects.
  action gcForget = all {
    s.catalogUp,
    s.gcKey != 0,
    s.gcDeleted,
    s' = { ...s,
      ledger: if (s.ledger.get(s.gcKey) == Deleting) s.ledger.set(s.gcKey, NoRec) else s.ledger,
      gcKey: 0,
      gcDeleted: false,
    },
    lastStep' = "gc-forget",
  }

  // A failed deletion or a crashed collector: the key stays claimed.
  action gcAbandon = all {
    s.gcKey != 0,
    s' = { ...s, gcKey: 0, gcDeleted: false },
    lastStep' = "gc-abandon",
  }

  // ---------------------------------------------------------------------------
  // Queries

  action begin(i: int): bool = all {
    s.q.get(i).phase == QIdle,
    s.q.get(i).runs < MAX_RUNS,
    nondet lo = INDEXES.oneOf()
    nondet hi = INDEXES.oneOf()
    all {
      lo <= hi,
      s' = setQuery(s, i, { ...emptyQuery(s.q.get(i).runs + 1),
        phase: Planning, lo: lo, hi: hi, begin: s.now, deadline: s.now + REQUEST_CAP,
        covAtBegin: s.coverage }),
      lastStep' = "begin",
    },
  }

  // The plan from one catalog snapshot; fromCatalog is whether the snapshot
  // is the available catalog itself.
  def planned(st: State, i: int, snap: Snapshot, fromCatalog: bool): State = {
    val qr = st.q.get(i)
    val plan = snap.windows.filter(r => inRange(qr, r))
    { ...setQuery(st, i, { ...qr,
        phase: Reading,
        plan: plan,
        planCov: snap.cov,
        planStart: snap.start,
        fromCatalog: fromCatalog,
      }),
      plannedRetiring: st.plannedRetiring or plan.contains(st.retiring) }
  }

  def current(st: State): Snapshot =
    { valid: true, windows: st.windows, cov: st.coverage, start: st.start }

  // The model has no shards: SOURCES are the streams that a query reads. That a
  // shard which it leaves out has no matching series is S-SHARD-2.
  // planReader.checkCoverage: the selected windows of every stream cover the
  // query's range inside the stream's [start, coverage) of the same snapshot.
  def covered(qr: Query, snap: Snapshot): bool =
    SOURCES.forall(src => INDEXES.forall(idx =>
      (qr.lo <= idx and idx <= qr.hi and snap.start.get(src) <= idx and idx < snap.cov.get(src))
        implies snap.windows.exists(r => r.src == src and r.idx <= idx and idx < r.end)))

  action plan(i: int): bool = all {
    SNAPSHOT_SELECT,
    s.q.get(i).phase == Planning,
    live(s, i),
    if (s.catalogUp and CHECK_COVERAGE and not(covered(s.q.get(i), current(s))))
      all { s' = failQuery(s, i, "coverage"), lastStep' = "coverage-error" }
    else if (s.catalogUp)
      all {
        s' = { ...planned(s, i, current(s), true), lastPlan: if (PLAN_EVERY_QUERY) s.lastPlan else current(s) },
        lastStep' = "plan",
      }
    else if (not(PLAN_EVERY_QUERY) and s.lastPlan.valid)
      all { s' = planned(s, i, s.lastPlan, false), lastStep' = "plan-reused" }
    else
      all { s' = failQuery(s, i, "catalog"), lastStep' = "catalog-error" },
  }

  // Without a snapshot, two reads in separate statements: the windows (with
  // the stream starts they imply) and the coverage, in either order.
  def readWindows(st: State, i: int, after: QPhase): State = {
    val qr = st.q.get(i)
    val plan = st.windows.filter(r => inRange(qr, r))
    { ...setQuery(st, i, { ...qr, phase: after, plan: plan, planStart: st.start, fromCatalog: true }),
      plannedRetiring: st.plannedRetiring or plan.contains(st.retiring) }
  }

  def readCoverage(st: State, i: int, after: QPhase): State =
    setQuery(st, i, { ...st.q.get(i), phase: after, planCov: st.coverage, fromCatalog: true })

  action planFirst(i: int): bool = all {
    not(SNAPSHOT_SELECT),
    s.q.get(i).phase == Planning,
    live(s, i),
    if (not(s.catalogUp))
      all { s' = failQuery(s, i, "catalog"), lastStep' = "catalog-error" }
    else if (COVERAGE_FIRST)
      all { s' = readCoverage(s, i, PlanHalf), lastStep' = "plan-coverage" }
    else
      all { s' = readWindows(s, i, PlanHalf), lastStep' = "plan-windows" },
  }

  action planSecond(i: int): bool = all {
    s.q.get(i).phase == PlanHalf,
    live(s, i),
    if (not(s.catalogUp))
      all { s' = failQuery(s, i, "catalog"), lastStep' = "catalog-error" }
    else if (COVERAGE_FIRST)
      all { s' = readWindows(s, i, Reading), lastStep' = "plan-windows" }
    else
      all { s' = readCoverage(s, i, Reading), lastStep' = "plan-coverage" },
  }

  // Read one object of the plan.
  action fetch(i: int, r: Ref): bool = {
    val qr = s.q.get(i)
    val k = r.key
    val stored = s.objects.get(k)
    all {
      qr.phase == Reading,
      live(s, i),
      qr.plan.contains(r),
      not(fetchedKeys(qr).contains(k)),
      if (s.cache.get(k) != 0)
        all { s' = addGot(s, i, k, s.cache.get(k)), lastStep' = "fetch-cache" }
      else if (stored == 0 and MISSING_IS_ERROR)
        all { s' = failQuery(s, i, "missing"), lastStep' = "missing-error" }
      else if (stored == 0)
        all { s' = addGot(s, i, k, 0), lastStep' = "fetch-missing" }
      else if (stored != k and VERIFY_CHECKSUMS)
        all { s' = failQuery(s, i, "checksum"), lastStep' = "checksum-error" }
      else
        all { s' = { ...addGot(s, i, k, stored), cache: s.cache.set(k, stored) }, lastStep' = "fetch" },
    }
  }

  // Search returns after reading the whole plan, still before its deadline.
  action finish(i: int): bool = {
    val qr = s.q.get(i)
    all {
      qr.phase == Reading,
      not(CHECK_FINISH_DEADLINE) or live(s, i),
      qr.plan.forall(r => fetchedKeys(qr).contains(r.key)),
      // Only retirement advances the stream start. Compaction and backfill
      // also remove the old key, but keep its range covered. Check at finish
      // so a later retirement cannot turn an earlier success into a witness.
      val retired = qr.plan.exists(r => r.end <= s.start.get(r.src))
      all {
        ALLOW_RETIRED_FINISH or not(retired),
        s' = setQuery(s, i, { ...qr, phase: QOk, finishedAt: s.now }),
        lastStep' = if (retired) "success-after-retirement" else "success",
      },
    }
  }

  // The request deadline ends the query with an error.
  action expire(i: int): bool = {
    val qr = s.q.get(i)
    all {
      qr.phase == Planning or qr.phase == PlanHalf or qr.phase == Reading,
      not(live(s, i)),
      s' = failQuery(s, i, "timeout"),
      lastStep' = "timeout",
    }
  }

  action reset(i: int): bool = all {
    match s.q.get(i).phase { | QOk => true | QFailed(_) => true | _ => false },
    s.q.get(i).runs < MAX_RUNS,
    s' = setQuery(s, i, emptyQuery(s.q.get(i).runs)),
    lastStep' = "reset",
  }

  action idle = all { s' = s, lastStep' = lastStep }

  action step = any {
    tick, jump, catalogFlip, gcDelete, gcForget, gcAbandon, retireCommit, compactCommit, idle,
    nondet src = SOURCES.oneOf()
    any { publish(src), compactBegin(src) },
    nondet r = s.windows.oneOf()
    any { retireBegin(r), backfillBegin(r), catalogFault(r) },
    nondet k = KEYS.oneOf()
    any { gcClaim(k), settle(k), storageFault(k), evict(k) },
    nondet i = QUERIES.oneOf()
    any { begin(i), plan(i), planFirst(i), planSecond(i), finish(i), expire(i), reset(i) },
    nondet i = QUERIES.oneOf()
    nondet r = s.q.get(i).plan.oneOf()
    fetch(i, r),
  }

  // ---------------------------------------------------------------------------
  // Safety properties: wrong or incomplete results never look like success

  // The catalog the model assumes (checked by spec/VmtierPublication.tla):
  // each stream's spans partition [start, coverage) with no gaps or overlaps.
  val CatalogContiguous =
    SOURCES.forall(src => and {
      s.start.get(src) <= s.coverage.get(src),
      INDEXES.forall(i =>
        (s.start.get(src) <= i and i < s.coverage.get(src))
          == s.windows.exists(r => r.src == src and r.idx <= i and i < r.end)),
      s.windows.forall(a => s.windows.forall(b =>
        (a.src == src and b.src == src and a != b) implies (a.end <= b.idx or b.end <= a.idx))),
    })

  // A successful query returned the verified content of every window of its
  // plan and nothing else.
  val SuccessMatchesPlan =
    QUERIES.forall(i => {
      val qr = s.q.get(i)
      qr.phase == QOk implies qr.got == qr.plan.map(r => { key: r.key, bytes: r.key })
    })

  // A plan holds spans covering every base window of its range between the
  // start and the coverage end it reports for each stream.
  val PlanComplete =
    QUERIES.forall(i => {
      val qr = s.q.get(i)
      (qr.phase == Reading or qr.phase == QOk) implies
        SOURCES.forall(src => INDEXES.forall(idx =>
          (qr.lo <= idx and idx <= qr.hi and qr.planStart.get(src) <= idx and idx < qr.planCov.get(src))
            implies qr.plan.exists(r => r.src == src and r.idx <= idx and idx < r.end)))
    })

  // A successful query reflects the catalog during the query: every base
  // window of its range that was published when the query began and is still
  // retained is covered by its plan (whether before or after compaction).
  val SuccessFresh =
    QUERIES.forall(i => {
      val qr = s.q.get(i)
      qr.phase == QOk implies
        SOURCES.forall(src => INDEXES.forall(idx =>
          (qr.lo <= idx and idx <= qr.hi and s.start.get(src) <= idx and idx < qr.covAtBegin.get(src))
            implies qr.plan.exists(r => r.src == src and r.idx <= idx and idx < r.end)))
    })

  // Every query reads the catalog: a successful query's plan came from the
  // available catalog during the query, never from an earlier plan or a warm
  // cache alone.
  val SuccessPlannedFromCatalog =
    QUERIES.forall(i => s.q.get(i).phase == QOk implies s.q.get(i).fromCatalog)

  // The cache holds only verified bytes.
  val CacheVerified = KEYS.forall(k => s.cache.get(k) == 0 or s.cache.get(k) == k)

  // Garbage collection never claims or deletes a published object.
  val GcSparesPublished =
    s.gcKey == 0 or s.windows.forall(r => r.key != s.gcKey)

  val PublishedObjectsExist =
    s.windows.forall(r => s.faulted.contains(r.key) or s.objects.get(r.key) == r.key)

  // The clock may advance after the response. Compare the saved timestamp
  // directly with the deadline, independently of the finish guard.
  val SuccessBeforeDeadline =
    QUERIES.forall(i => {
      val qr = s.q.get(i)
      qr.phase == QOk implies (qr.begin <= qr.finishedAt and qr.finishedAt < qr.deadline)
    })

  val Safety = and {
    SuccessBeforeDeadline,
    CatalogContiguous,
    SuccessMatchesPlan,
    PlanComplete,
    SuccessFresh,
    SuccessPlannedFromCatalog,
    CacheVerified,
    GcSparesPublished,
    PublishedObjectsExist,
  }

  // ---------------------------------------------------------------------------
  // Timing property (ADR 0007 / ADR 0014 / ADR 0015): while a query may still
  // read, every object of its plan that no outside fault touched still exists.
  val PlanObjectsReadable =
    QUERIES.forall(i => {
      val qr = s.q.get(i)
      (qr.phase == Reading and live(s, i)) implies
        qr.plan.forall(r => fetchedKeys(qr).contains(r.key) or s.faulted.contains(r.key) or s.objects.get(r.key) != 0)
    })

  // ---------------------------------------------------------------------------
  // Witnesses: each claims a situation never happens; a counterexample shows
  // that it is reachable.

  val NeverSuccessAfterRetirement = lastStep != "success-after-retirement"

  // In the restricted variant, a missing window here can only have retired
  // AFTER success. Exercise that order as a control for the witness above.
  val NeverRetiredInCompletedPlan =
    QUERIES.forall(i => s.q.get(i).phase == QOk implies s.q.get(i).plan.forall(r => s.windows.contains(r)))
  val NeverRetiredObjectDeleted = lastStep != "gc-delete"
  val NeverCatalogError = lastStep != "catalog-error"
  val NeverMissingError = lastStep != "missing-error"
  val NeverCoverageError = lastStep != "coverage-error"
  // Damage outside a query's range does not fail the query.
  val NeverSuccessOnDamagedCatalog =
    not(lastStep == "success" and s.catalogFaults > 0
      and QUERIES.exists(i => s.q.get(i).phase == QOk and s.q.get(i).plan.size() > 0))
  val NeverChecksumError = lastStep != "checksum-error"
  val NeverTimeout = lastStep != "timeout"
  val NeverCacheHit = lastStep != "fetch-cache"
  val NeverMultiWindowSuccess =
    QUERIES.forall(i => s.q.get(i).phase == QOk implies s.q.get(i).plan.size() < 2)
  val NeverPlannedDuringRetirement = not(s.plannedRetiring)
  val NeverSettled = lastStep != "settle"
  val NeverCompactedRead =
    QUERIES.forall(i => s.q.get(i).phase == QOk implies s.q.get(i).plan.forall(r => r.end - r.idx <= 1))
  val NeverSuccessAfterCompaction =
    lastStep == "success" implies
      QUERIES.forall(i =>
        (s.q.get(i).phase == QOk and s.windows.exists(w => w.end - w.idx > 1))
          implies s.q.get(i).plan.forall(r => s.windows.contains(r)))
  // A key above the publications' keys is a backfilled window's.
  val NeverBackfilledRead =
    QUERIES.forall(i => s.q.get(i).phase == QOk implies
      s.q.get(i).plan.forall(r => r.key <= SOURCES.size() * NUM_WINDOWS))
  val NeverSuccessOnSupersededWindow =
    lastStep == "success" implies
      QUERIES.forall(i =>
        (s.q.get(i).phase == QOk and s.windows.exists(w => w.key > SOURCES.size() * NUM_WINDOWS))
          implies s.q.get(i).plan.forall(r => s.windows.contains(r)))
}

// The implementation: one stream of two windows, one query slot that runs
// twice, a request cap of 2 ticks and a retired minimum age of 3 ticks (30 s
// and 10 min scaled down; only their order matters). The collecting process
// asks for an age of 1 tick, as a replica without cold_retention may. One
// object may be lost or corrupted outside vmtier. No clock jumps.
module coldread_impl {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"),
    NUM_WINDOWS = 2,
    QUERIES = Set(0),
    REQUEST_CAP = 2,
    MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1,
    MAX_TIME = 4,
    MAX_RUNS = 2,
    MAX_CLOCK_JUMP = 0,
    MAX_STORAGE_FAULTS = 1,
    CATALOG_FLOOR = true,
    SNAPSHOT_SELECT = true,
    PLAN_EVERY_QUERY = true,
    MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true,
    AGE_FROM_COMMIT = true,
    COVERAGE_FIRST = true,
    COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// Two streams of one tenant, one window each: the plan spans streams whose
// coverage differs. One query, no storage faults.
module coldread_impl_streams {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1", "s2"), NUM_WINDOWS = 1, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// Window compaction racing concurrent queries and deferred deletion, with
// superseded keys settled after compaction commits (ADR 0014 / ADR 0015).
module coldread_compact_impl {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = true, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// An administrator's backfill racing concurrent queries, Cold retention and
// deferred deletion, with the superseded keys settled after the replacement
// commits (ADR 0014 / ADR 0023).
module coldread_backfill_impl {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = true,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// Backfill aging the superseded keys from before its commit: a stalled commit
// lets GC delete an object while a reader of the replaced window is still
// within its cap.
module coldread_backfill_record_before_commit {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = false, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = true,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// Compaction aging superseded keys from before commit: a stalled commit lets
// GC delete an object while a pre-compaction reader is still within its cap.
module coldread_compact_record_before_commit {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = false, COVERAGE_FIRST = true, COMPACT = true, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// Remove only the final deadline check. All fetches must still be live.
module coldread_no_finish_deadline {
  import coldread(
    CHECK_FINISH_DEADLINE = false, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 1, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 2, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// Negative control: forbid success with retired windows, but let a window
// retire after success. Only the latter order must remain reachable.
module coldread_retire_only_after_success {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = false,
    SOURCES = Set("s1"), NUM_WINDOWS = 1, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 2, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// The catalog's clock steps ahead of the gateway's by up to 2 ticks: outside
// the timing assumption. One query run, no storage faults, so that every
// missing object comes from garbage collection.
module coldread_clock_jump {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 1, MAX_STORAGE_FAULTS = 0,
    MAX_CLOCK_JUMP = 2,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// A jump of exactly the margin, MIN_RETIRED_AGE - REQUEST_CAP (9.5 minutes in
// the code's units): still safe.
module coldread_clock_jump_within_margin {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 1, MAX_STORAGE_FAULTS = 0,
    MAX_CLOCK_JUMP = 1,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// A request cap longer than the retired minimum age.
module coldread_cap_exceeds_age {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    REQUEST_CAP = 4,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// The catalog trusts the collector's configured age for retired keys.
module coldread_no_catalog_floor {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    CATALOG_FLOOR = false,
    SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true, VERIFY_CHECKSUMS = true,
    AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// The code before this change: a retired key ages from the time read inside
// the retirement transaction, although queries select its window until the
// commit.
module coldread_record_before_commit {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    AGE_FROM_COMMIT = false,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// Select without a snapshot, reading the windows before the coverage (the
// reverse of the code's order).
module coldread_windows_before_coverage {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    SNAPSHOT_SELECT = false, COVERAGE_FIRST = false,
    CATALOG_FLOOR = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true, VERIFY_CHECKSUMS = true,
    AGE_FROM_COMMIT = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = false, MAX_CATALOG_FAULTS = 0,
  ).*
}

// Select without a snapshot in the code's order, coverage then windows: the
// plan still holds every window below the coverage it reports.
module coldread_no_snapshot_code_order {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    SNAPSHOT_SELECT = false, COVERAGE_FIRST = true,
    CATALOG_FLOOR = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true, VERIFY_CHECKSUMS = true,
    AGE_FROM_COMMIT = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = false, MAX_CATALOG_FAULTS = 0,
  ).*
}

// A query that reuses the last plan while the catalog is unavailable.
module coldread_stale_plan {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    PLAN_EVERY_QUERY = false,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, MISSING_IS_ERROR = true, VERIFY_CHECKSUMS = true,
    AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// A missing object skipped as if it held no data.
module coldread_missing_as_empty {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    MISSING_IS_ERROR = false,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, VERIFY_CHECKSUMS = true,
    AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// Bytes used and cached without a checksum comparison.
module coldread_no_checksum {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    VERIFY_CHECKSUMS = false,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 0,
  ).*
}

// A window row is lost or shortened outside vmtier while the coverage stays.
// CatalogContiguous does not hold here; a query over the damage must fail
// instead of returning less (ADR 0037). The second run of the query meets the
// cache that the first one filled. Two ticks reach the deadline but not the
// minimum age of garbage collection, which coldread_compact_impl covers.
module coldread_damaged_catalog {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 2, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = true, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 1,
  ).*
}

// Two streams: damage in one stream is not hidden by the windows of the other.
module coldread_damaged_catalog_streams {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1", "s2"), NUM_WINDOWS = 1, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 3, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = false, BACKFILL = false,
    CHECK_COVERAGE = true, MAX_CATALOG_FAULTS = 1,
  ).*
}

// The code before ADR 0037: Select returns the windows that it found.
module coldread_damaged_catalog_unchecked {
  import coldread(
    CHECK_FINISH_DEADLINE = true, ALLOW_RETIRED_FINISH = true,
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 3, MAX_RUNS = 1, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true, AGE_FROM_COMMIT = true, COVERAGE_FIRST = true, COMPACT = true, BACKFILL = false,
    CHECK_COVERAGE = false, MAX_CATALOG_FAULTS = 1,
  ).*
}

// ADR 0034. One persistent slot and two successive index identities.
// The plan abstracts a successful catalog selection. A late fill can
// publish the old key after replacement. 0 means absent, 3 is corruption.
module diskindex_impl {
  var d: { owner: bool, current: int, pending: int, file: int,
           bytes: int, wrong: bool, restarted: bool, reused: bool }

  action init = d' = {owner: true, current: 1, pending: 0, file: 0,
    bytes: 0, wrong: false, restarted: false, reused: false}

  action transition(verifyDigest: bool, matchPlan: bool, drain: bool): bool = any {
    all { d.owner, d.pending == 0, d.current != 0,
          d' = d.with("pending", d.current) },
    all { d.owner, d.pending != 0,
          d' = d.with("file", d.pending).with("bytes", d.pending)
                .with("pending", 0).with("restarted", false) },
    all { d.current == 1, d' = d.with("current", 2) },
    all { d.current != 0, d' = d.with("current", 0) },
    all { d.file != 0, d' = d.with("bytes", 3) },
    // Crash discards the unpublished temporary and all in-process work.
    all { d.owner, d' = d.with("owner", false).with("pending", 0) },
    all { d.owner, not(drain) or d.pending == 0, d' = d.with("owner", false) },
    all { not(d.owner), d' = d.with("owner", true).with("restarted", true) },
    all { d.owner, d.file != 0, not(matchPlan) or d.file == d.current,
          not(verifyDigest) or d.bytes == d.file,
          d' = d.with("wrong", d.bytes != d.current).with("reused", d.restarted) },
    d' = d,
  }

  action step = transition(true, true, true)
  val PersistentIndexSafe = not(d.wrong) and (d.owner or d.pending == 0)
  val NeverReused = not(d.reused)
}

module diskindex_unchecked {
  import diskindex_impl.init
  import diskindex_impl.transition
  import diskindex_impl.PersistentIndexSafe
  action step = transition(false, true, true)
}

module diskindex_stale {
  import diskindex_impl.init
  import diskindex_impl.transition
  import diskindex_impl.PersistentIndexSafe
  action step = transition(true, false, true)
}

module diskindex_unlock {
  import diskindex_impl.init
  import diskindex_impl.transition
  import diskindex_impl.PersistentIndexSafe
  action step = transition(true, true, false)
}
