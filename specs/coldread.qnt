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
 *   publish, retire, gcClaim, gcForget  one catalog transaction each;
 *   plan        Repository.Select: one read snapshot (REPEATABLE READ on
 *               PostgreSQL, one read transaction on SQLite). The variant
 *               without a snapshot splits it into a read of the windows and a
 *               later read of the coverage;
 *   fetch       one plan object read: a cache hit, or a GET, its checksum
 *               check and cachePut. A GET is atomic with respect to deletion:
 *               a GET that overlaps a deletion either returns the stored bytes
 *               or fails, and both are covered;
 *   gcDelete    one DeleteObject;
 *   fault       an object lost or corrupted outside vmtier (a lifecycle rule,
 *               another catalog's retention, bit rot);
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
  // A missing object fails the query.
  const MISSING_IS_ERROR: bool
  // Reads compare checksums before using or caching bytes.
  const VERIFY_CHECKSUMS: bool

  type Ref = { src: str, idx: int, key: int }
  type Got = { key: int, bytes: int }
  type LedgerRec = NoRec | Retired(int) | Deleting

  type QPhase = QIdle | Planning | PlanHalf | Reading | QOk | QFailed(str)

  type Query = {
    phase: QPhase,
    lo: int,
    hi: int,
    begin: int,
    deadline: int,
    plan: Set[Ref],
    planCov: str -> int,
    planStart: str -> int,
    got: Set[Got],
    covAtBegin: str -> int,   // ghost: the coverage when the query began
    runs: int,
  }

  type Snapshot = { valid: bool, windows: Set[Ref], cov: str -> int, start: str -> int }

  type State = {
    now: int,
    skew: int,
    catalogUp: bool,
    coverage: str -> int,     // coverage.end_ms, as a window index
    start: str -> int,        // coverage.start_ms, as a window index
    windows: Set[Ref],        // published windows
    nextKey: int,
    objects: int -> int,
    ledger: int -> LedgerRec,
    gcKey: int,               // the key the collector claimed, 0 when idle
    gcDeleted: bool,          // the collector deleted gcKey's object
    cache: int -> int,
    faults: int,
    faulted: Set[int],
    lastPlan: Snapshot,       // the last plan, for the variant that reuses it
    q: int -> Query,
  }

  var s: State
  var lastStep: str

  def KEYS: Set[int] = 1.to(SOURCES.size() * NUM_WINDOWS)
  def INDEXES: Set[int] = 0.to(NUM_WINDOWS - 1)

  def dbNow(st: State): int = st.now + st.skew

  def retiredAge: int = if (CATALOG_FLOOR and MIN_RETIRED_AGE > GC_MIN_AGE) MIN_RETIRED_AGE else GC_MIN_AGE

  def inRange(qr: Query, r: Ref): bool = qr.lo <= r.idx and r.idx <= qr.hi

  def emptyQuery(runs: int): Query = {
    phase: QIdle, lo: 0, hi: 0, begin: 0, deadline: 0, plan: Set(),
    planCov: SOURCES.mapBy(_ => 0), planStart: SOURCES.mapBy(_ => 0), got: Set(),
    covAtBegin: SOURCES.mapBy(_ => 0), runs: runs,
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
      lastPlan: { valid: false, windows: Set(), cov: SOURCES.mapBy(_ => 0), start: SOURCES.mapBy(_ => 0) },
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
    s.coverage.get(src) < NUM_WINDOWS,
    val k = s.nextKey
    all {
      s' = { ...s,
        windows: s.windows.union(Set({ src: src, idx: s.coverage.get(src), key: k })),
        coverage: s.coverage.set(src, s.coverage.get(src) + 1),
        nextKey: k + 1,
        objects: s.objects.set(k, k),
      },
      lastStep' = "publish",
    },
  }

  // RetireWindows: remove the oldest window of its stream and record its key as
  // retired at the catalog's time. The retention boundary decides when; the
  // model lets it happen at any time.
  action retire(r: Ref): bool = all {
    s.catalogUp,
    s.windows.contains(r),
    r.idx == s.start.get(r.src),
    s' = { ...s,
      windows: s.windows.exclude(Set(r)),
      start: s.start.set(r.src, s.start.get(r.src) + 1),
      ledger: s.ledger.set(r.key, Retired(dbNow(s))),
    },
    lastStep' = "retire",
  }

  // ClaimUnpublishedObjects: a retired key old enough by the catalog's clock,
  // or a key claimed earlier and not forgotten.
  action gcClaim(k: int): bool = all {
    s.catalogUp,
    s.gcKey == 0,
    match s.ledger.get(k) {
      | Retired(t) => dbNow(s) - t >= retiredAge
      | Deleting => true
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

  // The plan from one catalog snapshot.
  def planned(st: State, i: int, snap: Snapshot): State = {
    val qr = st.q.get(i)
    setQuery(st, i, { ...qr,
      phase: Reading,
      plan: snap.windows.filter(r => inRange(qr, r)),
      planCov: snap.cov,
      planStart: snap.start,
    })
  }

  def current(st: State): Snapshot =
    { valid: true, windows: st.windows, cov: st.coverage, start: st.start }

  action plan(i: int): bool = all {
    SNAPSHOT_SELECT,
    s.q.get(i).phase == Planning,
    live(s, i),
    if (s.catalogUp)
      all {
        s' = { ...planned(s, i, current(s)), lastPlan: if (PLAN_EVERY_QUERY) s.lastPlan else current(s) },
        lastStep' = "plan",
      }
    else if (not(PLAN_EVERY_QUERY) and s.lastPlan.valid)
      all { s' = planned(s, i, s.lastPlan), lastStep' = "plan-reused" }
    else
      all { s' = failQuery(s, i, "catalog"), lastStep' = "catalog-error" },
  }

  // Without a snapshot: the windows first, the coverage in a later statement.
  action planWindows(i: int): bool = all {
    not(SNAPSHOT_SELECT),
    s.q.get(i).phase == Planning,
    live(s, i),
    if (s.catalogUp) {
      val qr = s.q.get(i)
      all {
        s' = setQuery(s, i, { ...qr, phase: PlanHalf,
          plan: s.windows.filter(r => inRange(qr, r)), planStart: s.start }),
        lastStep' = "plan-windows",
      }
    }
    else all { s' = failQuery(s, i, "catalog"), lastStep' = "catalog-error" },
  }

  action planCoverage(i: int): bool = all {
    s.q.get(i).phase == PlanHalf,
    live(s, i),
    if (s.catalogUp)
      all { s' = setQuery(s, i, { ...s.q.get(i), phase: Reading, planCov: s.coverage }), lastStep' = "plan-coverage" }
    else
      all { s' = failQuery(s, i, "catalog"), lastStep' = "catalog-error" },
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
      live(s, i),
      qr.plan.forall(r => fetchedKeys(qr).contains(r.key)),
      s' = setQuery(s, i, { ...qr, phase: QOk }),
      lastStep' = "success",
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
    tick, jump, catalogFlip, gcDelete, gcForget, gcAbandon, idle,
    nondet src = SOURCES.oneOf()
    publish(src),
    nondet r = s.windows.oneOf()
    retire(r),
    nondet k = KEYS.oneOf()
    any { gcClaim(k), storageFault(k), evict(k) },
    nondet i = QUERIES.oneOf()
    any { begin(i), plan(i), planWindows(i), planCoverage(i), finish(i), expire(i), reset(i) },
    nondet i = QUERIES.oneOf()
    nondet r = s.q.get(i).plan.oneOf()
    fetch(i, r),
  }

  // ---------------------------------------------------------------------------
  // Safety properties: wrong or incomplete results never look like success

  // The catalog the model assumes (checked by spec/VmtierPublication.tla):
  // each stream's windows are exactly [start, coverage), one per index.
  val CatalogContiguous =
    SOURCES.forall(src => and {
      s.start.get(src) <= s.coverage.get(src),
      s.windows.filter(r => r.src == src).map(r => r.idx)
        == INDEXES.filter(i => s.start.get(src) <= i and i < s.coverage.get(src)),
      s.windows.forall(a => s.windows.forall(b => (a.src == b.src and a.idx == b.idx) implies a == b)),
    })

  // A successful query returned the verified content of every window of its
  // plan and nothing else.
  val SuccessMatchesPlan =
    QUERIES.forall(i => {
      val qr = s.q.get(i)
      qr.phase == QOk implies qr.got == qr.plan.map(r => { key: r.key, bytes: r.key })
    })

  // A plan holds every window of its range between the start and the coverage
  // end it reports for each stream: the gateway's coverage check and the
  // retention guarantee (spec/lean) rely on it.
  val PlanComplete =
    QUERIES.forall(i => {
      val qr = s.q.get(i)
      (qr.phase == Reading or qr.phase == QOk) implies
        SOURCES.forall(src => INDEXES.forall(idx =>
          (qr.lo <= idx and idx <= qr.hi and qr.planStart.get(src) <= idx and idx < qr.planCov.get(src))
            implies qr.plan.exists(r => r.src == src and r.idx == idx)))
    })

  // A successful query reflects the catalog during the query: every window
  // of its range that was published when the query began and is still
  // published is in its plan. (Windows leave only by retirement and never
  // return, so such a window was published throughout the query.)
  val SuccessFresh =
    QUERIES.forall(i => {
      val qr = s.q.get(i)
      qr.phase == QOk implies
        s.windows.forall(r => (inRange(qr, r) and r.idx < qr.covAtBegin.get(r.src)) implies qr.plan.contains(r))
    })

  // The cache holds only verified bytes.
  val CacheVerified = KEYS.forall(k => s.cache.get(k) == 0 or s.cache.get(k) == k)

  // Garbage collection never claims or deletes a published object.
  val GcSparesPublished =
    s.gcKey == 0 or s.windows.forall(r => r.key != s.gcKey)

  val PublishedObjectsExist =
    s.windows.forall(r => s.faulted.contains(r.key) or s.objects.get(r.key) == r.key)

  val Safety = and {
    CatalogContiguous,
    SuccessMatchesPlan,
    PlanComplete,
    SuccessFresh,
    CacheVerified,
    GcSparesPublished,
    PublishedObjectsExist,
  }

  // ---------------------------------------------------------------------------
  // Timing property (ADR 0007): while a query may still read, every object of
  // its plan that no outside fault touched still exists. It holds when the
  // request cap is at most the retired keys' minimum age and the catalog's
  // clock does not jump ahead of the gateway's. Its failure makes a query fail
  // with a missing object, which Safety shows is never a wrong success.
  val PlanObjectsReadable =
    QUERIES.forall(i => {
      val qr = s.q.get(i)
      (qr.phase == Reading and live(s, i)) implies
        qr.plan.forall(r => fetchedKeys(qr).contains(r.key) or s.faulted.contains(r.key) or s.objects.get(r.key) != 0)
    })

  // ---------------------------------------------------------------------------
  // Witnesses: each claims a situation never happens; a counterexample shows
  // that it is reachable.

  val NeverSuccessAfterRetirement =
    QUERIES.forall(i => s.q.get(i).phase == QOk implies s.q.get(i).plan.forall(r => s.windows.contains(r)))
  val NeverRetiredObjectDeleted = lastStep != "gc-delete"
  val NeverCatalogError = lastStep != "catalog-error"
  val NeverMissingError = lastStep != "missing-error"
  val NeverChecksumError = lastStep != "checksum-error"
  val NeverTimeout = lastStep != "timeout"
  val NeverCacheHit = lastStep != "fetch-cache"
  val NeverMultiWindowSuccess =
    QUERIES.forall(i => s.q.get(i).phase == QOk implies s.q.get(i).plan.size() < 2)
}

// The implementation: one stream of two windows, one query slot that runs
// twice, a request cap of 2 ticks and a retired minimum age of 3 ticks (30 s
// and 10 min scaled down; only their order matters). The collecting process
// asks for an age of 1 tick, as a replica without cold_retention may. One
// object may be lost or corrupted outside vmtier. No clock jumps.
module coldread_impl {
  import coldread(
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
  ).*
}

// Two streams of one tenant, two windows each: the plan spans streams whose
// coverage differs.
module coldread_impl_streams {
  import coldread(
    SOURCES = Set("s1", "s2"),
    NUM_WINDOWS = 2,
    QUERIES = Set(0),
    REQUEST_CAP = 2,
    MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1,
    MAX_TIME = 4,
    MAX_RUNS = 1,
    MAX_CLOCK_JUMP = 0,
    MAX_STORAGE_FAULTS = 0,
    CATALOG_FLOOR = true,
    SNAPSHOT_SELECT = true,
    PLAN_EVERY_QUERY = true,
    MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true,
  ).*
}

// The catalog's clock steps ahead of the gateway's by 2 ticks: the
// implementation outside the timing assumption.
module coldread_clock_jump {
  import coldread(
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_STORAGE_FAULTS = 1,
    MAX_CLOCK_JUMP = 2,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true,
  ).*
}

// A request cap longer than the retired minimum age.
module coldread_cap_exceeds_age {
  import coldread(
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    REQUEST_CAP = 4,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
    VERIFY_CHECKSUMS = true,
  ).*
}

// The catalog trusts the collector's configured age for retired keys.
module coldread_no_catalog_floor {
  import coldread(
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    CATALOG_FLOOR = false,
    SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true, VERIFY_CHECKSUMS = true,
  ).*
}

// Select without a snapshot, reading the windows before the coverage.
module coldread_windows_before_coverage {
  import coldread(
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    SNAPSHOT_SELECT = false,
    CATALOG_FLOOR = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true, VERIFY_CHECKSUMS = true,
  ).*
}

// A query that reuses the last plan while the catalog is unavailable.
module coldread_stale_plan {
  import coldread(
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    PLAN_EVERY_QUERY = false,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, MISSING_IS_ERROR = true, VERIFY_CHECKSUMS = true,
  ).*
}

// A missing object skipped as if it held no data.
module coldread_missing_as_empty {
  import coldread(
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    MISSING_IS_ERROR = false,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, VERIFY_CHECKSUMS = true,
  ).*
}

// Bytes used and cached without a checksum comparison.
module coldread_no_checksum {
  import coldread(
    SOURCES = Set("s1"), NUM_WINDOWS = 2, QUERIES = Set(0), REQUEST_CAP = 2, MIN_RETIRED_AGE = 3,
    GC_MIN_AGE = 1, MAX_TIME = 4, MAX_RUNS = 2, MAX_CLOCK_JUMP = 0, MAX_STORAGE_FAULTS = 1,
    VERIFY_CHECKSUMS = false,
    CATALOG_FLOOR = true, SNAPSHOT_SELECT = true, PLAN_EVERY_QUERY = true, MISSING_IS_ERROR = true,
  ).*
}
