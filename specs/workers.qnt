// -*- mode: Bluespec; -*-
/**
 * How the workers of one archive pass share the catalog generation:
 * Archiver.RunPass and archivePass (internal/archive/sqlite.go).
 *
 * ADR 0039, item 5: several workers archive different streams of a pass. The
 * export, the verification and the upload of their windows overlap. Their
 * publications do not, because each one names the generation that it expects.
 *
 * AGENTS.md: "after an ambiguous commit, reload coverage first". The catalog
 * refuses a stale publication, so breaking the rule loses no data. It wastes the
 * finished work of another stream, which this model counts.
 *
 * What the catalog accepts, the ledger, the objects and the fencing token are the
 * subject of lifecycle.qnt, whose configuration with two archivers has two
 * concurrent attempts, and of spec/VmtierPublication.tla.
 *
 * Atomicity. Each step is one critical section of the pass, or one event
 * outside it:
 *   start    a worker takes the next stream. If a reload is needed, it holds
 *            the publication lock and reads the catalog state;
 *   stage    the export, the verification and the upload end;
 *   lock     the worker gets the publication lock;
 *   reload   Catalog.Status under the lock;
 *   check    Config.validateTime under the lock;
 *   publish  Catalog.PublishWindow and its reply, and the end of the lock;
 *   foreign  another process commits: a backfill or a compaction, which change
 *            the generation only, or an archiver, which also moves a stream.
 * A commit whose reply is lost is in the catalog before the reload reads it: a
 * transaction that lands later is a foreign commit here.
 *
 * Time is discrete. A call of the catalog under the lock ends within MARGIN
 * ticks, and the wait for the lock has no bound.
 */
module workers {
  const WORKERS: Set[int]
  const STREAMS: Set[int]
  const MAX_PASSES: int
  const MAX_FOREIGN: int
  // The last time at which the retention check of a window succeeds.
  const DEADLINE: int
  const MARGIN: int
  const MAX_TIME: int

  // Switches that are true in the implementation.
  // One publication at a time.
  const SERIALIZE: bool
  // An error of a publication requires a reload before the next one.
  const RELOAD_AFTER_ERROR: bool
  // The flag is set before the lock is released, not after it.
  const FLAG_UNDER_LOCK: bool
  // The retention check runs under the lock.
  const CHECK_TIME_LAST: bool
  // The coverage that the pass knows is compared before a publication.
  const CHECK_COVERAGE: bool
  // A stream is taken once in a pass.
  const ONE_PER_STREAM: bool
  // No attempt starts after an attempt found the lease lost.
  const STOP_ON_LEASE_LOSS: bool
  // A pass ends only after all of its workers.
  const DRAIN: bool

  type Pc =
    | Free
    | Staging
    | Staged
    | Locked
    | Checked
    // The lock is released and the flag is not set yet (FLAG_UNDER_LOCK is off).
    | Late

  // The worker, the stream and the window of its attempt.
  var pc: int -> Pc
  var stream: int -> int
  var window: int -> int
  // Ticks since the worker holds the lock.
  var held: int -> int

  // The state of the pass.
  var pass: int
  var generation: int
  var coverage: int -> int
  var reload: bool
  var taken: Set[int]
  var stopped: bool

  // The catalog.
  var catGeneration: int
  var catCoverage: int -> int
  var lease: bool

  var now: int
  var foreigns: int

  // Ghosts.
  // The catalog changed without this process, since its last read.
  var foreign: bool
  // A publication was refused although no other process had changed the catalog.
  var wasted: bool
  // The latest commit of a window.
  var latest: int
  // An attempt started after one had found the lease lost.
  var startedAfterLoss: bool
  var lost: bool
  var last: str

  action keepCatalog = all {
    catGeneration' = catGeneration, catCoverage' = catCoverage, lease' = lease,
  }
  action keepPass = all {
    pass' = pass, generation' = generation, coverage' = coverage, taken' = taken,
  }
  action keepGhosts = all {
    foreign' = foreign, wasted' = wasted, latest' = latest, startedAfterLoss' = startedAfterLoss, lost' = lost,
  }
  action keepClock = all { now' = now, foreigns' = foreigns }
  action keepAttempts = all { stream' = stream, window' = window }

  val holders = WORKERS.filter(w => pc.get(w) == Locked or pc.get(w) == Checked)

  action init = all {
    pc' = WORKERS.mapBy(_ => Free),
    stream' = WORKERS.mapBy(_ => 0),
    window' = WORKERS.mapBy(_ => 0),
    held' = WORKERS.mapBy(_ => 0),
    pass' = 1, generation' = 0, coverage' = STREAMS.mapBy(_ => 0),
    reload' = false, taken' = Set(), stopped' = false,
    catGeneration' = 0, catCoverage' = STREAMS.mapBy(_ => 0), lease' = true,
    now' = 0, foreigns' = 0,
    foreign' = false, wasted' = false, latest' = 0, startedAfterLoss' = false, lost' = false,
    last' = "init",
  }

  action start(w: int): bool = {
    nondet s = STREAMS.oneOf()
    all {
      pc.get(w) == Free,
      not(stopped),
      ONE_PER_STREAM implies not(taken.contains(s)),
      if (reload) all {
        holders == Set(),
        generation' = catGeneration, coverage' = catCoverage, foreign' = false,
        window' = window.set(w, catCoverage.get(s)),
      } else all {
        generation' = generation, coverage' = coverage, foreign' = foreign,
        window' = window.set(w, coverage.get(s)),
      },
      pc' = pc.set(w, Staging), stream' = stream.set(w, s), held' = held,
      reload' = false, taken' = taken.union(Set(s)), stopped' = stopped, pass' = pass,
      startedAfterLoss' = (startedAfterLoss or lost),
      wasted' = wasted, latest' = latest, lost' = lost,
      keepCatalog, keepClock,
      last' = if (reload) "start-reload" else "start",
    }
  }

  // The reload at the start of an attempt fails: no attempt starts any more.
  action startFails(w: int): bool = all {
    pc.get(w) == Free, reload, not(stopped), taken != STREAMS, holders == Set(),
    stopped' = true,
    pc' = pc, held' = held, reload' = reload,
    keepAttempts, keepPass, keepCatalog, keepClock, keepGhosts, last' = "start-fails",
  }

  action staged(w: int): bool = all {
    pc.get(w) == Staging,
    CHECK_TIME_LAST or now <= DEADLINE,
    pc' = pc.set(w, Staged), held' = held, reload' = reload, stopped' = stopped,
    keepAttempts, keepPass, keepCatalog, keepClock, keepGhosts, last' = "staged",
  }

  // The attempt ends before its publication: an error of the source or of the
  // store, a timeout, or the cancellation of a pass that stops. A record in the
  // ledger can find the lease lost.
  action attemptFails(w: int): bool = {
    val loss = not(lease) and pc.get(w) == Staging
    nondet found = Set(false, loss).oneOf()
    all {
      pc.get(w).in(Set(Staging, Staged)),
      pc' = pc.set(w, Free), held' = held, reload' = true,
      stopped' = (stopped or (found and STOP_ON_LEASE_LOSS)),
      lost' = (lost or found),
      foreign' = foreign, wasted' = wasted, latest' = latest, startedAfterLoss' = startedAfterLoss,
      keepAttempts, keepPass, keepCatalog, keepClock,
      last' = if (found) "lease-lost-in-stage" else "attempt-fails",
    }
  }

  action lock(w: int): bool = all {
    pc.get(w) == Staged,
    SERIALIZE implies holders == Set(),
    pc' = pc.set(w, Locked), held' = held.set(w, 0), reload' = reload, stopped' = stopped,
    keepAttempts, keepPass, keepCatalog, keepClock, keepGhosts, last' = "lock",
  }

  // The reload fails. The worker lets others go first and tries again.
  action reloadFails(w: int): bool = all {
    pc.get(w) == Locked, reload,
    pc' = pc.set(w, Staged), held' = held, reload' = reload, stopped' = stopped,
    keepAttempts, keepPass, keepCatalog, keepClock, keepGhosts, last' = "reload-fails",
  }

  action reloadLocked(w: int): bool = all {
    pc.get(w) == Locked, reload,
    generation' = catGeneration, coverage' = catCoverage, foreign' = false, reload' = false,
    pass' = pass, taken' = taken, stopped' = stopped, pc' = pc, held' = held,
    wasted' = wasted, latest' = latest, startedAfterLoss' = startedAfterLoss, lost' = lost,
    keepAttempts, keepCatalog, keepClock, last' = "reload",
  }

  action check(w: int): bool = all {
    pc.get(w) == Locked, not(reload),
    CHECK_COVERAGE implies coverage.get(stream.get(w)) == window.get(w),
    CHECK_TIME_LAST implies now <= DEADLINE,
    pc' = pc.set(w, Checked), held' = held, reload' = reload, stopped' = stopped,
    keepAttempts, keepPass, keepCatalog, keepClock, keepGhosts, last' = "check",
  }

  // The attempt ends under the lock: a reload that failed too often, coverage that moved, an
  // expired window or a cancellation.
  action release(w: int): bool = all {
    pc.get(w).in(Set(Locked, Checked)),
    pc' = pc.set(w, Free), held' = held, reload' = true, stopped' = stopped,
    keepAttempts, keepPass, keepCatalog, keepClock, keepGhosts, last' = "release",
  }

  action publish(w: int): bool = {
    val s = stream.get(w)
    val accepted = lease and generation == catGeneration and catCoverage.get(s) == window.get(w)
    nondet reply = Set(true, false).oneOf()
    val failed = not(accepted) or not(reply)
    all {
      pc.get(w) == Checked,
      if (accepted) all {
        catGeneration' = catGeneration + 1,
        catCoverage' = catCoverage.set(s, window.get(w) + 1),
        latest' = now,
      } else all { catGeneration' = catGeneration, catCoverage' = catCoverage, latest' = latest },
      lease' = lease,
      if (failed) all { generation' = generation, coverage' = coverage }
      else all { generation' = catGeneration + 1, coverage' = coverage.set(s, window.get(w) + 1) },
      // The reply of a refusal can be lost too. The archiver then does not know
      // that the lease is lost.
      val found = not(lease) and reply
      all { lost' = (lost or found), stopped' = (stopped or (found and STOP_ON_LEASE_LOSS)) },
      wasted' = (wasted or (lease and not(accepted) and not(foreign))),
      foreign' = foreign, startedAfterLoss' = startedAfterLoss,
      if (failed and RELOAD_AFTER_ERROR and not(FLAG_UNDER_LOCK)) all { pc' = pc.set(w, Late), reload' = reload }
      else all { pc' = pc.set(w, Free), reload' = (reload or (failed and RELOAD_AFTER_ERROR)) },
      held' = held, pass' = pass, taken' = taken, keepAttempts, keepClock,
      last' = if (not(accepted)) "refused" else if (not(reply)) "reply-lost" else "published",
    }
  }

  action flagLate(w: int): bool = all {
    pc.get(w) == Late,
    pc' = pc.set(w, Free), reload' = true, held' = held, stopped' = stopped,
    keepAttempts, keepPass, keepCatalog, keepClock, keepGhosts, last' = "flag",
  }

  action foreignCommit = {
   nondet s = STREAMS.oneOf()
   nondet moved = Set(0, 1).oneOf()
   all {
    foreigns < MAX_FOREIGN,
    foreigns' = foreigns + 1, now' = now,
    catGeneration' = catGeneration + 1, lease' = lease,
    catCoverage' = catCoverage.set(s, catCoverage.get(s) + moved),
    foreign' = true, wasted' = wasted, latest' = latest, startedAfterLoss' = startedAfterLoss, lost' = lost,
    pc' = pc, held' = held, reload' = reload, stopped' = stopped,
    keepAttempts, keepPass, last' = if (moved == 1) "foreign-moved" else "foreign",
   }
  }

  action leaseExpires = all {
    lease, lease' = false, catGeneration' = catGeneration, catCoverage' = catCoverage,
    pc' = pc, held' = held, reload' = reload, stopped' = stopped,
    keepAttempts, keepPass, keepClock, keepGhosts, last' = "lease-expires",
  }

  // The pass returned. The next one reads the catalog, with a new lease if the
  // last one was lost.
  action nextPass = all {
    pass < MAX_PASSES,
    stopped or taken == STREAMS,
    DRAIN implies WORKERS.forall(w => pc.get(w) == Free),
    pass' = pass + 1, generation' = catGeneration, coverage' = catCoverage, foreign' = false,
    reload' = false, taken' = Set(), stopped' = false, lost' = false, lease' = true,
    catGeneration' = catGeneration, catCoverage' = catCoverage,
    wasted' = wasted, latest' = latest, startedAfterLoss' = startedAfterLoss,
    pc' = pc, held' = held, keepAttempts, keepClock, last' = "next-pass",
  }

  action tick = all {
    now < MAX_TIME,
    holders.forall(w => held.get(w) < MARGIN),
    now' = now + 1, foreigns' = foreigns,
    held' = WORKERS.mapBy(w => if (holders.contains(w)) held.get(w) + 1 else held.get(w)),
    pc' = pc, reload' = reload, stopped' = stopped,
    keepAttempts, keepPass, keepCatalog, keepGhosts, last' = "tick",
  }

  action step = any {
    nondet w = WORKERS.oneOf()
    any {
      start(w), startFails(w), staged(w), attemptFails(w), lock(w), reloadFails(w), reloadLocked(w), check(w),
      release(w), publish(w), flagLate(w),
    },
    foreignCommit, leaseExpires, nextPass, tick,
  }

  // No stream has two attempts at a time.
  val OneAttemptPerStream = WORKERS.forall(v => WORKERS.forall(w =>
    (v != w and pc.get(v).in(Set(Staging, Staged, Locked, Checked)) and pc.get(w).in(Set(Staging, Staged, Locked, Checked)))
      implies stream.get(v) != stream.get(w)))
  // A publication is refused only if another process changed the catalog after
  // this one last read it, or if the lease is lost.
  val FinishedWorkIsNotWasted = not(wasted)
  // A window is committed while the source still holds it: within the margin of
  // the retention check.
  val PublishedWithinRetention = latest <= DEADLINE + MARGIN
  // No attempt starts after an attempt of the pass found the lease lost.
  val NoStartAfterLeaseLoss = lost implies (stopped and not(startedAfterLoss))

  val Safety = and {
    OneAttemptPerStream, FinishedWorkIsNotWasted, PublishedWithinRetention, NoStartAfterLeaseLoss,
  }

  // Situations that must be reachable.
  val NeverOverlapping = WORKERS.filter(w => pc.get(w) == Staged).size() < 2
  // A worker with finished work reads the catalog again before it publishes.
  val NeverReloadedUnderLock = last != "reload"
  // Finished work of one worker waits while the reply of another is lost.
  val NeverLostWhileOtherWaits = not(last == "reply-lost" and WORKERS.exists(w => pc.get(w) == Staged))
  // Another process published the window that a worker holds the lock for.
  val NeverCoverageMovedUnderLock = not(last == "reload" and WORKERS.exists(w =>
    pc.get(w) == Locked and coverage.get(stream.get(w)) != window.get(w)))
  val NeverEveryStreamPublished = not(STREAMS.forall(s => catCoverage.get(s) == 1))
  val NeverStoppedByLeaseLoss = not(lost and WORKERS.exists(w => pc.get(w) == Staged))
}

module workers_impl {
  import workers(WORKERS = Set(1, 2), STREAMS = Set(1, 2, 3), MAX_PASSES = 2, MAX_FOREIGN = 1,
    DEADLINE = 1, MARGIN = 1, MAX_TIME = 3,
    SERIALIZE = true, RELOAD_AFTER_ERROR = true, FLAG_UNDER_LOCK = true, CHECK_TIME_LAST = true,
    CHECK_COVERAGE = true, ONE_PER_STREAM = true, STOP_ON_LEASE_LOSS = true, DRAIN = true).*
}

// Two workers publish at the same time with the same generation.
module workers_concurrent_publish {
  import workers(WORKERS = Set(1, 2), STREAMS = Set(1, 2, 3), MAX_PASSES = 2, MAX_FOREIGN = 1,
    DEADLINE = 1, MARGIN = 1, MAX_TIME = 3,
    SERIALIZE = false, RELOAD_AFTER_ERROR = true, FLAG_UNDER_LOCK = true, CHECK_TIME_LAST = true,
    CHECK_COVERAGE = true, ONE_PER_STREAM = true, STOP_ON_LEASE_LOSS = true, DRAIN = true).*
}

// The pass keeps its generation after a lost reply (the defect of issue #116).
module workers_no_reload {
  import workers(WORKERS = Set(1, 2), STREAMS = Set(1, 2, 3), MAX_PASSES = 2, MAX_FOREIGN = 1,
    DEADLINE = 1, MARGIN = 1, MAX_TIME = 3,
    SERIALIZE = true, RELOAD_AFTER_ERROR = false, FLAG_UNDER_LOCK = true, CHECK_TIME_LAST = true,
    CHECK_COVERAGE = true, ONE_PER_STREAM = true, STOP_ON_LEASE_LOSS = true, DRAIN = true).*
}

// The lock is free before the pass knows that a reply was lost.
module workers_flag_after_lock {
  import workers(WORKERS = Set(1, 2), STREAMS = Set(1, 2, 3), MAX_PASSES = 2, MAX_FOREIGN = 1,
    DEADLINE = 1, MARGIN = 1, MAX_TIME = 3,
    SERIALIZE = true, RELOAD_AFTER_ERROR = true, FLAG_UNDER_LOCK = false, CHECK_TIME_LAST = true,
    CHECK_COVERAGE = true, ONE_PER_STREAM = true, STOP_ON_LEASE_LOSS = true, DRAIN = true).*
}

// The retention check runs before the wait for the lock only.
module workers_check_before_wait {
  import workers(WORKERS = Set(1, 2), STREAMS = Set(1, 2, 3), MAX_PASSES = 2, MAX_FOREIGN = 1,
    DEADLINE = 1, MARGIN = 1, MAX_TIME = 3,
    SERIALIZE = true, RELOAD_AFTER_ERROR = true, FLAG_UNDER_LOCK = true, CHECK_TIME_LAST = false,
    CHECK_COVERAGE = true, ONE_PER_STREAM = true, STOP_ON_LEASE_LOSS = true, DRAIN = true).*
}

// A stream can be taken again while it has an attempt.
module workers_stream_twice {
  import workers(WORKERS = Set(1, 2), STREAMS = Set(1, 2, 3), MAX_PASSES = 2, MAX_FOREIGN = 1,
    DEADLINE = 1, MARGIN = 1, MAX_TIME = 3,
    SERIALIZE = true, RELOAD_AFTER_ERROR = true, FLAG_UNDER_LOCK = true, CHECK_TIME_LAST = true,
    CHECK_COVERAGE = true, ONE_PER_STREAM = false, STOP_ON_LEASE_LOSS = true, DRAIN = true).*
}

// The pass goes on with the next streams after the lease is lost.
module workers_go_on_without_lease {
  import workers(WORKERS = Set(1, 2), STREAMS = Set(1, 2, 3), MAX_PASSES = 2, MAX_FOREIGN = 1,
    DEADLINE = 1, MARGIN = 1, MAX_TIME = 3,
    SERIALIZE = true, RELOAD_AFTER_ERROR = true, FLAG_UNDER_LOCK = true, CHECK_TIME_LAST = true,
    CHECK_COVERAGE = true, ONE_PER_STREAM = true, STOP_ON_LEASE_LOSS = false, DRAIN = true).*
}

// The pass returns while a worker still has an attempt.
module workers_no_drain {
  import workers(WORKERS = Set(1, 2), STREAMS = Set(1, 2, 3), MAX_PASSES = 2, MAX_FOREIGN = 1,
    DEADLINE = 1, MARGIN = 1, MAX_TIME = 3,
    SERIALIZE = true, RELOAD_AFTER_ERROR = true, FLAG_UNDER_LOCK = true, CHECK_TIME_LAST = true,
    CHECK_COVERAGE = true, ONE_PER_STREAM = true, STOP_ON_LEASE_LOSS = true, DRAIN = false).*
}

// The pass publishes a window whose stream it knows to have moved.
module workers_ignore_coverage {
  import workers(WORKERS = Set(1, 2), STREAMS = Set(1, 2, 3), MAX_PASSES = 2, MAX_FOREIGN = 1,
    DEADLINE = 1, MARGIN = 1, MAX_TIME = 3,
    SERIALIZE = true, RELOAD_AFTER_ERROR = true, FLAG_UNDER_LOCK = true, CHECK_TIME_LAST = true,
    CHECK_COVERAGE = false, ONE_PER_STREAM = true, STOP_ON_LEASE_LOSS = true, DRAIN = true).*
}
