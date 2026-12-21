// -*- mode: Bluespec; -*-
/**
 * Shared reads and the immutable byte cache of the Cold reader:
 * Reader.cached, Reader.sharedRead, cacheGet and cachePut in
 * internal/cold/cache.go and internal/cold/reader.go.
 *
 * AGENTS.md: "Caches hold only immutable, checksum-verified bytes" and
 * "Missing, corrupt or timed-out Cold data is an error, never an empty
 * result".
 *
 * Concurrent misses of one object range share one backend read (a flight).
 * The flight runs under a context detached from its creator, so that one
 * caller's timeout does not fail the others. The last waiter to leave cancels
 * the flight; a flight without waiters is never joined again, and a new caller
 * waits for it to drain before it starts another. At most MAX_FLIGHTS flights
 * exist at a time, abandoned ones included; beyond that a caller is refused.
 *
 * Atomicity. Each step is one critical section of cache.mu or one event
 * outside it:
 *   lookup   Reader.cached's cacheGet;
 *   enter    one iteration of sharedRead's loop under the lock: the ctx
 *            check, then join, create (and spawn the read), refuse, or find
 *            an abandoned flight. A context that ends right after the check is
 *            the cancel step that follows;
 *   drain    the select on an abandoned flight returning, merged with the
 *            next loop iteration (sound: done channels and contexts stay
 *            done). When both the context and the flight are done, Go's
 *            select picks either; the next iteration's ctx check makes both
 *            choices end the call, so the model ends it directly. The variant
 *            without that check (the code before it checked ctx on every
 *            iteration) lets the select pick the flight and continue;
 *   complete the flight's read: cache recheck, GET, checksum check, the
 *            readCtx check and cachePut, then the result under the lock. The
 *            read is one step because only the flight's own context, which
 *            only a departing last waiter cancels, decides between its
 *            outcomes;
 *   leave    the waiter's select returning with its outcome fixed;
 *   depart   the deferred decrement of waiters (and the cancellation by the
 *            last waiter) under the lock. Leave and depart are separate: a new
 *            caller may join between them, which is the race that decides
 *            whether a flight is abandoned;
 *   cancel   a caller's context ending; evict the LRU dropping an entry.
 *
 * Content: the bytes of a key are 1 when correct and 2 when corrupt; 0 means
 * absent from the cache.
 */
module sharedread {
  const CALLERS: Set[int]
  const KEYS: Set[str]
  // maxSharedReads.
  const MAX_FLIGHTS: int
  // Bounds: flights created and calls per caller.
  const MAX_FLIGHT_IDS: int
  const MAX_CALLS: int

  // Switches that are true in the implementation.
  // A caller never joins a flight whose waiters all left.
  const NO_JOIN_ABANDONED: bool
  // sharedRead checks the caller's context on every loop iteration, also
  // after waiting for an abandoned flight.
  const CTX_CHECK_EACH_ITERATION: bool
  // Only the last departing waiter cancels the flight.
  const CANCEL_ONLY_WHEN_LAST: bool
  // cachePut runs only after the checksum matched.
  const VERIFY_BEFORE_CACHE: bool

  type Outcome = Pending | Data(int) | Err(str)

  type Flight = {
    created: bool,
    key: str,
    waiters: int,
    canceled: bool,   // its read context was canceled
    done: bool,       // its done channel is closed
    inMap: bool,      // still in cache.flights
    result: Outcome,
  }

  type Caller =
    | Idle
    | Missed(str)                                   // cacheGet missed
    | Draining({ key: str, fid: int })             // waits for an abandoned flight
    | Attached({ key: str, fid: int })             // counted in the flight's waiters
    | Leaving({ key: str, fid: int, out: Outcome }) // select returned, not yet departed
    | Returned({ key: str, out: Outcome })

  type State = {
    callers: int -> Caller,
    ctxDone: int -> bool,
    calls: int -> int,
    flights: int -> Flight,
    nextFlight: int,
    cache: str -> int,
    // Ghost history.
    drained: int -> bool,        // the caller waited for an abandoned flight in this call
    drainedThenServed: bool,     // a caller that drained later got data
    canceledCreated: bool,       // a caller whose context had ended started a read
    cacheHitServed: bool,
  }

  var s: State
  var lastStep: str

  def FLIGHT_IDS: Set[int] = 0.to(MAX_FLIGHT_IDS - 1)

  def noFlight: Flight =
    { created: false, key: "", waiters: 0, canceled: false, done: false, inMap: false, result: Pending }

  // The flight of key k in cache.flights, or -1.
  def flightOf(st: State, k: str): int =
    FLIGHT_IDS.fold(-1, (acc, f) =>
      if (st.flights.get(f).inMap and st.flights.get(f).key == k) f else acc)

  def inMapCount(st: State): int = FLIGHT_IDS.filter(f => st.flights.get(f).inMap).size()

  def setCaller(st: State, c: int, v: Caller): State = { ...st, callers: st.callers.set(c, v) }

  def setFlight(st: State, f: int, v: Flight): State = { ...st, flights: st.flights.set(f, v) }

  // One iteration of sharedRead's loop under cache.mu, for caller c and key k;
  // checkCtx is whether this iteration checks the caller's context.
  def enterState(st: State, c: int, k: str, checkCtx: bool): State = {
    val f = flightOf(st, k)
    if (checkCtx and st.ctxDone.get(c))
      setCaller(st, c, Returned({ key: k, out: Err("context") }))
    else if (f >= 0 and st.flights.get(f).waiters == 0 and NO_JOIN_ABANDONED)
      { ...setCaller(st, c, Draining({ key: k, fid: f })), drained: st.drained.set(c, true) }
    else if (f >= 0)
      setFlight(setCaller(st, c, Attached({ key: k, fid: f })), f,
        { ...st.flights.get(f), waiters: st.flights.get(f).waiters + 1 })
    else if (inMapCount(st) >= MAX_FLIGHTS)
      setCaller(st, c, Returned({ key: k, out: Err("refused") }))
    else
      { ...setFlight(setCaller(st, c, Attached({ key: k, fid: st.nextFlight })), st.nextFlight,
          { created: true, key: k, waiters: 1, canceled: false, done: false, inMap: true, result: Pending }),
        nextFlight: st.nextFlight + 1,
        canceledCreated: st.canceledCreated or st.ctxDone.get(c) }
  }

  def enterLabel(st: State, c: int, k: str, checkCtx: bool): str = {
    val f = flightOf(st, k)
    if (checkCtx and st.ctxDone.get(c)) "context-error"
    else if (f >= 0 and st.flights.get(f).waiters == 0 and NO_JOIN_ABANDONED) "drain"
    else if (f >= 0) "join"
    else if (inMapCount(st) >= MAX_FLIGHTS) "refuse"
    else "create"
  }

  // A new flight needs a free identifier (a bound of the model, not of the code).
  def enterEnabled(st: State, c: int, k: str): bool = {
    val f = flightOf(st, k)
    st.ctxDone.get(c) or f >= 0 or inMapCount(st) >= MAX_FLIGHTS or st.nextFlight < MAX_FLIGHT_IDS
  }

  action init = all {
    s' = {
      callers: CALLERS.mapBy(_ => Idle),
      ctxDone: CALLERS.mapBy(_ => false),
      calls: CALLERS.mapBy(_ => 0),
      flights: FLIGHT_IDS.mapBy(_ => noFlight),
      nextFlight: 0,
      cache: KEYS.mapBy(_ => 0),
      drained: CALLERS.mapBy(_ => false),
      drainedThenServed: false,
      canceledCreated: false,
      cacheHitServed: false,
    },
    lastStep' = "init",
  }

  // Reader.cached: ctx check and cacheGet.
  action lookup(c: int, k: str): bool = all {
    s.callers.get(c) == Idle,
    s.calls.get(c) < MAX_CALLS,
    val st = { ...s, calls: s.calls.set(c, s.calls.get(c) + 1), drained: s.drained.set(c, false) }
    if (s.ctxDone.get(c))
      all { s' = setCaller(st, c, Returned({ key: k, out: Err("context") })), lastStep' = "context-error" }
    else if (s.cache.get(k) != 0)
      all {
        s' = { ...setCaller(st, c, Returned({ key: k, out: Data(s.cache.get(k)) })), cacheHitServed: true },
        lastStep' = "cache-hit",
      }
    else
      all { s' = setCaller(st, c, Missed(k)), lastStep' = "cache-miss" },
  }

  action enter(c: int): bool = all {
    match s.callers.get(c) { | Missed(k) => enterEnabled(s, c, k) | _ => false },
    match s.callers.get(c) {
      | Missed(k) => all { s' = enterState(s, c, k, true), lastStep' = enterLabel(s, c, k, true) }
      | _ => all { s' = s, lastStep' = lastStep }
    },
  }

  action drain(c: int): bool = all {
    match s.callers.get(c) {
      | Draining(d) => (s.ctxDone.get(c) or s.flights.get(d.fid).done) and enterEnabled(s, c, d.key)
      | _ => false
    },
    match s.callers.get(c) {
      | Draining(d) => {
          // Which ready case the select takes: the flight's done channel
          // (true) or the caller's context (false).
          val choices =
            if (CTX_CHECK_EACH_ITERATION) Set(not(s.ctxDone.get(c)))
            else if (s.ctxDone.get(c) and s.flights.get(d.fid).done) Set(true, false)
            else Set(not(s.ctxDone.get(c)))
          nondet viaDone = choices.oneOf()
          if (viaDone)
            all {
              s' = enterState(s, c, d.key, CTX_CHECK_EACH_ITERATION),
              lastStep' = enterLabel(s, c, d.key, CTX_CHECK_EACH_ITERATION),
            }
          else
            all { s' = setCaller(s, c, Returned({ key: d.key, out: Err("context") })), lastStep' = "context-error" }
        }
      | _ => all { s' = s, lastStep' = lastStep }
    },
  }

  // The flight's goroutine: read, verify, cache, publish the result.
  action complete(f: int): bool = all {
    s.flights.get(f).created,
    not(s.flights.get(f).done),
    val fl = s.flights.get(f)
    val k = fl.key
    nondet stored = Set("correct", "corrupt", "error").oneOf()
    val bytes = if (stored == "correct") 1 else if (stored == "corrupt") 2 else 0
    // The read function first rechecks the cache.
    val out =
      if (s.cache.get(k) != 0) Data(s.cache.get(k))
      else if (stored == "error") Err("store")
      else if (bytes != 1 and VERIFY_BEFORE_CACHE) Err("checksum")
      else if (fl.canceled) Err("canceled")
      else if (bytes != 1) Err("checksum")
      else Data(bytes)
    // cachePut runs after the checksum matched and the context is alive;
    // without the check, the bytes reach the cache before the comparison.
    val cached =
      if (s.cache.get(k) != 0 or stored == "error") s.cache.get(k)
      else if (not(VERIFY_BEFORE_CACHE) and not(fl.canceled)) bytes
      else if (bytes == 1 and not(fl.canceled)) bytes
      else s.cache.get(k)
    all {
      s' = { ...setFlight(s, f, { ...fl, done: true, inMap: false, result: out }),
             cache: s.cache.set(k, cached) },
      lastStep' = if (fl.canceled) "complete-canceled" else "complete",
    },
  }

  // The waiter's select returns: its own context or the flight's result.
  action leave(c: int): bool = all {
    match s.callers.get(c) {
      | Attached(a) => s.ctxDone.get(c) or s.flights.get(a.fid).done
      | _ => false
    },
    match s.callers.get(c) {
      | Attached(a) => all {
          s' = setCaller(s, c, Leaving({ key: a.key, fid: a.fid,
            out: if (s.ctxDone.get(c)) Err("context") else s.flights.get(a.fid).result })),
          lastStep' = "leave",
        }
      | _ => all { s' = s, lastStep' = lastStep }
    },
  }

  // The deferred decrement; the last waiter cancels the flight's read.
  action depart(c: int): bool = all {
    match s.callers.get(c) { | Leaving(_) => true | _ => false },
    match s.callers.get(c) {
      | Leaving(l) => {
          val fl = s.flights.get(l.fid)
          val left = fl.waiters - 1
          val cancelNow = left == 0 or not(CANCEL_ONLY_WHEN_LAST)
          val served = match l.out { | Data(_) => true | _ => false }
          all {
            s' = { ...setFlight(setCaller(s, c, Returned({ key: l.key, out: l.out })), l.fid,
                     { ...fl, waiters: left, canceled: fl.canceled or cancelNow }),
                   drainedThenServed: s.drainedThenServed or (served and s.drained.get(c)) },
            lastStep' = if (cancelNow and not(fl.done)) "depart-cancel" else "depart",
          }
        }
      | _ => all { s' = s, lastStep' = lastStep }
    },
  }

  action cancel(c: int): bool = all {
    not(s.ctxDone.get(c)),
    match s.callers.get(c) { | Returned(_) => false | _ => true },
    s' = { ...s, ctxDone: s.ctxDone.set(c, true) },
    lastStep' = "cancel",
  }

  // The caller starts its next call with a fresh context.
  action restart(c: int): bool = all {
    match s.callers.get(c) { | Returned(_) => true | _ => false },
    s.calls.get(c) < MAX_CALLS,
    s' = { ...setCaller(s, c, Idle), ctxDone: s.ctxDone.set(c, false) },
    lastStep' = "restart",
  }

  action evict(k: str): bool = all {
    s.cache.get(k) != 0,
    s' = { ...s, cache: s.cache.set(k, 0) },
    lastStep' = "evict",
  }

  action idle = all { s' = s, lastStep' = lastStep }

  action step = any {
    nondet c = CALLERS.oneOf()
    nondet k = KEYS.oneOf()
    any { lookup(c, k), enter(c), drain(c), leave(c), depart(c), cancel(c), restart(c) },
    nondet f = FLIGHT_IDS.oneOf()
    complete(f),
    nondet k = KEYS.oneOf()
    evict(k),
    idle,
  }

  // ---------------------------------------------------------------------------
  // Safety properties

  def attachedTo(c: int): int = match s.callers.get(c) {
    | Attached(a) => a.fid
    | Leaving(l) => l.fid
    | _ => -1
  }

  // A caller counted as a waiter never sits on a canceled flight: one
  // caller's timeout never cancels the read another live caller waits for.
  val LiveWaitersNotCanceled =
    CALLERS.forall(c => attachedTo(c) >= 0 implies not(s.flights.get(attachedTo(c)).canceled))

  // No caller ever receives the flight's cancellation error: it fails only
  // with its own context error, a store or checksum error, or a refusal.
  val NoSpuriousCancellation =
    CALLERS.forall(c => match s.callers.get(c) {
      | Returned(r) => r.out != Err("canceled")
      | Leaving(l) => l.out != Err("canceled")
      | _ => true
    })

  // The waiter count of each flight is the number of callers counted on it.
  val WaitersCounted =
    FLIGHT_IDS.forall(f => s.flights.get(f).waiters == CALLERS.filter(c => attachedTo(c) == f).size())

  // Backend reads in progress, abandoned ones included, stay within the bound.
  val FlightsBounded =
    FLIGHT_IDS.filter(f => s.flights.get(f).created and not(s.flights.get(f).done)).size() <= MAX_FLIGHTS

  // Concurrent misses of one key share one flight.
  val OneFlightPerKey =
    KEYS.forall(k => FLIGHT_IDS.filter(f => s.flights.get(f).inMap and s.flights.get(f).key == k).size() <= 1)

  // A caller whose context has ended never starts a backend read: it would
  // hold one of the MAX_FLIGHTS slots, refusing live callers, for nothing.
  val NoReadForCanceledCaller = not(s.canceledCreated)

  // The cache holds only verified bytes.
  val CacheVerified = KEYS.forall(k => s.cache.get(k) == 0 or s.cache.get(k) == 1)

  // Every caller that gets bytes gets the verified bytes of its key.
  val ReturnedDataVerified =
    CALLERS.forall(c => match s.callers.get(c) {
      | Returned(r) => match r.out { | Data(v) => v == 1 | _ => true }
      | _ => true
    })

  val Safety = and {
    LiveWaitersNotCanceled,
    NoSpuriousCancellation,
    WaitersCounted,
    FlightsBounded,
    OneFlightPerKey,
    NoReadForCanceledCaller,
    CacheVerified,
    ReturnedDataVerified,
  }

  // ---------------------------------------------------------------------------
  // Witnesses: each claims a situation never happens; a counterexample shows
  // that it is reachable.

  val NeverShared = FLIGHT_IDS.forall(f => s.flights.get(f).waiters < 2)
  val NeverRefused = lastStep != "refuse"
  val NeverAbandoned = lastStep != "depart-cancel"
  val NeverDrainedThenServed = not(s.drainedThenServed)
  val NeverCacheHit = not(s.cacheHitServed)
}

// The implementation: two callers, two keys, room for one flight, so that
// refusals, sharing and abandoned flights all occur.
module sharedread_impl {
  import sharedread(
    CALLERS = 0.to(1),
    KEYS = Set("a", "b"),
    MAX_FLIGHTS = 1,
    MAX_FLIGHT_IDS = 4,
    MAX_CALLS = 2,
    NO_JOIN_ABANDONED = true,
    CTX_CHECK_EACH_ITERATION = true,
    CANCEL_ONLY_WHEN_LAST = true,
    VERIFY_BEFORE_CACHE = true,
  ).*
}

// A caller joins a flight whose waiters all left and whose read is canceled.
module sharedread_join_abandoned {
  import sharedread(
    CALLERS = 0.to(1), KEYS = Set("a", "b"), MAX_FLIGHTS = 1, MAX_FLIGHT_IDS = 4, MAX_CALLS = 2,
    NO_JOIN_ABANDONED = false,
    CANCEL_ONLY_WHEN_LAST = true, VERIFY_BEFORE_CACHE = true, CTX_CHECK_EACH_ITERATION = true,
  ).*
}

// Every departing waiter cancels the shared read.
module sharedread_cancel_on_every_leave {
  import sharedread(
    CALLERS = 0.to(1), KEYS = Set("a", "b"), MAX_FLIGHTS = 1, MAX_FLIGHT_IDS = 4, MAX_CALLS = 2,
    CANCEL_ONLY_WHEN_LAST = false,
    NO_JOIN_ABANDONED = true, VERIFY_BEFORE_CACHE = true, CTX_CHECK_EACH_ITERATION = true,
  ).*
}

// The bytes enter the cache before the checksum comparison.
module sharedread_cache_before_verify {
  import sharedread(
    CALLERS = 0.to(1), KEYS = Set("a", "b"), MAX_FLIGHTS = 1, MAX_FLIGHT_IDS = 4, MAX_CALLS = 2,
    VERIFY_BEFORE_CACHE = false,
    NO_JOIN_ABANDONED = true, CANCEL_ONLY_WHEN_LAST = true, CTX_CHECK_EACH_ITERATION = true,
  ).*
}

// The code before it checked the caller's context on every iteration: after
// waiting for an abandoned flight, a canceled caller may start a new read.
module sharedread_ctx_checked_once {
  import sharedread(
    CALLERS = 0.to(1), KEYS = Set("a", "b"), MAX_FLIGHTS = 1, MAX_FLIGHT_IDS = 4, MAX_CALLS = 2,
    CTX_CHECK_EACH_ITERATION = false,
    NO_JOIN_ABANDONED = true, CANCEL_ONLY_WHEN_LAST = true, VERIFY_BEFORE_CACHE = true,
  ).*
}

// ADR 0034. Refine one flight's complete step with a two-tick probe,
// one optional late waiter with no remaining budget and one disk slot.
// Source handoff does not release a detached worker's slot. A trial
// becomes eligible after cooldown. Time abstracts scheduler delays.
module indexprobe_impl {
  var p: { phase: str, budget: int, follower: bool, worker: bool, pending: bool,
           overrun: bool, reserved: bool, cooldown: bool, source: bool, hit: bool }

  action init = p' = {phase:"probe", budget:2, follower:false, worker:true, pending:false,
                      overrun:false, reserved:true, cooldown:false, source:false, hit:false}
  action transition(keepSlot: bool, respectBudget: bool, ignoreLate: bool, holdResult: bool, checkExpiry: bool): bool = any {
    all { p.phase == "probe", not(p.follower), p' = p.with("follower", true) },
    all { p.phase == "probe", p.follower, p' = p.with("follower", false) },
    all { p.phase == "probe", p.budget > 0, not(p.follower) or not(respectBudget),
          p' = p.with("budget", p.budget-1).with("overrun",p.follower) },
    all { p.phase == "probe", p.budget == 0 or p.follower,
          p' = p.with("phase","fallback").with("source",true).with("reserved",keepSlot) },
    all { p.phase == "probe", p' = p.with("phase","fallback").with("source",true)
          .with("reserved",keepSlot).with("cooldown",true) },
    // The send precedes the leader's decision. A waiter can join in between.
    all { p.worker, p' = p.with("worker",false).with("pending",true)
          .with("reserved",p.reserved and holdResult) },
    all { p.pending,
          val expired = p.budget == 0 or p.follower
          val accepted = if (p.source) not(ignoreLate) else not(expired and checkExpiry)
          p' = p.with("pending",false).with("reserved",false)
                .with("hit",accepted).with("phase","done") },
    all { p.cooldown, not(p.worker), not(p.pending), p' = p.with("cooldown",false).with("phase","trial") },
    p' = p,
  }
  action step = transition(true,true,true,true,true)
  val ProbeIsolation = and {
    not(p.overrun),
    (p.worker or p.pending) implies p.reserved,
    p.hit implies (not(p.source) and p.budget > 0 and not(p.follower)),
  }
  val NeverTrial = p.phase != "trial"
}

module indexprobe_release_early {
  import indexprobe_impl.init
  import indexprobe_impl.transition
  import indexprobe_impl.ProbeIsolation
  action step = transition(false,true,true,true,true)
}
module indexprobe_accept_late {
  import indexprobe_impl.init
  import indexprobe_impl.transition
  import indexprobe_impl.ProbeIsolation
  action step = transition(true,true,false,true,true)
}

module indexprobe_wait_over_budget {
  import indexprobe_impl.init
  import indexprobe_impl.transition
  import indexprobe_impl.ProbeIsolation
  action step = transition(true,false,true,true,true)
}

module indexprobe_release_on_send {
  import indexprobe_impl.init
  import indexprobe_impl.transition
  import indexprobe_impl.ProbeIsolation
  action step = transition(true,true,true,false,true)
}

module indexprobe_expired_hit {
  import indexprobe_impl.init
  import indexprobe_impl.transition
  import indexprobe_impl.ProbeIsolation
  action step = transition(true,true,true,true,false)
}
