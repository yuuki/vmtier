// -*- mode: Bluespec; -*-
/**
 * The S3 request budget of one process: requestBudget and budgetTransport in
 * internal/objectstore/budget.go.
 *
 * AGENTS.md: "all S3 attempts (SDK retries too) share one per-process budget,
 * a permit held until the body closes."
 *
 * Every HTTP attempt, including each SDK retry, runs budgetTransport.RoundTrip:
 * acquire a permit, send the request, and keep the permit until the response
 * body is closed. acquire admits at once when the queue is empty, a permit is
 * free and the pacing interval has passed; otherwise it joins a bounded FIFO
 * queue or is rejected. A queued attempt blocks in a select on b.changed (and
 * a timer while it waits for pacing). Every release, admission from the queue
 * and cancellation closes b.changed (notifyLocked), which wakes every waiter.
 *
 * Atomicity. Each step below is one critical section of b.mu, or one event
 * outside it:
 *   start    acquire up to its first unlock: the ctx check, the fast path, the
 *            rejection, or the enqueue plus the first loop iteration;
 *   wake     the select returning plus the next loop iteration under b.mu.
 *            Merging them is sound: every select condition (closed channel,
 *            done context, expired timer) stays true once true, so a wake
 *            that other steps overtake is the same as a later wake;
 *   transmit the base RoundTrip returning, with an immediate release when it
 *            fails or has no body (the release closure takes b.mu itself);
 *   close    budgetBody.Close and its release;
 *   cancel   the request context ending (outside b.mu, at any time);
 *   retry    the SDK starting the next attempt of a request, or a new request
 *            reusing the goroutine;
 *   tick     the clock advancing.
 * Time is discrete; INTERVAL is the pacing interval in ticks.
 *
 * A query that needs more requests than the budget can admit before its deadline
 * is refused (S3.EarliestRequest, ADR 0039). estimate takes such an estimate at
 * any time: the n-th later admission is not before max(now, next) + (n-1) *
 * INTERVAL, whoever sends the requests.
 *
 * Not modeled: the counters that only feed metrics (Attempts, waiting time),
 * HTTP itself, and which goroutine runs which request.
 */
module s3budget {
  // HTTP attempt slots: goroutines that call RoundTrip concurrently.
  const ATTEMPTS: Set[int]
  // requestBudget.maxInFlight, maxQueued and interval (ticks; 0 = no pacing).
  const MAX_IN_FLIGHT: int
  const MAX_QUEUED: int
  const INTERVAL: int
  // Bounds that keep the state space finite.
  const MAX_TIME: int
  const MAX_RETRIES: int

  // Switches that are true in the implementation. A check configuration
  // turns one off to show that the property it protects is not vacuous.
  // budgetTransport keeps the permit until the body is closed.
  const HOLD_UNTIL_CLOSE: bool
  // The cancellation path of acquire calls notifyLocked.
  const NOTIFY_ON_CANCEL: bool
  // An admission from the queue calls notifyLocked.
  const NOTIFY_ON_ADMIT: bool
  // The fast path admits only when no attempt is queued.
  const FAST_PATH_NEEDS_EMPTY_QUEUE: bool
  // The release closure and budgetBody.Close run at most once (sync.Once).
  const RELEASE_ONCE: bool
  // admitLocked moves b.next one interval ahead (requests_per_second).
  const PACE: bool
  // Whether a run takes an estimate. It changes nothing else, so the checks of the
  // other properties leave it out.
  const ESTIMATE: bool
  // The first request of an estimate waits for b.next, and only the others for
  // one interval more each. Without it the estimate counts one interval too many.
  const ESTIMATE_FROM_NEXT: bool

  // A blocked attempt waits for b.changed of generation gen to be closed and,
  // when timerAt >= 0, for its pacing timer to fire at timerAt.
  type Wait = { gen: int, timerAt: int }

  type Pc =
    | Idle               // not started, or the next attempt of a retry
    | Waiting(Wait)      // queued, blocked in the select
    | Holding            // admitted; the base RoundTrip is running
    | BodyOpen(bool)     // response body open; true when it holds the permit
    | Done(bool)         // finished; true when it ended by closing a body

  type Budget = {
    pc: int -> Pc,
    canceled: int -> bool,   // the attempt's context is done
    holds: int -> bool,      // the attempt holds an unreleased permit (ghost)
    inFlight: int,           // stats.InFlightRequests
    queued: int,             // stats.QueuedRequests
    queue: List[int],        // b.queue, FIFO
    gen: int,                // generation of b.changed
    next: int,               // b.next: earliest time of the next admission
    now: int,
    retries: int,
    overtaken: bool,         // ghost: an admission bypassed a queued attempt
    doubleRelease: bool,     // ghost: a permit was released twice
    lastAdmit: int,          // ghost: time of the last admission
    paceBroken: bool,        // ghost: two admissions less than INTERVAL apart
    retriedSlot: int,        // ghost: the slot that started an SDK retry, or -1
    retryAdmitted: bool,     // ghost: that retry's attempt was admitted
    estimate: int,           // the earliest time of the next admission after the estimate, or -1
    estimateBroken: bool,    // ghost: an admission was earlier than the estimate says
  }

  var b: Budget
  // The last step, to make traces readable and witnesses easy to state.
  var lastStep: str

  // ---------------------------------------------------------------------------
  // Helpers

  def isWaiting(p: Pc): bool = match p { | Waiting(_) => true | _ => false }
  def isBodyOpen(p: Pc): bool = match p { | BodyOpen(_) => true | _ => false }
  def isDone(p: Pc): bool = match p { | Done(_) => true | _ => false }

  // admitLocked: count the permit and set the pacing deadline.
  def admit(s: Budget, a: int): Budget = {
    ...s,
    pc: s.pc.set(a, Holding),
    holds: s.holds.set(a, true),
    inFlight: s.inFlight + 1,
    next: if (PACE) s.now + INTERVAL else s.next,
    lastAdmit: s.now,
    paceBroken: s.paceBroken or s.now < s.lastAdmit + INTERVAL,
    retryAdmitted: s.retryAdmitted or a == s.retriedSlot,
    estimate: if (s.estimate >= 0) s.estimate + INTERVAL else s.estimate,
    estimateBroken: s.estimateBroken or s.now < s.estimate,
  }

  // The release closure: uncount the permit and wake every waiter.
  def release(s: Budget, a: int): Budget = {
    ...s,
    holds: s.holds.set(a, false),
    inFlight: s.inFlight - 1,
    gen: s.gen + 1,
    doubleRelease: s.doubleRelease or not(s.holds.get(a)),
  }

  def notifyIf(s: Budget, notify: bool): Budget =
    if (notify) { ...s, gen: s.gen + 1 } else s

  // One iteration of acquire's loop for the queued attempt a, under b.mu.
  def loopBody(s: Budget, a: int): Budget =
    if (s.canceled.get(a))
      notifyIf({ ...s,
        pc: s.pc.set(a, Done(false)),
        queue: s.queue.select(x => x != a),
        queued: s.queued - 1,
      }, NOTIFY_ON_CANCEL)
    else if (isHead(s, a) and s.inFlight < MAX_IN_FLIGHT and s.now >= s.next)
      notifyIf(admit({ ...s, queue: s.queue.tail(), queued: s.queued - 1 }, a), NOTIFY_ON_ADMIT)
    else if (isHead(s, a) and s.inFlight < MAX_IN_FLIGHT)
      { ...s, pc: s.pc.set(a, Waiting({ gen: s.gen, timerAt: s.next })) }
    else
      { ...s, pc: s.pc.set(a, Waiting({ gen: s.gen, timerAt: -1 })) }

  def loopLabel(s: Budget, a: int): str =
    if (s.canceled.get(a)) "cancel-queued"
    else if (isHead(s, a) and s.inFlight < MAX_IN_FLIGHT and s.now >= s.next) "admit-queued"
    else if (isHead(s, a) and s.inFlight < MAX_IN_FLIGHT) "wait-pacing"
    else "wait"

  def enqueued(s: Budget, a: int): Budget =
    { ...s, queue: s.queue.append(a), queued: s.queued + 1 }

  def isHead(s: Budget, a: int): bool = s.queue.length() > 0 and s.queue.head() == a

  def fastPathOpen(s: Budget): bool = and {
    not(FAST_PATH_NEEDS_EMPTY_QUEUE) or s.queue.length() == 0,
    s.inFlight < MAX_IN_FLIGHT,
    s.now >= s.next,
  }

  // ---------------------------------------------------------------------------
  // Steps

  action init = all {
    b' = {
      pc: ATTEMPTS.mapBy(_ => Idle),
      canceled: ATTEMPTS.mapBy(_ => false),
      holds: ATTEMPTS.mapBy(_ => false),
      inFlight: 0,
      queued: 0,
      queue: [],
      gen: 0,
      next: 0,
      now: 0,
      retries: 0,
      overtaken: false,
      doubleRelease: false,
      lastAdmit: -INTERVAL,
      paceBroken: false,
      retriedSlot: -1,
      retryAdmitted: false,
      estimate: -1,
      estimateBroken: false,
    },
    lastStep' = "init",
  }

  // acquire, up to its first unlock.
  action start(a: int): bool = all {
    b.pc.get(a) == Idle,
    if (b.canceled.get(a))
      all { b' = { ...b, pc: b.pc.set(a, Done(false)) }, lastStep' = "start-canceled" }
    else if (fastPathOpen(b))
      all {
        b' = { ...admit(b, a), overtaken: b.overtaken or b.queue.length() > 0 },
        lastStep' = "admit-fast",
      }
    else if (b.queue.length() >= MAX_QUEUED)
      all { b' = { ...b, pc: b.pc.set(a, Done(false)) }, lastStep' = "reject" }
    else
      all { b' = loopBody(enqueued(b, a), a), lastStep' = loopLabel(enqueued(b, a), a) },
  }

  // The select returns (closed b.changed, done context, or fired timer), then
  // the loop runs again under b.mu.
  action wake(a: int): bool = all {
    match b.pc.get(a) {
      | Waiting(w) => or {
          b.gen > w.gen,
          b.canceled.get(a),
          w.timerAt >= 0 and b.now >= w.timerAt,
        }
      | _ => false
    },
    b' = loopBody(b, a),
    lastStep' = loopLabel(b, a),
  }

  // The base RoundTrip returns: an error, a response without a body, or a
  // response whose body the caller must close.
  action transmit(a: int): bool = all {
    b.pc.get(a) == Holding,
    nondet outcome = Set("error", "no-body", "body").oneOf()
    all {
      b' = if (outcome != "body")
          { ...release(b, a), pc: b.pc.set(a, Done(false)) }
        else if (HOLD_UNTIL_CLOSE)
          { ...b, pc: b.pc.set(a, BodyOpen(true)) }
        else
          { ...release(b, a), pc: b.pc.set(a, BodyOpen(false)) },
      lastStep' = if (outcome == "body") "transmit-body" else "transmit-done",
    },
  }

  // budgetBody.Close.
  action closeBody(a: int): bool = all {
    isBodyOpen(b.pc.get(a)),
    b' = match b.pc.get(a) {
      | BodyOpen(permit) =>
          if (permit) { ...release(b, a), pc: b.pc.set(a, Done(true)) }
          else { ...b, pc: b.pc.set(a, Done(true)) }
      | _ => b
    },
    lastStep' = "close",
  }

  // A second Close of the same body (the SDK and the caller both close it).
  // With sync.Once it changes nothing, so the step exists only without it.
  action closeAgain(a: int): bool = all {
    not(RELEASE_ONCE),
    b.pc.get(a) == Done(true),
    b' = { ...release(b, a), pc: b.pc.set(a, Done(false)) },
    lastStep' = "close-again",
  }

  // The request context ends: deadline, caller cancellation or shutdown.
  action cancel(a: int): bool = all {
    not(isDone(b.pc.get(a))),
    not(b.canceled.get(a)),
    b' = { ...b, canceled: b.canceled.set(a, true) },
    lastStep' = "cancel",
  }

  // The SDK retries the request with a new attempt. The SDK closes the
  // previous attempt's response body before it starts the next attempt (the
  // vendored service/s3 deserializers close it within each attempt), so a
  // retry starts only after its slot's previous attempt is done.
  action retry(a: int): bool = all {
    isDone(b.pc.get(a)),
    b.retries < MAX_RETRIES,
    b' = { ...b,
      pc: b.pc.set(a, Idle),
      canceled: b.canceled.set(a, false),
      retries: b.retries + 1,
      retriedSlot: a,
    },
    lastStep' = "retry",
  }

  // requestBudget.earliest: a query estimates when its requests can be admitted.
  // One estimate for each run is enough, because it changes nothing else.
  action takeEstimate = all {
    ESTIMATE,
    b.estimate < 0,
    val first = if (b.now > b.next) b.now else b.next
    b' = { ...b, estimate: if (ESTIMATE_FROM_NEXT) first else first + INTERVAL },
    lastStep' = "estimate",
  }

  action tick = all {
    b.now < MAX_TIME,
    b' = { ...b, now: b.now + 1 },
    lastStep' = "tick",
  }

  // Nothing happens. Keeps bounded runs free of artificial deadlocks.
  action idle = all { b' = b, lastStep' = lastStep }

  action step = any {
    nondet a = ATTEMPTS.oneOf()
    any { start(a), wake(a), transmit(a), closeBody(a), closeAgain(a), cancel(a), retry(a) },
    takeEstimate,
    tick,
    idle,
  }

  // ---------------------------------------------------------------------------
  // Safety properties

  def holders: Set[int] = ATTEMPTS.filter(a => b.holds.get(a))

  // The in-flight counter counts exactly the permits held: no leak, no double
  // release.
  val InFlightMatchesPermits = b.inFlight == holders.size()

  // Never more admitted attempts than maxInFlight.
  val InFlightBounded = b.inFlight >= 0 and b.inFlight <= MAX_IN_FLIGHT

  // A permit covers the whole response: requests in flight plus open response
  // bodies never exceed maxInFlight. This bounds the HTTP exchanges in
  // progress, not idle pooled connections or work the server still does for
  // a request the client abandoned.
  val ConnectionsBounded =
    ATTEMPTS.filter(a => b.pc.get(a) == Holding or isBodyOpen(b.pc.get(a))).size() <= MAX_IN_FLIGHT

  // An open body must itself hold a permit, even before another attempt
  // arrives. Check the actual holds map independently of BodyOpen's flag.
  val OpenBodiesHoldPermits =
    ATTEMPTS.forall(a => isBodyOpen(b.pc.get(a)) implies b.holds.get(a))

  // Every held permit belongs to a running request or an open body.
  val PermitsBelongToLiveAttempts =
    ATTEMPTS.forall(a => b.holds.get(a) implies (b.pc.get(a) == Holding or b.pc.get(a) == BodyOpen(true)))

  // The queue holds exactly the blocked attempts, each once, within its bound,
  // and the queued counter matches it.
  val QueueConsistent = and {
    b.queue.length() <= MAX_QUEUED,
    b.queued == b.queue.length(),
    b.queue.indices().forall(i => b.queue.indices().forall(j => i != j implies b.queue[i] != b.queue[j])),
    ATTEMPTS.forall(a => isWaiting(b.pc.get(a)) iff b.queue.indices().exists(i => b.queue[i] == a)),
  }

  // FIFO: no attempt is admitted while an earlier one is still queued.
  val NoOvertaking = not(b.overtaken)

  // A permit is released at most once.
  val ReleaseOnce = not(b.doubleRelease)

  // Pacing: no two admissions are less than the interval apart.
  val PacingRespected = not(b.paceBroken)

  // The n-th admission after an estimate is not earlier than the estimate says.
  val EstimateIsLowerBound = not(b.estimateBroken)

  // No lost wakeup: the queue head is never blocked on the current b.changed
  // without a timer while a permit is free. Such an attempt could only be
  // woken by an unrelated later event, or never.
  val NoLostWakeup =
    ATTEMPTS.forall(a => match b.pc.get(a) {
      | Waiting(w) =>
          (w.timerAt < 0 and w.gen == b.gen and not(b.canceled.get(a)))
            implies not(isHead(b, a) and b.inFlight < MAX_IN_FLIGHT)
      | _ => true
    })

  val Safety = and {
    InFlightMatchesPermits,
    InFlightBounded,
    ConnectionsBounded,
    OpenBodiesHoldPermits,
    PermitsBelongToLiveAttempts,
    QueueConsistent,
    NoOvertaking,
    ReleaseOnce,
    PacingRespected,
    EstimateIsLowerBound,
    NoLostWakeup,
  }

  // ---------------------------------------------------------------------------
  // Witnesses. Each claims that a situation never happens; the checker must
  // refute it with a trace, which shows that the situation is reachable and
  // that the properties above are not checked vacuously.

  val NeverRejected = lastStep != "reject"
  val NeverCanceledWhileQueued = lastStep != "cancel-queued"
  val NeverAdmittedFromQueue = lastStep != "admit-queued"
  val NeverPacedWait = lastStep != "wait-pacing"
  val NeverRetryAdmitted = not(b.retryAdmitted)
  // An attempt leaves the queue exactly at the time of the estimate.
  val NeverEstimateReached =
    not(lastStep == "admit-queued" and b.estimate >= 0 and b.estimate == b.lastAdmit + INTERVAL)
  val NeverAllBodiesOpen = ATTEMPTS.filter(a => b.pc.get(a) == BodyOpen(true)).size() < MAX_IN_FLIGHT
}

// The implementation: four concurrent attempts, two permits, a queue of two,
// pacing of one tick and one SDK retry.
module s3budget_impl {
  import s3budget(
    ATTEMPTS = 0.to(3),
    MAX_IN_FLIGHT = 2,
    MAX_QUEUED = 2,
    INTERVAL = 1,
    MAX_TIME = 3,
    MAX_RETRIES = 1,
    HOLD_UNTIL_CLOSE = true,
    NOTIFY_ON_CANCEL = true,
    NOTIFY_ON_ADMIT = true,
    FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true,
    PACE = true,
    ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// A transport that releases the permit when RoundTrip returns.
module s3budget_release_on_return {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    HOLD_UNTIL_CLOSE = false,
    NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true, RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// A queued attempt that gives up without waking the others.
module s3budget_no_notify_on_cancel {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    NOTIFY_ON_CANCEL = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true, RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// An admission from the queue that does not wake the next waiter.
module s3budget_no_notify_on_admit {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    NOTIFY_ON_ADMIT = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true, RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// A fast path that ignores queued attempts.
module s3budget_fast_path_ignores_queue {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    FAST_PATH_NEEDS_EMPTY_QUEUE = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// A body whose Close releases the permit every time it is called.
module s3budget_release_every_close {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    RELEASE_ONCE = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// admitLocked without the pacing deadline: requests_per_second is ignored.
module s3budget_no_pacing {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    PACE = false,
    ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true,
  ).*
}

// Queries estimate when the budget admits their requests: three attempts.
module s3budget_estimate {
  import s3budget(
    ATTEMPTS = 0.to(2), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 2, MAX_TIME = 6, MAX_RETRIES = 1,
    ESTIMATE = true, ESTIMATE_FROM_NEXT = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true,
  ).*
}

// An estimate that counts an interval before the first request too: it refuses
// queries that the budget could serve.
module s3budget_estimate_one_more {
  import s3budget(
    ATTEMPTS = 0.to(2), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 2, MAX_TIME = 6, MAX_RETRIES = 1,
    ESTIMATE = true, ESTIMATE_FROM_NEXT = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true,
  ).*
}
