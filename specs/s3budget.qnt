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
 * free and the pacing interval has passed; otherwise it joins a bounded queue
 * or is rejected. A queued attempt blocks in a select on b.changed, on its own
 * admission, and, if it is the oldest one, on a timer while it waits for pacing.
 * Every release and cancellation, and every admission of the oldest attempt,
 * closes b.changed (notifyLocked), which wakes every waiter.
 *
 * Order (ADR 0042). When an admission is due, the oldest queued attempt decides
 * who gets it: the attempt of the query that has sent the fewest requests so far,
 * and the older one of two equal ones. An attempt that several queries wait for
 * counts as one of the query with the fewest, and its admission counts for all of
 * them. The oldest attempt takes the admission itself if it belongs to no query,
 * such as one of the archiver, or if MAX_PASSES others passed it. An attempt whose
 * context has ended leaves the queue and gets no admission. The oldest attempt, and not the chosen
 * one, holds the timer, because the choice can change while they wait.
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
 *   join     another query starting to wait for the object of a queued attempt;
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
  // The query that sends the attempts of a slot, or -1 for one without a query.
  const QUERY: int -> int
  // How many others can pass the oldest queued attempt in a row.
  const MAX_PASSES: int
  // How many requests query 0 can have sent before the run begins.
  const SENT_BEFORE: Set[int]
  // Whether attempts belong to queries.
  // Without queries the queue keeps the order of arrival, and the model leaves out the
  // counts and the bound of the wait, which makes the other checks much faster.
  const WITH_QUERIES: bool
  // Whether queries join queued attempts of each other.
  const JOINS: bool
  // When the budget can admit the first attempt: 0, or later after an earlier request.
  const FIRST_AT: int
  // The attempts whose context can end while they run.
  const CANCELABLE: Set[int]
  // How a request can end: "error", "no-body" or "body".
  const OUTCOMES: Set[str]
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
  // The query with the fewest requests goes first, and not the oldest attempt.
  const FEWEST_FIRST: bool
  // The oldest attempt goes after MAX_PASSES others.
  const LIMIT_PASSES: bool
  // The oldest attempt goes at once if it belongs to no query.
  const OTHERS_KEEP_TURN: bool
  // An attempt counts for every query that waits for it, and not only for the
  // query that sent it.
  const COUNT_JOINED: bool
  // An admission counts for every query that waits for the attempt, and not only for
  // the query that sent it.
  const CHARGE_JOINED: bool
  // The attempt after a canceled oldest one starts with no passes.
  const PASSES_END_WITH_CANCEL: bool
  // An attempt whose context has ended is not chosen.
  const SKIP_CANCELED: bool
  // The oldest attempt sets its timer again after another one passed it.
  const TIMER_AFTER_PASS: bool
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
    queue: List[int],        // b.queue, in the order of arrival
    waiters: int -> Set[int], // the queries that wait for the attempt
    sent: int -> int,        // the requests that each query has sent
    passed: int -> int,      // budgetWaiter.passed: how many passed the attempt while it was the oldest
    gen: int,                // generation of b.changed
    next: int,               // b.next: earliest time of the next admission
    now: int,
    retries: int,
    overtaken: bool,         // ghost: an arriving attempt was admitted past the queue
    wrongTurn: bool,         // ghost: an admission from the queue broke the order
    used: int -> int,        // ghost: admissions of attempts that each query waited for
    behind: int -> int,      // ghost: admissions of younger attempts while this one was the oldest
    found: int -> int,       // ghost: how many others were in the queue when the attempt came
    left: int -> int,        // ghost: how many others may still be admitted first, or 0 for one that is not queued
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

  val QUERIES: Set[int] = ATTEMPTS.map(a => QUERY.get(a)).filter(q => q >= 0)

  def ofQuery(a: int): bool = QUERY.get(a) >= 0

  // The requests that the query with the fewest has sent, of those that wait for a.
  def fewest(s: Budget, a: int): int = {
    val counts = s.waiters.get(a).map(q => s.sent.get(q))
    counts.fold(1000, (least, n) => if (n < least) n else least)
  }

  // Ghost: the same for the requirement, from the count that the switches do not change.
  def fewestUsed(s: Budget, a: int): int = {
    val counts = s.waiters.get(a).map(q => s.used.get(q))
    counts.fold(1000, (least, n) => if (n < least) n else least)
  }

  def rank(s: Budget, a: int): int =
    if (COUNT_JOINED) fewest(s, a) else s.sent.get(QUERY.get(a))

  // requestBudget.turn: the queued attempt that gets the admission that is due.
  def turn(s: Budget): int = {
    val oldest = s.queue.head()
    if (not(WITH_QUERIES) or not(FEWEST_FIRST) or (LIMIT_PASSES and s.passed.get(oldest) >= MAX_PASSES)) oldest
    else if (OTHERS_KEEP_TURN and not(ofQuery(oldest))) oldest
    else s.queue.tail().foldl(oldest, (best, a) =>
      if (not(ofQuery(a)) or (SKIP_CANCELED and s.canceled.get(a))) best
      else if (not(ofQuery(best)) or rank(s, a) < rank(s, best)) a
      else best)
  }

  // Ghost: whether attempt a may get the next admission from the queue. This is
  // the requirement, stated without the search that turn does and with its own counts.
  def mayGo(s: Budget, a: int): bool = if (not(WITH_QUERIES)) a == s.queue.head() else {
    val oldest = s.queue.head()
    val rivals = s.queue.indices().map(i => s.queue[i]).filter(x => ofQuery(x) and not(s.canceled.get(x)))
    and {
      not(s.canceled.get(a)),
      if (a == oldest)
        or {
          not(ofQuery(a)),
          s.behind.get(a) >= MAX_PASSES,
          rivals.forall(x => fewestUsed(s, a) <= fewestUsed(s, x)),
        }
      else and {
        ofQuery(oldest),
        ofQuery(a),
        s.behind.get(oldest) < MAX_PASSES,
        rivals.forall(x => fewestUsed(s, a) <= fewestUsed(s, x)),
        // Of two equal ones the older one goes.
        s.queue.indices().forall(i => s.queue.indices().forall(j =>
          (s.queue[j] == a and i < j and s.queue[i].in(rivals)) implies fewestUsed(s, a) < fewestUsed(s, s.queue[i]))),
      },
    }
  }

  // admitLocked: count the permit and the request, and set the pacing deadline.
  def admit(s: Budget, a: int): Budget = {
    ...s,
    sent: if (not(WITH_QUERIES)) s.sent else s.sent.keys().mapBy(q =>
      if (q == QUERY.get(a) or (CHARGE_JOINED and q.in(s.waiters.get(a)))) s.sent.get(q) + 1 else s.sent.get(q)),
    used: if (not(WITH_QUERIES)) s.used else s.used.keys().mapBy(q =>
      if (q.in(s.waiters.get(a))) s.used.get(q) + 1 else s.used.get(q)),
    // What the attempt was while it waited does not matter any more.
    passed: if (not(WITH_QUERIES)) s.passed else s.passed.set(a, 0),
    behind: if (not(WITH_QUERIES)) s.behind else s.behind.set(a, 0),
    found: if (not(WITH_QUERIES)) s.found else s.found.set(a, 0),
    left: if (not(WITH_QUERIES)) s.left else ATTEMPTS.mapBy(x => if (x != a and isWaiting(s.pc.get(x))) s.left.get(x) - 1 else 0),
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
        left: if (not(WITH_QUERIES)) s.left else s.left.set(a, 0),
        passed: if (not(WITH_QUERIES)) s.passed
          else if (PASSES_END_WITH_CANCEL or not(isHead(s, a)) or s.queue.length() < 2) s.passed.set(a, 0)
          else s.passed.set(a, 0).set(s.queue[1], s.passed.get(a)),
        behind: if (not(WITH_QUERIES)) s.behind else s.behind.set(a, 0),
        found: if (not(WITH_QUERIES)) s.found else s.found.set(a, 0),
        queue: s.queue.select(x => x != a),
        queued: s.queued - 1,
      }, NOTIFY_ON_CANCEL)
    else if (isHead(s, a) and s.inFlight < MAX_IN_FLIGHT and s.now >= s.next) {
      val c = turn(s)
      val rest = { ...s,
        queue: s.queue.select(x => x != c),
        queued: s.queued - 1,
        passed: if (c == a) s.passed else s.passed.set(a, s.passed.get(a) + 1),
        behind: if (c == a) s.behind else s.behind.set(a, s.behind.get(a) + 1),
        wrongTurn: s.wrongTurn or not(mayGo(s, c)),
      }
      val admitted = admit(rest, c)
      if (c == a) notifyIf(admitted, NOTIFY_ON_ADMIT)
      else
        // The oldest attempt stays, and waits for the next admission.
        { ...admitted, pc: admitted.pc.set(a, Waiting({
            gen: admitted.gen,
            timerAt: if (TIMER_AFTER_PASS and admitted.inFlight < MAX_IN_FLIGHT) admitted.next else -1,
        })) }
    }
    else if (isHead(s, a) and s.inFlight < MAX_IN_FLIGHT)
      { ...s, pc: s.pc.set(a, Waiting({ gen: s.gen, timerAt: s.next })) }
    else
      { ...s, pc: s.pc.set(a, Waiting({ gen: s.gen, timerAt: -1 })) }

  def loopLabel(s: Budget, a: int): str =
    if (s.canceled.get(a)) "cancel-queued"
    else if (isHead(s, a) and s.inFlight < MAX_IN_FLIGHT and s.now >= s.next)
      if (turn(s) == a) "admit-queued" else "admit-past"
    else if (isHead(s, a) and s.inFlight < MAX_IN_FLIGHT) "wait-pacing"
    else "wait"

  def enqueued(s: Budget, a: int): Budget =
    { ...s,
      found: if (not(WITH_QUERIES)) s.found else s.found.set(a, s.queue.length()),
      queue: s.queue.append(a),
      queued: s.queued + 1,
      // Each older attempt goes after at most MAX_PASSES others, and so does a.
      left: if (not(WITH_QUERIES)) s.left else s.left.set(a, s.queue.length() * (MAX_PASSES + 1) + MAX_PASSES),
    }

  def isHead(s: Budget, a: int): bool = s.queue.length() > 0 and s.queue.head() == a

  def fastPathOpen(s: Budget): bool = and {
    not(FAST_PATH_NEEDS_EMPTY_QUEUE) or s.queue.length() == 0,
    s.inFlight < MAX_IN_FLIGHT,
    s.now >= s.next,
  }

  // ---------------------------------------------------------------------------
  // Steps

  action init = all {
    nondet before = SENT_BEFORE.oneOf()
    b' = {
      pc: ATTEMPTS.mapBy(_ => Idle),
      canceled: ATTEMPTS.mapBy(_ => false),
      holds: ATTEMPTS.mapBy(_ => false),
      inFlight: 0,
      queued: 0,
      queue: [],
      waiters: ATTEMPTS.mapBy(a => Set(QUERY.get(a)).filter(q => q >= 0)),
      sent: QUERIES.mapBy(q => if (q == 0) before else 0),
      passed: ATTEMPTS.mapBy(_ => 0),
      used: QUERIES.mapBy(q => if (q == 0) before else 0),
      behind: ATTEMPTS.mapBy(_ => 0),
      found: ATTEMPTS.mapBy(_ => 0),
      gen: 0,
      next: FIRST_AT,
      now: 0,
      retries: 0,
      overtaken: false,
      wrongTurn: false,
      left: ATTEMPTS.mapBy(_ => 0),
      doubleRelease: false,
      lastAdmit: FIRST_AT - INTERVAL,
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

  // Another query needs the object that a queued attempt reads, and waits for it too
  // (joinFlight in internal/cold).
  action join(a: int): bool = all {
    JOINS,
    isWaiting(b.pc.get(a)),
    ofQuery(a),
    nondet q = QUERIES.oneOf()
    all {
      not(q.in(b.waiters.get(a))),
      b' = { ...b, waiters: b.waiters.set(a, b.waiters.get(a).union(Set(q))) },
    },
    lastStep' = "join",
  }

  // The base RoundTrip returns: an error, a response without a body, or a
  // response whose body the caller must close.
  action transmit(a: int): bool = all {
    b.pc.get(a) == Holding,
    nondet outcome = OUTCOMES.oneOf()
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
    a.in(CANCELABLE),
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
    any { start(a), wake(a), join(a), transmit(a), closeBody(a), closeAgain(a), cancel(a), retry(a) },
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

  // No attempt that arrives is admitted while others are queued.
  val NoOvertaking = not(b.overtaken)

  // An admission from the queue goes to the query with the fewest requests, unless it
  // is the turn of the oldest attempt.
  val FewestRequestsFirst = not(b.wrongTurn)

  // An attempt that finds k others in the queue is admitted after at most
  // k * (MAX_PASSES + 1) + MAX_PASSES others, unless it is canceled.
  val WaitIsBounded = ATTEMPTS.forall(a => isWaiting(b.pc.get(a)) implies b.left.get(a) >= 0)

  // The part of WaitIsBounded for attempts that found others in the queue, to show that
  // it can fail for them.
  val WaitBehindOthersIsBounded =
    ATTEMPTS.forall(a => (isWaiting(b.pc.get(a)) and b.found.get(a) > 0) implies b.left.get(a) >= 0)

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
    FewestRequestsFirst,
    WaitIsBounded,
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
  val NeverPassed = lastStep != "admit-past"
  // The oldest attempt goes because others passed it, although another query has sent fewer.
  val NeverPassesUsedUp = not(b.queue.length() > 1 and b.passed.get(b.queue.head()) >= MAX_PASSES and
    b.queue.indices().exists(i => ofQuery(b.queue[i]) and fewest(b, b.queue[i]) < fewest(b, b.queue.head())))
  // An attempt that found another one waits as long as WaitIsBounded allows.
  val NeverLongestWait = not(ATTEMPTS.exists(a => isWaiting(b.pc.get(a)) and b.found.get(a) > 0 and b.left.get(a) == 0))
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
    QUERY = 0.to(3).mapBy(_ => -1), MAX_PASSES = 3, SENT_BEFORE = Set(0), WITH_QUERIES = false, JOINS = false, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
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
    QUERY = 0.to(3).mapBy(_ => -1), MAX_PASSES = 3, SENT_BEFORE = Set(0), WITH_QUERIES = false, JOINS = false, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = false,
    NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true, RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// A queued attempt that gives up without waking the others.
module s3budget_no_notify_on_cancel {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    QUERY = 0.to(3).mapBy(_ => -1), MAX_PASSES = 3, SENT_BEFORE = Set(0), WITH_QUERIES = false, JOINS = false, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    NOTIFY_ON_CANCEL = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true, RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// An admission from the queue that does not wake the next waiter.
module s3budget_no_notify_on_admit {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    QUERY = 0.to(3).mapBy(_ => -1), MAX_PASSES = 3, SENT_BEFORE = Set(0), WITH_QUERIES = false, JOINS = false, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    NOTIFY_ON_ADMIT = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true, RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// A fast path that ignores queued attempts.
module s3budget_fast_path_ignores_queue {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    QUERY = 0.to(3).mapBy(_ => -1), MAX_PASSES = 3, SENT_BEFORE = Set(0), WITH_QUERIES = false, JOINS = false, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    FAST_PATH_NEEDS_EMPTY_QUEUE = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// A body whose Close releases the permit every time it is called.
module s3budget_release_every_close {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    QUERY = 0.to(3).mapBy(_ => -1), MAX_PASSES = 3, SENT_BEFORE = Set(0), WITH_QUERIES = false, JOINS = false, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    RELEASE_ONCE = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// admitLocked without the pacing deadline: requests_per_second is ignored.
module s3budget_no_pacing {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 2, MAX_QUEUED = 2, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    QUERY = 0.to(3).mapBy(_ => -1), MAX_PASSES = 3, SENT_BEFORE = Set(0), WITH_QUERIES = false, JOINS = false, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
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
    QUERY = 0.to(2).mapBy(_ => -1), MAX_PASSES = 3, SENT_BEFORE = Set(0), WITH_QUERIES = false, JOINS = false, FIRST_AT = 0,
    CANCELABLE = 0.to(2), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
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
    QUERY = 0.to(2).mapBy(_ => -1), MAX_PASSES = 3, SENT_BEFORE = Set(0), WITH_QUERIES = false, JOINS = false, FIRST_AT = 0,
    CANCELABLE = 0.to(2), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    ESTIMATE = true, ESTIMATE_FROM_NEXT = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true,
  ).*
}

// Two queries and an attempt without a query, such as one of the archiver. A query
// can join the attempts of the other one, and query 0 may have sent more before.
module s3budget_queries {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 1, MAX_QUEUED = 3, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 0,
    QUERY = 0.to(3).mapBy(a => if (a == 3) -1 else if (a == 0) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(0, 2), WITH_QUERIES = true, JOINS = true, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// A queue in the order of arrival, as before ADR 0042: a query with many requests
// holds up one with few.
module s3budget_arrival_order {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 1, MAX_QUEUED = 3, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 0,
    QUERY = 0.to(3).mapBy(a => if (a == 3) -1 else if (a == 0) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(0, 2), WITH_QUERIES = true, JOINS = true, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = false, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// The oldest attempt can be passed forever.
module s3budget_unlimited_passes {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 1, MAX_QUEUED = 3, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 0,
    QUERY = 0.to(3).mapBy(a => if (a == 3) -1 else if (a == 0) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(0, 2), WITH_QUERIES = true, JOINS = true, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = false, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// Attempts of queries pass one that belongs to no query.
module s3budget_queries_pass_others {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 1, MAX_QUEUED = 3, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 0,
    QUERY = 0.to(3).mapBy(a => if (a == 3) -1 else if (a == 0) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(0, 2), WITH_QUERIES = true, JOINS = true, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = false, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// An attempt keeps the place of the query that sent it when another one joins.
module s3budget_ignore_joined {
  import s3budget(
    ATTEMPTS = 0.to(3), MAX_IN_FLIGHT = 1, MAX_QUEUED = 3, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 0,
    QUERY = 0.to(3).mapBy(a => if (a == 3) -1 else if (a == 0) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(0, 2), WITH_QUERIES = true, JOINS = true, FIRST_AT = 0,
    CANCELABLE = 0.to(3), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = false,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// Two permits: after an admission another permit can be free. Queries and an SDK retry.
module s3budget_queries_two_permits {
  import s3budget(
    ATTEMPTS = 0.to(2), MAX_IN_FLIGHT = 2, MAX_QUEUED = 3, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    QUERY = 0.to(2).mapBy(a => if (a == 0) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(0, 2), WITH_QUERIES = true, JOINS = true,
    FIRST_AT = 1, CANCELABLE = 0.to(2), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// The oldest attempt waits for a notification after another one passed it.
module s3budget_no_timer_after_pass {
  import s3budget(
    ATTEMPTS = 0.to(2), MAX_IN_FLIGHT = 2, MAX_QUEUED = 3, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    QUERY = 0.to(2).mapBy(a => if (a == 0) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(0, 2), WITH_QUERIES = true, JOINS = true,
    FIRST_AT = 1, CANCELABLE = 0.to(2), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = false,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// An admission counts only for the query that sent the attempt: a read that several
// queries with many requests wait for keeps the place of a short query.
module s3budget_charge_first {
  import s3budget(
    ATTEMPTS = 0.to(2), MAX_IN_FLIGHT = 2, MAX_QUEUED = 3, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    QUERY = 0.to(2).mapBy(a => if (a == 0) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(0, 2), WITH_QUERIES = true, JOINS = true,
    FIRST_AT = 1, CANCELABLE = 0.to(2), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = false, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// An attempt whose context has ended is chosen and uses the admission.
module s3budget_admit_canceled {
  import s3budget(
    ATTEMPTS = 0.to(2), MAX_IN_FLIGHT = 2, MAX_QUEUED = 3, INTERVAL = 1, MAX_TIME = 3, MAX_RETRIES = 1,
    QUERY = 0.to(2).mapBy(a => if (a == 0) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(0, 2), WITH_QUERIES = true, JOINS = true,
    FIRST_AT = 1, CANCELABLE = 0.to(2), OUTCOMES = Set("error", "no-body", "body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = false, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// Five attempts that end at once, of which the first two can be canceled, so that an attempt can wait as long as the bound of
// WaitIsBounded allows behind another one.
module s3budget_queries_wait {
  import s3budget(
    ATTEMPTS = 0.to(4), MAX_IN_FLIGHT = 1, MAX_QUEUED = 5, INTERVAL = 1, MAX_TIME = 4, MAX_RETRIES = 0,
    QUERY = 0.to(4).mapBy(a => if (a < 2) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(4), WITH_QUERIES = true, JOINS = false,
    FIRST_AT = 1, CANCELABLE = Set(0, 1), OUTCOMES = Set("no-body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// The oldest attempt can be passed forever, seen from an attempt behind it.
module s3budget_wait_unlimited {
  import s3budget(
    ATTEMPTS = 0.to(4), MAX_IN_FLIGHT = 1, MAX_QUEUED = 5, INTERVAL = 1, MAX_TIME = 4, MAX_RETRIES = 0,
    QUERY = 0.to(4).mapBy(a => if (a < 2) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(4), WITH_QUERIES = true, JOINS = false,
    FIRST_AT = 1, CANCELABLE = Set(0, 1), OUTCOMES = Set("no-body"),
    FEWEST_FIRST = true, LIMIT_PASSES = false, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = true, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}

// The passes of a canceled oldest attempt count for the next one.
module s3budget_keep_passes {
  import s3budget(
    ATTEMPTS = 0.to(4), MAX_IN_FLIGHT = 1, MAX_QUEUED = 5, INTERVAL = 1, MAX_TIME = 4, MAX_RETRIES = 0,
    QUERY = 0.to(4).mapBy(a => if (a < 2) 0 else 1), MAX_PASSES = 1, SENT_BEFORE = Set(4), WITH_QUERIES = true, JOINS = false,
    FIRST_AT = 1, CANCELABLE = Set(0, 1), OUTCOMES = Set("no-body"),
    FEWEST_FIRST = true, LIMIT_PASSES = true, OTHERS_KEEP_TURN = true, COUNT_JOINED = true,
    CHARGE_JOINED = true, PASSES_END_WITH_CANCEL = false, SKIP_CANCELED = true, TIMER_AFTER_PASS = true,
    HOLD_UNTIL_CLOSE = true, NOTIFY_ON_CANCEL = true, NOTIFY_ON_ADMIT = true, FAST_PATH_NEEDS_EMPTY_QUEUE = true,
    RELEASE_ONCE = true, PACE = true, ESTIMATE = false, ESTIMATE_FROM_NEXT = true,
  ).*
}
