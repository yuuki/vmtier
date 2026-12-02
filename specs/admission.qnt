// -*- mode: Bluespec; -*-
/**
 * Query work admission and result iterators of the read gateway:
 * queryMemory, queryLease (internal/gateway/admission.go), API.search,
 * API.InitSearch and iterator (internal/gateway/gateway.go).
 *
 * AGENTS.md: "Query work is reserved before backend work and released with
 * the iterator" and "Missing, corrupt or timed-out Cold data is an error,
 * never an empty result".
 *
 * A request reserves QueryWorkBytes from a shared QueryMemoryBytes pool before
 * any backend work, or is refused. The reservation stays held while the
 * backend runs, even after cancellation, and while the result iterator holds
 * the blocks. The request context (the RPC context with the request deadline
 * and the service lifetime) ends at any time. When it ends while the iterator
 * is open, a context.AfterFunc callback closes the iterator, records the
 * context error and releases the reservation. The stock vmselect server calls
 * NextBlock until it returns false, then reads Error() to decide between a
 * success and an error response, then calls MustClose.
 *
 * Atomicity. Each step is one critical section or one event:
 *   reserve   queryMemory.reserve: the CompareAndSwap loop is one atomic
 *             update (the non-atomic variant splits the read and the add);
 *   backend   the backend Search returning, with search's checks and its
 *             deferred release on error;
 *   afterFunc the AfterFunc callback, iterator.close under it.mu;
 *   next      one NextBlock call under it.mu;
 *   report    the server reading Error() and choosing its response;
 *   close     MustClose: stop the AfterFunc, then iterator.close under it.mu;
 *   deadline  the request context ending (deadline or service shutdown);
 *   rpcCancel the RPC context of NextBlock ending, which also ends the
 *             request context derived from it.
 * Blocks are counted, not represented.
 */
module admission {
  const REQUESTS: Set[int]
  // QueryMemoryBytes and QueryWorkBytes in units.
  const LIMIT: int
  const WORK: int
  // Blocks that a successful backend search returns.
  const BLOCKS: int
  // Bound on requests started per slot.
  const MAX_REQUESTS: int

  // Switches that are true in the implementation.
  // reserve checks the limit and adds in one CompareAndSwap.
  const ATOMIC_RESERVE: bool
  // search releases the reservation when it fails.
  const RELEASE_ON_ERROR: bool
  // iterator.close records the context error before it drops the blocks.
  const CLOSE_RECORDS_ERROR: bool

  type Phase =
    | Idle
    | Checked(int)        // non-atomic reserve read `used` (variant only)
    | Searching           // backend Search running
    | Streaming           // iterator open; the server is calling NextBlock
    | Reported(bool)      // the server chose its response: true = success
    | Closed(bool)        // MustClose returned
    | Failed              // search returned an error
    | Refused             // admission refused

  type Req = {
    phase: Phase,
    held: bool,            // holds a reservation (ghost: the lease is not closed)
    ctxDone: bool,         // the request context (lease.ctx) ended
    rpcDone: bool,         // the RPC context ended
    itErr: bool,           // iterator.err != nil
    itOpen: bool,          // iterator.lease != nil
    serverDone: bool,      // NextBlock returned false
    delivered: int,
    blocks: int,
    armed: bool,           // the AfterFunc is registered and not stopped
    started: int,
  }

  type State = {
    used: int,
    reqs: int -> Req,
    doubleRelease: bool,     // ghost
    blockAfterRelease: bool, // ghost: NextBlock produced a block without a reservation
  }

  var s: State
  var lastStep: str

  def fresh(started: int): Req = {
    phase: Idle, held: false, ctxDone: false, rpcDone: false, itErr: false, itOpen: false,
    serverDone: false, delivered: 0, blocks: 0, armed: false, started: started,
  }

  def setReq(st: State, r: int, q: Req): State = { ...st, reqs: st.reqs.set(r, q) }

  // queryLease.close: release the reservation once.
  def release(st: State, r: int): State = {
    val q = st.reqs.get(r)
    { ...setReq(st, r, { ...q, held: false }),
      used: if (q.held) st.used - WORK else st.used,
      doubleRelease: st.doubleRelease or not(q.held) }
  }

  // iterator.close(err) under it.mu: errPresent is whether err (or the lease
  // context's error) is non-nil at that moment.
  def closeIterator(st: State, r: int, errPresent: bool): State = {
    val q = st.reqs.get(r)
    if (not(q.itOpen)) st
    else {
      val q2 = { ...q, itOpen: false, blocks: 0,
                 itErr: q.itErr or (errPresent and CLOSE_RECORDS_ERROR) }
      release(setReq(st, r, q2), r)
    }
  }

  action init = all {
    s' = {
      used: 0,
      reqs: REQUESTS.mapBy(_ => fresh(0)),
      doubleRelease: false,
      blockAfterRelease: false,
    },
    lastStep' = "init",
  }

  // A request arrives and reserves its work.
  action reserve(r: int): bool = {
    val q = s.reqs.get(r)
    all {
      q.phase == Idle,
      q.started < MAX_REQUESTS,
      val q1 = { ...fresh(q.started + 1), ctxDone: q.ctxDone, rpcDone: q.rpcDone }
      if (q1.ctxDone)
        all { s' = setReq(s, r, { ...q1, phase: Failed }), lastStep' = "reserve-canceled" }
      else if (not(ATOMIC_RESERVE))
        all { s' = setReq(s, r, { ...q1, phase: Checked(s.used) }), lastStep' = "reserve-read" }
      else if (WORK > LIMIT - s.used)
        all { s' = setReq(s, r, { ...q1, phase: Refused }), lastStep' = "refuse" }
      else
        all {
          s' = { ...setReq(s, r, { ...q1, phase: Searching, held: true }), used: s.used + WORK },
          lastStep' = "reserve",
        },
    }
  }

  // Non-atomic variant: the add after a stale check.
  action reserveAdd(r: int): bool = {
    val q = s.reqs.get(r)
    all {
      match q.phase { | Checked(_) => true | _ => false },
      match q.phase {
        | Checked(seen) =>
            if (WORK > LIMIT - seen)
              all { s' = setReq(s, r, { ...q, phase: Refused }), lastStep' = "refuse" }
            else
              all {
                s' = { ...setReq(s, r, { ...q, phase: Searching, held: true }), used: s.used + WORK },
                lastStep' = "reserve",
              }
        | _ => all { s' = s, lastStep' = lastStep }
      },
    }
  }

  // The backend returns. search fails when the backend fails or when the
  // context ended meanwhile; otherwise InitSearch opens the iterator and
  // registers the AfterFunc on the request context.
  action backend(r: int): bool = {
    val q = s.reqs.get(r)
    all {
      q.phase == Searching,
      nondet ok = Set(true, false).oneOf()
      if (not(ok) or q.ctxDone)
        all {
          s' = if (RELEASE_ON_ERROR) release(setReq(s, r, { ...q, phase: Failed }), r)
               else setReq(s, r, { ...q, phase: Failed }),
          lastStep' = "search-failed",
        }
      else
        all {
          s' = setReq(s, r, { ...q, phase: Streaming, itOpen: true, blocks: BLOCKS, armed: true }),
          lastStep' = "search-ok",
        },
    }
  }

  // The AfterFunc callback: iterator.close(lease.ctx.Err()).
  action afterFunc(r: int): bool = {
    val q = s.reqs.get(r)
    all {
      q.armed,
      q.ctxDone,
      val st = setReq(s, r, { ...q, armed: false })
      all { s' = closeIterator(st, r, true), lastStep' = if (q.itOpen) "afterfunc-close" else "afterfunc" },
    }
  }

  // NextBlock under it.mu.
  action nextBlock(r: int): bool = {
    val q = s.reqs.get(r)
    all {
      q.phase == Streaming,
      not(q.serverDone),
      if (q.itErr or not(q.itOpen))
        all { s' = setReq(s, r, { ...q, serverDone: true }), lastStep' = "next-closed" }
      else if (q.rpcDone)
        // it.err = ctx.Err(); it.lease.cancel() ends the request context.
        all { s' = setReq(s, r, { ...q, serverDone: true, itErr: true, ctxDone: true }), lastStep' = "next-rpc-canceled" }
      else if (q.ctxDone)
        all { s' = setReq(s, r, { ...q, serverDone: true, itErr: true }), lastStep' = "next-expired" }
      else if (q.delivered == q.blocks)
        all { s' = setReq(s, r, { ...q, serverDone: true }), lastStep' = "next-end" }
      else
        all {
          s' = { ...setReq(s, r, { ...q, delivered: q.delivered + 1 }),
                 blockAfterRelease: s.blockAfterRelease or not(q.held) },
          lastStep' = "next-block",
        },
    }
  }

  // The server reads Error() and answers success or error.
  action report(r: int): bool = {
    val q = s.reqs.get(r)
    all {
      q.phase == Streaming,
      q.serverDone,
      s' = setReq(s, r, { ...q, phase: Reported(not(q.itErr)) }),
      lastStep' = if (q.itErr) "report-error" else "report-success",
    }
  }

  // MustClose: stop the AfterFunc, then iterator.close(nil), which records the
  // context's error if it has one.
  action mustClose(r: int): bool = {
    val q = s.reqs.get(r)
    all {
      match q.phase { | Reported(_) => true | _ => false },
      match q.phase {
        | Reported(ok) => all {
            s' = closeIterator(setReq(s, r, { ...q, armed: false, phase: Closed(ok) }), r, q.ctxDone),
            lastStep' = "must-close",
          }
        | _ => all { s' = s, lastStep' = lastStep }
      },
    }
  }

  // The request context ends: the deadline or the service shutdown.
  action deadline(r: int): bool = {
    val q = s.reqs.get(r)
    all {
      not(q.ctxDone),
      match q.phase { | Closed(_) => false | Failed => false | Refused => false | _ => true },
      s' = setReq(s, r, { ...q, ctxDone: true }),
      lastStep' = "deadline",
    }
  }

  // The client cancels the RPC; the request context derives from it.
  action rpcCancel(r: int): bool = {
    val q = s.reqs.get(r)
    all {
      not(q.rpcDone),
      match q.phase { | Closed(_) => false | Failed => false | Refused => false | _ => true },
      s' = setReq(s, r, { ...q, rpcDone: true, ctxDone: true }),
      lastStep' = "rpc-cancel",
    }
  }

  // The slot serves its next request.
  action restart(r: int): bool = {
    val q = s.reqs.get(r)
    all {
      match q.phase { | Closed(_) => true | Failed => true | Refused => true | _ => false },
      not(q.armed),
      q.started < MAX_REQUESTS,
      s' = setReq(s, r, fresh(q.started)),
      lastStep' = "restart",
    }
  }

  action idle = all { s' = s, lastStep' = lastStep }

  action step = any {
    nondet r = REQUESTS.oneOf()
    any {
      reserve(r), reserveAdd(r), backend(r), afterFunc(r), nextBlock(r), report(r),
      mustClose(r), deadline(r), rpcCancel(r), restart(r),
    },
    idle,
  }

  // ---------------------------------------------------------------------------
  // Safety properties

  def holders: Set[int] = REQUESTS.filter(r => s.reqs.get(r).held)

  // The pool counts exactly the reservations held.
  val UsedMatchesReservations = s.used == WORK * holders.size()

  // Admitted work never exceeds the pool.
  val UsedWithinLimit = s.used >= 0 and s.used <= LIMIT

  // Backend work runs only under a reservation.
  val BackendReserved =
    REQUESTS.forall(r => s.reqs.get(r).phase == Searching implies s.reqs.get(r).held)

  // A finished request holds no reservation: refused, failed or closed.
  val FinishedReleased =
    REQUESTS.forall(r => match s.reqs.get(r).phase {
      | Closed(_) => not(s.reqs.get(r).held)
      | Failed => not(s.reqs.get(r).held)
      | Refused => not(s.reqs.get(r).held)
      | _ => true
    })

  // A success response carries every block: a deadline or cancellation in the
  // middle of the stream is reported as an error, never as a shorter result.
  val NoTruncatedSuccess =
    REQUESTS.forall(r => {
      val q = s.reqs.get(r)
      match q.phase {
        | Reported(ok) => ok implies q.delivered == BLOCKS
        | Closed(ok) => ok implies q.delivered == BLOCKS
        | _ => true
      }
    })

  // Blocks are produced only while the reservation that covers them is held.
  val NoBlockAfterRelease = not(s.blockAfterRelease)

  val ReleaseOnce = not(s.doubleRelease)

  val Safety = and {
    UsedMatchesReservations,
    UsedWithinLimit,
    BackendReserved,
    FinishedReleased,
    NoTruncatedSuccess,
    NoBlockAfterRelease,
    ReleaseOnce,
  }

  // ---------------------------------------------------------------------------
  // Witnesses: each claims a situation never happens; a counterexample shows
  // that it is reachable.

  val NeverRefused = lastStep != "refuse"
  val NeverSuccess = lastStep != "report-success"
  val NeverErrorMidStream =
    REQUESTS.forall(r => s.reqs.get(r).phase != Reported(false) or s.reqs.get(r).delivered == 0)
  val NeverClosedByAfterFunc = lastStep != "afterfunc-close"
  val NeverTwoReservations = holders.size() < 2
}

// The implementation: two concurrent requests, a pool for two and three
// requests per slot, so that the third is refused while two run.
module admission_impl {
  import admission(
    REQUESTS = 0.to(2),
    LIMIT = 2,
    WORK = 1,
    BLOCKS = 2,
    MAX_REQUESTS = 2,
    ATOMIC_RESERVE = true,
    RELEASE_ON_ERROR = true,
    CLOSE_RECORDS_ERROR = true,
  ).*
}

// The limit check and the add as two separate steps.
module admission_check_then_add {
  import admission(
    REQUESTS = 0.to(2), LIMIT = 2, WORK = 1, BLOCKS = 2, MAX_REQUESTS = 2,
    ATOMIC_RESERVE = false,
    RELEASE_ON_ERROR = true, CLOSE_RECORDS_ERROR = true,
  ).*
}

// search returns an error without releasing its reservation.
module admission_leak_on_error {
  import admission(
    REQUESTS = 0.to(2), LIMIT = 2, WORK = 1, BLOCKS = 2, MAX_REQUESTS = 2,
    RELEASE_ON_ERROR = false,
    ATOMIC_RESERVE = true, CLOSE_RECORDS_ERROR = true,
  ).*
}

// The AfterFunc drops the blocks without recording the context error.
module admission_close_drops_error {
  import admission(
    REQUESTS = 0.to(2), LIMIT = 2, WORK = 1, BLOCKS = 2, MAX_REQUESTS = 2,
    CLOSE_RECORDS_ERROR = false,
    ATOMIC_RESERVE = true, RELEASE_ON_ERROR = true,
  ).*
}
