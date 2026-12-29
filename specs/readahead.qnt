// -*- mode: Bluespec; -*-
/**
 * One query that works ahead of its turn: packSearch in internal/cold/reader.go and
 * internal/cold/ahead.go (ADR 0039).
 *
 * AGENTS.md: "Query work is reserved before backend work and released with the
 * iterator" and "Missing, corrupt or timed-out Cold data is an error, never an
 * empty result".
 *
 * A query takes its packs in order. For each it reads the index, selects blocks,
 * charges their work against its limit, and reads them. While it waits for one pack
 * it also reads the indexes of the next packs, selects their blocks and starts the
 * reads of these. The requirement is that nobody can tell from the outcome: a query
 * that works ahead succeeds, is refused, or reports damaged data exactly as one that
 * takes one pack after another.
 *
 * What the model leaves out: the shared reads that carry out a read, their number
 * and their cancellation are in sharedread.qnt; the time and the request budget are
 * in s3budget.qnt. A pack has one range of blocks here, and may have several in the
 * code. So the model does not cover the refusal for the request budget, which
 * estimates how many ranges remain: that work ahead does not make it stricter is only
 * tested, as is the order of the result.
 *
 * Atomicity: a query is one goroutine, so each of its steps is atomic. Only the end
 * of a read happens outside it.
 */
module readahead {
  // The packs of the query are 0 to PACKS-1.
  const PACKS: int
  const LIMITS: Set[int]
  // The size of an encoded index, and the values that the transient size of a parsed
  // index and the work of the selected blocks can have.
  const INDEX: int
  const PARSED: Set[int]
  const COSTS: Set[int]
  // The most bytes that lie between the blocks of one range.
  const GAP: int
  // The most blocks that a query can select. A pack has as many blocks as its cost.
  const MAX_BLOCKS: Set[int]

  // Switches that are true in the implementation.
  // A query gives up its work ahead before it fails for its limit.
  const YIELD: bool
  // A failure of a later pack is reported in the turn of that pack.
  const FAIL_IN_TURN: bool
  // The same for a failure of its blocks.
  const BLOCKS_FAIL_IN_TURN: bool
  // The selection ahead counts the blocks of the pack that the query reads.
  const COUNT_CURRENT: bool
  // Work ahead leaves room for the gaps of one range.
  const LEAVE_GAP_ROOM: bool

  type Outcome = Running | Success | Limit | Damaged(int)

  type Phase =
    | Waiting            // nothing is read
    | Reading            // its index is being read ahead
    | Held               // the query has its index, and did not select from it
    | Failed             // its index is damaged, which the query does not report yet
    | Selected           // its blocks are selected and charged
    | Ranged(int)        // and their range is read, with so many bytes in gaps
    | Done

  type Pack = { parsed: int, cost: int, damage: str }

  type State = {
    limit: int,
    maxBlocks: int,
    packs: int -> Pack,
    phase: int -> Phase,
    turn: int,
    used: int,           // the counter that the code keeps
    ahead: bool,         // the query may still work ahead
    outcome: Outcome,
    squeezed: bool,      // ghost: a range had less room for gaps because of work ahead
    yielded: bool,       // ghost
  }

  var s: State

  def IDS: Set[int] = 0.to(PACKS - 1)

  // ---------------------------------------------------------------------------
  // The requirement: the outcome of a query that takes one pack after another.

  def sequential(limit: int, maxBlocks: int, packs: int -> Pack): Outcome =
    if (PACKS * INDEX > limit) Limit
    else {
      range(0, PACKS).foldl({ used: 0, blocks: 0, outcome: Success }, (acc, p) => {
        val k = packs.get(p)
        if (acc.outcome != Success) acc
        else if (acc.used + INDEX > limit) { ...acc, outcome: Limit }
        else if (k.damage == "index") { ...acc, outcome: Damaged(p) }
        else if (acc.used + INDEX + k.parsed + k.cost > limit) { ...acc, outcome: Limit }
        else if (acc.blocks + k.cost > maxBlocks) { ...acc, outcome: Limit }
        else if (k.damage == "blocks") { ...acc, outcome: Damaged(p) }
        else { used: acc.used + INDEX + k.cost, blocks: acc.blocks + k.cost, outcome: Success }
      }).outcome
    }

  // ---------------------------------------------------------------------------

  // What each phase holds of the limit.
  def held(k: Pack, ph: Phase): int = match ph {
    | Waiting => 0
    | Reading => INDEX
    | Held => INDEX
    | Failed => INDEX
    | Selected => INDEX + k.parsed + k.cost
    | Ranged(gap) => INDEX + k.parsed + k.cost + gap
    | Done => INDEX + k.cost
  }

  def isSelected(ph: Phase): bool = match ph { | Selected => true | Ranged(_) => true | _ => false }
  def isIndexOnly(ph: Phase): bool = match ph { | Reading => true | Held => true | Failed => true | _ => false }

  // The blocks that a selection counts: those of the result, and of the packs that are
  // selected and not in it yet.
  def counted(st: State): int =
    IDS.filter(p => st.phase.get(p) == Done or
      (isSelected(st.phase.get(p)) and (COUNT_CURRENT or p != st.turn)))
      .fold(0, (n, p) => n + st.packs.get(p).cost)

  // Moves pack p to a phase, and the counter with it.
  def move(st: State, p: int, ph: Phase): State =
    { ...st, phase: st.phase.set(p, ph),
      used: st.used - held(st.packs.get(p), st.phase.get(p)) + held(st.packs.get(p), ph) }

  // abandonAhead: gives up everything that belongs to a later pack.
  def yieldAhead(st: State): State = {
    val later = IDS.filter(p => p > st.turn)
    { ...later.fold(st, (acc, p) => move(acc, p, Waiting)), ahead: false, yielded: true }
  }

  action init = {
    nondet limit = LIMITS.oneOf()
    nondet maxBlocks = MAX_BLOCKS.oneOf()
    nondet parsed = IDS.setOfMaps(PARSED).oneOf()
    nondet cost = IDS.setOfMaps(COSTS).oneOf()
    nondet damage = IDS.setOfMaps(Set("none", "index", "blocks")).oneOf()
    s' = {
      limit: limit,
      maxBlocks: maxBlocks,
      packs: IDS.mapBy(p => { parsed: parsed.get(p), cost: cost.get(p), damage: damage.get(p) }),
      phase: IDS.mapBy(_ => Waiting),
      turn: 0,
      used: 0,
      ahead: true,
      // checkIndexBytes, before the first read.
      outcome: if (PACKS * INDEX > limit) Limit else Running,
      squeezed: false,
      yielded: false,
    }
  }

  // readAhead: starts to read the next index, also the one of the turn, if it fits.
  action readIndex(p: int): bool = all {
    s.outcome == Running, s.ahead, p >= s.turn,
    s.phase.get(p) == Waiting,
    s.used + INDEX <= s.limit,
    s' = move(s, p, Reading),
  }

  // The read ends. A read that the full request queue refused was never started for
  // the query, which reads the index again in its turn.
  action indexArrives(p: int): bool = all {
    s.outcome == Running,
    s.phase.get(p) == Reading,
    nondet refused = Set(true, false).oneOf()
    s' = move(s, p, if (refused) Waiting else Held),
  }

  // selectAhead: selects the blocks of a later pack, after those of all packs before
  // it. A pack that does not fit now waits for its turn.
  action selectAhead(p: int): bool = all {
    s.outcome == Running, s.ahead, p > s.turn,
    s.phase.get(p) == Held,
    IDS.forall(q => (q >= s.turn and q < p) implies isSelected(s.phase.get(q))),
    val k = s.packs.get(p)
    val fits = s.used + k.parsed + k.cost + (if (LEAVE_GAP_ROOM) GAP else 0) <= s.limit
      and counted(s) + k.cost <= s.maxBlocks
    if (k.damage == "index")
      s' = if (FAIL_IN_TURN) move(s, p, Failed) else { ...s, outcome: Damaged(p) }
    else all { fits, s' = move(s, p, Selected) },
  }

  // startRanges: starts to read the range of a selected pack before the query waits
  // for it, if every range could still have all its gaps.
  action rangeAhead(p: int): bool = all {
    s.outcome == Running, s.ahead,
    s.phase.get(p) == Selected,
    nondet gap = 0.to(GAP).oneOf()
    all {
      s.used + (if (LEAVE_GAP_ROOM) 2 * GAP else gap) <= s.limit,
      // Damaged blocks are known when the read ends, which can be before their turn.
      s' = if (p > s.turn and s.packs.get(p).damage == "blocks" and not(BLOCKS_FAIL_IN_TURN))
             { ...s, outcome: Damaged(p) }
           else move(s, p, Ranged(gap)),
    },
  }

  // readPack: the query needs the index of the pack whose turn it is, and selects.
  action selectInTurn = all {
    s.outcome == Running, s.turn < PACKS,
    not(isSelected(s.phase.get(s.turn))),
    // It waits for a read that it started.
    s.phase.get(s.turn) != Reading,
    val k = s.packs.get(s.turn)
    // What the query holds with the selected pack, without its transient index read.
    val need = INDEX + k.parsed + k.cost - held(k, s.phase.get(s.turn))
    val more = if (k.damage == "index") INDEX - held(k, s.phase.get(s.turn)) else need
    val st = if (s.used + more > s.limit and YIELD) yieldAhead(s) else s
    if (st.used + more > st.limit) s' = { ...st, outcome: Limit }
    else if (k.damage == "index") s' = { ...st, outcome: Damaged(s.turn) }
    else if (counted(st) + k.cost > st.maxBlocks) s' = { ...st, outcome: Limit }
    else s' = move(st, s.turn, Selected),
  }

  // The room for gaps of the turn, and what it would be without work ahead. The
  // indexes that are only read ahead are left out: they could take room before the
  // query selected and read blocks ahead, and still can.
  def gapRoom(st: State): int =
    st.limit - (st.used - IDS.filter(p => isIndexOnly(st.phase.get(p))).fold(0, (n, _) => n + INDEX))
  def gapRoomAlone(st: State): int =
    st.limit - IDS.filter(p => p <= st.turn).fold(0, (n, p) => n + held(st.packs.get(p), st.phase.get(p)))

  def least(a: int, b: int): int = if (a < b) a else b

  // readBlocks: the query waits for the blocks of its turn, and reads them now if no
  // read was started ahead.
  action finishTurn = all {
    s.outcome == Running, s.turn < PACKS,
    isSelected(s.phase.get(s.turn)),
    val squeezed = s.phase.get(s.turn) == Selected and gapRoom(s) < least(GAP, gapRoomAlone(s))
    val st = { ...s, squeezed: s.squeezed or squeezed }
    if (s.packs.get(s.turn).damage == "blocks") s' = { ...st, outcome: Damaged(s.turn) }
    else {
      val after = move(st, s.turn, Done)
      s' = { ...after, turn: s.turn + 1, outcome: if (s.turn + 1 == PACKS) Success else Running }
    },
  }

  action idle = s' = s

  action step = any {
    nondet p = IDS.oneOf()
    any { readIndex(p), indexArrives(p), selectAhead(p), rangeAhead(p) },
    selectInTurn,
    finishTurn,
    idle,
  }

  // ---------------------------------------------------------------------------
  // Safety properties

  // Work ahead never changes how a query ends.
  val SameOutcome = s.outcome == Running or s.outcome == sequential(s.limit, s.maxBlocks, s.packs)

  // The counter is the sum of what the packs hold, and stays within the limit.
  val ChargesMatch = s.used == IDS.fold(0, (n, p) => n + held(s.packs.get(p), s.phase.get(p)))
  val ChargesWithinLimit = s.used <= s.limit

  // The blocks of the turn never need more requests because of the blocks of later
  // packs: a range has the room for gaps that it would have alone, or for the most
  // that it can use.
  val GapRoomKept = not(s.squeezed)

  val Safety = and { SameOutcome, ChargesMatch, ChargesWithinLimit, GapRoomKept }

  // ---------------------------------------------------------------------------
  // Witnesses: each claims a situation never happens.

  val NeverSucceeded = s.outcome != Success
  val NeverTwoAhead =
    IDS.filter(p => p > s.turn and (match s.phase.get(p) { | Ranged(_) => true | _ => false })).size() < 2
  // The query gave up its work ahead, and then succeeded.
  val NeverYieldedAndSucceeded = not(s.yielded and s.outcome == Success)
  // An earlier pack fails while the query knows that a later one is damaged.
  val NeverFailedBefore =
    not(s.outcome == Damaged(s.turn) and IDS.exists(p => p > s.turn and s.phase.get(p) == Failed))
}

module readahead_impl {
  import readahead(
    PACKS = 3, LIMITS = 3.to(12), INDEX = 1, PARSED = Set(1, 2), COSTS = Set(0, 1, 2), GAP = 1, MAX_BLOCKS = Set(3, 6),
    YIELD = true, FAIL_IN_TURN = true, BLOCKS_FAIL_IN_TURN = true, COUNT_CURRENT = true, LEAVE_GAP_ROOM = true,
  ).*
}

// The query fails for its limit although only its work ahead exceeds it.
module readahead_no_yield {
  import readahead(
    PACKS = 3, LIMITS = 3.to(12), INDEX = 1, PARSED = Set(1, 2), COSTS = Set(0, 1, 2), GAP = 1, MAX_BLOCKS = Set(3, 6),
    YIELD = false,
    FAIL_IN_TURN = true, BLOCKS_FAIL_IN_TURN = true, COUNT_CURRENT = true, LEAVE_GAP_ROOM = true,
  ).*
}

// A damaged index of a later pack ends the query before the turn of that pack.
module readahead_fail_at_once {
  import readahead(
    PACKS = 3, LIMITS = 3.to(12), INDEX = 1, PARSED = Set(1, 2), COSTS = Set(0, 1, 2), GAP = 1, MAX_BLOCKS = Set(3, 6),
    FAIL_IN_TURN = false,
    YIELD = true, BLOCKS_FAIL_IN_TURN = true, COUNT_CURRENT = true, LEAVE_GAP_ROOM = true,
  ).*
}

// Work ahead takes the room in which the range of the turn passes over gaps.
module readahead_takes_gap_room {
  import readahead(
    PACKS = 3, LIMITS = 3.to(12), INDEX = 1, PARSED = Set(1, 2), COSTS = Set(0, 1, 2), GAP = 1, MAX_BLOCKS = Set(3, 6),
    LEAVE_GAP_ROOM = false,
    YIELD = true, FAIL_IN_TURN = true, BLOCKS_FAIL_IN_TURN = true, COUNT_CURRENT = true,
  ).*
}

// Damaged blocks of a later pack end the query before the turn of that pack.
module readahead_blocks_fail_at_once {
  import readahead(
    PACKS = 3, LIMITS = 3.to(12), INDEX = 1, PARSED = Set(1, 2), COSTS = Set(0, 1, 2), GAP = 1, MAX_BLOCKS = Set(3, 6),
    BLOCKS_FAIL_IN_TURN = false,
    YIELD = true, FAIL_IN_TURN = true, COUNT_CURRENT = true, LEAVE_GAP_ROOM = true,
  ).*
}

// A later pack is selected without counting the blocks of the pack that the query
// reads, and nothing counts them again.
module readahead_omits_current {
  import readahead(
    PACKS = 3, LIMITS = 3.to(12), INDEX = 1, PARSED = Set(1, 2), COSTS = Set(0, 1, 2), GAP = 1, MAX_BLOCKS = Set(3, 6),
    COUNT_CURRENT = false,
    YIELD = true, FAIL_IN_TURN = true, BLOCKS_FAIL_IN_TURN = true, LEAVE_GAP_ROOM = true,
  ).*
}
